"""事件驱动调度：定时拉同花顺/华尔街见闻/证券之星、分析未处理新闻、每小时生成速览。"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from src.modules.market.news_analysis import (
    BATCH_ANALYZE_SIZE,
    BATCH_ANALYZE_SIZE_TRADING,
    CATCHUP_ANALYZE_LIMIT,
    CATCHUP_MIN_AGE_MINUTES,
    INGEST_ANALYZE_CONCURRENCY,
    analysis_breaker_info,
    analysis_breaker_remaining,
    analyze_many,
    claim_analysis_breaker_probe,
    release_analysis_breaker_probe,
    reset_analysis_breaker,
)
from src.modules.market.news_digest_job import job_news_digest_hourly
from src.modules.market.news_ingest import ingest_news_sources
from src.modules.market.news_signal_alert import is_strong_signal, push_if_strong
from src.modules.market.news_sources import source_summary
from src.modules.market.news_store import (
    REFRESH_HOUR_END,
    REFRESH_HOUR_START,
    REFRESH_MINUTE,
    list_unanalyzed,
)
from src.platform.persistence.database import SessionLocal
from src.platform.scheduling.job_runs import track_job_run

logger = logging.getLogger(__name__)

# 有界分析队列：元素为新闻 id；满则跳过，由后续 tick / catchup 再补。
ANALYZE_QUEUE_MAXSIZE = 200
# 并发 worker 数（每条新闻独立消费 id）。
ANALYZE_WORKER_CONCURRENCY = INGEST_ANALYZE_CONCURRENCY
# 页面「立即采集」冷却，避免连点打满三源接口。
MANUAL_INGEST_COOLDOWN_SEC = 60
# 手动采集后的免攒批窗口：这段时间内进来的新闻立刻分析，不参与跨轮凑批。
FORCE_IMMEDIATE_AFTER_MANUAL_SEC = 120.0
# worker 缓存模型客户端的时长；过期或未配模型时重取，换默认模型无需重启。
ANALYZE_CLIENT_REFRESH_SEC = 60
# 同一 worker 同类异常的日志间隔：未做节流时每个 id 都会失败并各写一条完整堆栈
# （实测 2000+ 条/分钟），日志表写入风暴会把 SQLite 写锁挤到 readonly。
ANALYZE_ERROR_LOG_INTERVAL_SEC = 300
# 补扫最多占用队列的一半，给「采集后新新闻」留出入口；否则积压一多就把新条目全挤掉。
CATCHUP_QUEUE_SHARE = 0.5
# 积压补扫的最大新闻时效（小时）：超过该时长的历史未分析快讯不再补送模型分析，
# 避免长熔断恢复后瞬间为过期旧新闻消耗大量 Token；设为 0 关闭老化限制。
CATCHUP_MAX_AGE_HOURS = max(
    0, int(os.environ.get("NEWS_ANALYZE_MAX_AGE_HOURS", "12") or 12)
)
# 盘中强信号触发机会池全量异步刷新的最小冷却时间（秒，兜底宏观/多股信号）
EVENT_OPPORTUNITY_REFRESH_COOLDOWN_SEC = 180.0
# 盘中直接正向个股催化走「单票快车道」增量刷新的最小冷却时间（秒）
EVENT_FAST_PATH_COOLDOWN_SEC = 10.0
# 盘中快车道产出可执行信号后立即唤醒模拟盘建仓扫描的最小冷却时间（秒）
EVENT_PAPER_ENTRY_SCAN_COOLDOWN_SEC = 10.0
# 盘中持仓突发重大利空立即唤醒模拟盘风控扫描的最小冷却时间（秒）
EVENT_PAPER_EXIT_SCAN_COOLDOWN_SEC = 30.0
# 本批分析未成功落库的 id：延迟重入队，避免干等 CATCHUP_MIN_AGE（默认 5 分钟）
ANALYZE_RETRY_DELAY_SEC = max(
    15.0, float(os.environ.get("NEWS_ANALYZE_RETRY_DELAY_SEC", "45") or 45)
)


def _parse_fast_ingest_sources() -> tuple[str, ...]:
    raw = os.getenv("NEWS_FAST_INGEST_SOURCES", "cls,eastmoney")
    items = [x.strip().lower() for x in (raw or "").split(",") if x.strip()]
    return tuple(dict.fromkeys(items))


def _parse_fast_ingest_interval() -> int:
    raw = (os.getenv("NEWS_FAST_INGEST_INTERVAL_SEC", "30") or "").strip()
    try:
        val = int(raw)
    except ValueError:
        val = 30
    if val <= 0:
        return 0
    return max(15, val)


# 盘中分级高频快讯主源与周期（免抓详情页、首发最快的财联社+东财，每 30s 轮询）
FAST_INGEST_SOURCES: tuple[str, ...] = _parse_fast_ingest_sources()
FAST_INGEST_INTERVAL_SEC: int = _parse_fast_ingest_interval()
# 攒批等待（秒）：按 A 股阶段取值，而不是固定值。
# 实测同一轮采集是「同步 put 一批 id」，worker 拿到第一条后 get_nowait 一次
# 就能取空——对这种到达模式等多久都没用（1.5s 与 0s 的调用次数完全一致，
# 纯属给每条新闻多加 1.5 秒延迟）。
# 真正需要等待的场景只有一个：两轮采集之间只来了 1 条，要跨轮凑批。
# 那就只在非交易时段等（新闻次日才看），盘中必须立即分析。
BATCH_LINGER_TRADING_SEC = 0.0
BATCH_LINGER_AFTER_CLOSE_SEC = 900.0  # 盘后 15:00-23:00：公告高峰，最多等 15 分钟
BATCH_LINGER_NIGHT_SEC = 1800.0  # 23:00-07:00：与 30 分钟采集间隔对齐
BATCH_LINGER_NON_TRADING_SEC = 1800.0  # 周末/节假日
# 攒批等待期间重查市场阶段的间隔：进入盘中/盘前要立刻放行，
# 否则夜间那次 30 分钟的等待会把开盘后的第一条快讯一起拖住。
BATCH_PHASE_RECHECK_SEC = 5.0
# 攒批轮询间隔（用 qsize 轮询而不是 wait_for(queue.get())：后者超时取消
# get() 时可能刚好取走一条又丢掉，会静默丢新闻）。
BATCH_POLL_INTERVAL_SEC = 0.05

# 采集节奏：cron 只负责「唤醒」，真正跑不跑由 A 股当前阶段决定。
# 原实现凌晨、周末与盘中同频（实测 04:00-04:51 跑 8 轮采集），纯属空转打接口。
INGEST_INTERVAL_BREAK_SEC = 15 * 60  # 午休 11:30-13:00：新闻照发，但不必 3 分钟一轮
INGEST_INTERVAL_NIGHT_SEC = 30 * 60  # 23:00-07:00 夜间
INGEST_INTERVAL_NON_TRADING_SEC = 60 * 60  # 周末与节假日
SHANGHAI = ZoneInfo("Asia/Shanghai")

_active_scheduler: "NewsFlowScheduler | None" = None


def get_active_scheduler() -> "NewsFlowScheduler | None":
    """API 层取当前运行中的调度器；未启动时为 None。"""
    return _active_scheduler


def market_phase(now: datetime | None = None) -> str:
    """A 股当前阶段：trading / break / pre_market / after_hours / closed /
    non_trading（周末节假日）/ unknown（当年日历未发布）。"""
    moment = now or datetime.now(SHANGHAI)
    try:
        from src.platform.scheduling import trading_calendar

        if not trading_calendar.calendar_known("CN", moment):
            # 当年日历未随包发布：不猜测，回退 cron 默认节奏。
            return "unknown"
        if not trading_calendar.is_trading_day("CN", moment):
            return "non_trading"
        return trading_calendar.market_status("CN", moment)
    except Exception:
        logger.debug("交易日历不可用，采集节奏回退到 cron 默认值", exc_info=True)
        return "unknown"


def seconds_until_trading(now: datetime | None = None) -> float:
    """距离下一 A 股连续竞价开盘的秒数；已在 trading 返回 0。

    午休按当日 13:00；盘前按当日 09:30；其余阶段最多等 60s 再轮询，
    避免跨日/节假日硬编码出错。
    """
    moment = now or datetime.now(SHANGHAI)
    phase = market_phase(moment)
    if phase == "trading":
        return 0.0
    if phase == "break":
        target = moment.replace(hour=13, minute=0, second=0, microsecond=0)
        return max(1.0, (target - moment).total_seconds())
    if phase == "pre_market":
        target = moment.replace(hour=9, minute=30, second=0, microsecond=0)
        if target > moment:
            return max(1.0, (target - moment).total_seconds())
    return 60.0


def seconds_until_exit_session(now: datetime | None = None) -> float:
    """距离下一纸面平仓窗口（trading|break）的秒数；已在窗口内返回 0。"""
    phase = market_phase(now)
    if phase in ("trading", "break"):
        return 0.0
    return seconds_until_trading(now)


def request_breaker_recovery_flush() -> None:
    """熔断解除后立刻补扫未分析新闻（绕过 CATCHUP_MIN_AGE）。线程安全。"""
    sched = _active_scheduler
    if sched is None:
        return
    loop = getattr(sched, "_asyncio_loop", None)
    if loop is None or not loop.is_running():
        return

    def _kick() -> None:
        try:
            asyncio.create_task(
                sched._flush_after_breaker_clear(),
                name="news_flow_breaker_recovery_flush",
            )
        except Exception:
            logger.debug("熔断恢复补扫调度失败", exc_info=True)

    try:
        loop.call_soon_threadsafe(_kick)
    except Exception:
        logger.debug("熔断恢复补扫 call_soon 失败", exc_info=True)


def ingest_min_interval_sec(phase: str, now: datetime | None = None) -> int:
    """当前阶段的最小采集间隔（秒）；0 表示不额外限制，照 cron 跑。"""
    if phase == "non_trading":
        return INGEST_INTERVAL_NON_TRADING_SEC
    if phase == "break":
        return INGEST_INTERVAL_BREAK_SEC
    if phase == "trading":
        return 0
    moment = now or datetime.now(SHANGHAI)
    if moment.hour >= 23 or moment.hour < 7:
        return INGEST_INTERVAL_NIGHT_SEC
    return 0


def batch_linger_sec(phase: str | None = None, now: datetime | None = None) -> float:
    """当前阶段允许的攒批等待（秒）。0 = 取到就走，不等第二批。

    盘中与午休一律 0：快讯的时效性比省几次 LLM 调用重要得多。
    非交易时段新闻次日才用，等下一轮采集凑批能把 2-3 条并成一次调用。
    """
    current = phase or market_phase(now)
    moment = now or datetime.now(SHANGHAI)
    if current == "non_trading":
        return BATCH_LINGER_NON_TRADING_SEC
    if current in ("trading", "break"):
        return BATCH_LINGER_TRADING_SEC
    if current == "pre_market":
        # 凌晨到 7 点可以慢慢攒；7 点后要为开盘准备，不再等待。
        night = moment.hour >= 23 or moment.hour < 7
        return BATCH_LINGER_NIGHT_SEC if night else 0.0
    if current in ("after_hours", "closed"):
        return (
            BATCH_LINGER_NIGHT_SEC
            if moment.hour >= 23
            else BATCH_LINGER_AFTER_CLOSE_SEC
        )
    # unknown（当年日历未发布）：不猜，立刻分析。
    return 0.0


def _resolve_news_analysis_model_id(db) -> int | None:
    """解析事件驱动新闻分析专用的极速模型 ID（未配置时返回 None 回退默认模型）。

    优先级：数据库 ``AppSettings('news_analysis_model_id')`` 非空值（设置页即时生效）
    > 环境变量 ``NEWS_ANALYSIS_MODEL_ID`` > None（跟随全局默认模型）。
    若配置的 id 在 ``ai_models`` 中已不存在，告警并返回 None，避免静默撞已删除模型。
    """
    raw = ""
    try:
        from src.platform.persistence.models import AppSettings

        row = (
            db.query(AppSettings)
            .filter(AppSettings.key == "news_analysis_model_id")
            .first()
        )
        raw = str(getattr(row, "value", "") or "").strip()
    except Exception:
        raw = ""
    if not raw:
        raw = (os.getenv("NEWS_ANALYSIS_MODEL_ID") or "").strip()
    if not raw:
        return None
    try:
        mid = int(raw)
    except ValueError:
        return None
    if mid <= 0:
        return None
    try:
        from src.platform.persistence.models import AIModel

        if db.query(AIModel.id).filter(AIModel.id == mid).first() is None:
            logger.warning(
                "news_analysis_model_id=%s 对应模型已不存在，回退全局默认模型",
                mid,
            )
            return None
    except Exception:
        logger.debug("校验 news_analysis_model_id 失败，仍尝试使用 id=%s", mid, exc_info=True)
    return mid


def _load_analysis_client():
    db = SessionLocal()
    try:
        from src.platform.ai.ai_failover import get_configured_failover_client

        from src.modules.market.news_analysis import ANALYZE_ATTEMPT_TIMEOUT_SEC

        model_id = _resolve_news_analysis_model_id(db)
        attempt_timeout = float(ANALYZE_ATTEMPT_TIMEOUT_SEC)
        if model_id is not None:
            return get_configured_failover_client(
                db, model_id=model_id, attempt_timeout=attempt_timeout
            )
        return get_configured_failover_client(db, attempt_timeout=attempt_timeout)
    finally:
        db.close()


_analysis_client_reload_nonce = 0


def invalidate_analysis_client_cache() -> None:
    """设置页修改事件驱动新闻分析模型后调用：热切换新模型并立即清空旧模型留下的熔断状态。"""
    global _analysis_client_reload_nonce
    _analysis_client_reload_nonce += 1
    reset_analysis_breaker()
    try:
        from src.platform.ai.ai_failover import clear_ai_failover_state

        clear_ai_failover_state()
    except Exception:
        logger.debug("清空 AI failover 冷却失败(已忽略)", exc_info=True)


def should_run_fast_ingest(phase: str, now: datetime | None = None) -> bool:
    """盘中（含 09:15-09:29 盘前预热窗口）允许执行高频主源快讯轮询。"""
    if phase == "trading":
        return True
    if phase == "pre_market":
        moment = now or datetime.now(SHANGHAI)
        return (moment.hour == 9 and moment.minute >= 15)
    return False


def effective_batch_size(phase: str | None = None, now: datetime | None = None) -> int:
    """按市场阶段返回分析单批条数：盘中用更小批次缩短单次生成时延，非盘中大批量省 token。"""
    current = phase or market_phase(now)
    base = max(1, int(BATCH_ANALYZE_SIZE))
    if should_run_fast_ingest(current, now):
        return max(1, min(base, int(BATCH_ANALYZE_SIZE_TRADING)))
    return base


def _summarize_latency(samples: deque[float]) -> dict:
    """汇总轻量时延滑窗统计（样本数、均值、P95、最近一次，单位秒）。"""
    if not samples:
        return {"sample_count": 0, "avg_sec": None, "p95_sec": None, "last_sec": None}
    arr = sorted(samples)
    p95_idx = min(len(arr) - 1, max(0, int(round((len(arr) - 1) * 0.95))))
    return {
        "sample_count": len(arr),
        "avg_sec": round(sum(arr) / len(arr), 2),
        "p95_sec": round(arr[p95_idx], 2),
        "last_sec": round(samples[-1], 2),
    }


def _news_ids_with_stock_codes(news_ids: list[int]) -> set[int]:
    """返回 relations_stocks 已带个股代码的 id 集合。"""
    if not news_ids:
        return set()
    from src.platform.persistence.models import MarketNews

    db = SessionLocal()
    try:
        rows = (
            db.query(MarketNews.id, MarketNews.relations_stocks)
            .filter(MarketNews.id.in_(list(news_ids)))
            .all()
        )
        return {
            int(nid)
            for nid, rel in rows
            if isinstance(rel, list)
            and any(isinstance(x, dict) and str(x.get("code") or "").strip() for x in rel)
        }
    except Exception:
        return set()
    finally:
        db.close()


def _prioritize_stock_news_ids(news_ids: list[int]) -> list[int]:
    """将本轮已明确标注个股代码的快讯排到队列前部，同层保持原有时间倒序。"""
    if len(news_ids) <= 1:
        return list(news_ids)
    stock_ids = _news_ids_with_stock_codes(news_ids)
    if not stock_ids:
        return list(news_ids)
    with_stock = [nid for nid in news_ids if int(nid) in stock_ids]
    others = [nid for nid in news_ids if int(nid) not in stock_ids]
    return with_stock + others


class NewsFlowScheduler:
    def __init__(self, timezone: str = "Asia/Shanghai"):
        self.scheduler = AsyncIOScheduler(
            timezone=timezone,
            job_defaults={
                "coalesce": True,
                "max_instances": 1,
                "misfire_grace_time": 120,
            },
        )
        self._ingesting = False
        # 高频快采与全量采集分锁：全量占锁时快通道仍可旁路入库，避免 cls/eastmoney 被挤掉。
        self._ingesting_fast = False
        self._digesting = False
        self._manual_ingest_until = 0.0
        # 手动「立即采集」后的免攒批窗口：用户主动点的时候不该让他等 30 分钟。
        self._force_immediate_until = 0.0
        # 上轮采集完成时刻（monotonic），用于按市场阶段节流（见 _ingest_job）。
        self._last_ingest_at = 0.0
        # 节流跳过日志去重：仅在阶段切换时记一次 DEBUG，避免休市/午休每分钟刷库。
        self._last_throttle_phase: str | None = None
        # refresh_busy 指数退避（秒）：5 → 15 → 30，finish 钩子触发时重置。
        self._fast_busy_backoff_sec = 15.0
        self._analyze_queue: asyncio.Queue[int] = asyncio.Queue(
            maxsize=ANALYZE_QUEUE_MAXSIZE
        )
        # 已在队列中或正在分析的 id，避免重复入队。
        self._queued_ids: set[int] = set()
        self._analyze_worker_tasks: list[asyncio.Task] = []
        # 取批串行化：4 个 worker 同时从队列各取 1 条，会把「一次入队的 5 条」
        # 拆成 5 次单条调用（固定指令成本 ×5）。只有取批阶段串行，
        # 分析调用仍然并发。
        self._collect_lock = asyncio.Lock()
        # 强信号推送的后台任务（不阻塞分析 worker 消费）。
        self._push_tasks: set[asyncio.Task] = set()
        # Trailing Debounce 待办合并队列：冷却期内新到的标的/利空/建仓/宏观刷新事件不丢弃，到期或解锁后自动补跑。
        self._pending_fast_symbols: set[str] = set()
        self._fast_flush_task: asyncio.Task | None = None
        self._pending_opp_refresh: bool = False
        self._opp_flush_task: asyncio.Task | None = None
        self._pending_exit_scan: bool = False
        self._exit_flush_task: asyncio.Task | None = None
        self._pending_entry_scan: bool = False
        self._entry_flush_task: asyncio.Task | None = None
        # 全链路时延轻量滑窗指标（最近 50 笔，供 stats() 观察真实瓶颈）
        self._metric_ingest_lag_sec: deque[float] = deque(maxlen=50)
        self._metric_analyze_sec: deque[float] = deque(maxlen=50)
        self._metric_fast_path_sec: deque[float] = deque(maxlen=50)
        # 入队背压计数（进程内累计，供 flow status 排障）
        self._metric_skipped_full_total = 0
        self._metric_preempted_old_total = 0
        self._metric_enqueue_events: deque[dict] = deque(maxlen=20)
        # 分析失败快重试：待延迟入队的 id（去重，避免同 id 叠多个 timer）
        self._pending_analyze_retry_ids: set[int] = set()
        self._analyze_retry_tasks: set[asyncio.Task] = set()

    def _schedule_analyze_retry(
        self, news_ids: list[int], *, delay_sec: float | None = None
    ) -> None:
        """未成功分析的 id 延迟重入队，绕过 catchup 的 5 分钟 older_than 门闩。"""
        ids = [
            int(x)
            for x in news_ids
            if x is not None and int(x) not in self._pending_analyze_retry_ids
        ]
        if not ids:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            # 无事件循环时退回 catchup，避免 create_task 炸穿入队路径
            logger.debug("分析快重试跳过：无运行中事件循环 ids=%s", ids[:8])
            return
        wait = float(ANALYZE_RETRY_DELAY_SEC if delay_sec is None else delay_sec)
        self._pending_analyze_retry_ids.update(ids)

        async def _flush() -> None:
            try:
                await asyncio.sleep(max(1.0, wait))
                if analysis_breaker_remaining() > 0:
                    # 熔断中再延一程，避免刚恢复就撞墙
                    await asyncio.sleep(min(30.0, analysis_breaker_remaining() + 1.0))
                from src.platform.persistence.models import MarketNews
                from src.modules.market.news_store import MAX_ANALYZE_FAILS
                from sqlalchemy import or_

                db = SessionLocal()
                try:
                    fail_rows = (
                        db.query(MarketNews.id, MarketNews.analyze_fail_count)
                        .filter(
                            MarketNews.id.in_(ids),
                            MarketNews.analyzed == 0,
                            or_(
                                MarketNews.analyze_fail_count.is_(None),
                                MarketNews.analyze_fail_count < int(MAX_ANALYZE_FAILS),
                            ),
                        )
                        .all()
                    )
                    still = [int(nid) for nid, _fails in fail_rows]
                finally:
                    db.close()
                if not still:
                    return
                fast = should_run_fast_ingest(market_phase())
                ordered = (
                    _prioritize_stock_news_ids(still) if fast and len(still) > 1 else still
                )
                enqueued, skipped_full, preempted = self._enqueue_news_ids(
                    ordered,
                    log_label="分析失败快重试",
                    allow_preempt=True,
                    jump_stock_to_front=fast,
                )
                self._record_enqueue_metrics(
                    "分析失败快重试", enqueued, skipped_full, preempted
                )
                if enqueued:
                    logger.info(
                        "分析失败快重试入队 enqueued=%s skipped_full=%s ids=%s",
                        enqueued,
                        skipped_full,
                        still[:10],
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("分析失败快重试异常", exc_info=True)
            finally:
                self._pending_analyze_retry_ids.difference_update(ids)

        task = asyncio.create_task(_flush(), name="news_flow_analyze_retry")
        self._analyze_retry_tasks.add(task)
        task.add_done_callback(self._analyze_retry_tasks.discard)

    def _drain_analyze_queue(self) -> list[int]:
        """取出队列全部 id（配对 task_done），供重排；调用方负责重新 put。"""
        drained: list[int] = []
        while True:
            try:
                drained.append(int(self._analyze_queue.get_nowait()))
                self._analyze_queue.task_done()
            except asyncio.QueueEmpty:
                break
        return drained

    def _record_enqueue_metrics(
        self,
        log_label: str,
        enqueued: int,
        skipped_full: int,
        preempted_old: int,
    ) -> None:
        """累计入队背压指标，供 stats() 暴露。"""
        self._metric_skipped_full_total += int(skipped_full or 0)
        self._metric_preempted_old_total += int(preempted_old or 0)
        if enqueued or skipped_full or preempted_old:
            self._metric_enqueue_events.append(
                {
                    "label": log_label,
                    "enqueued": int(enqueued or 0),
                    "skipped_full": int(skipped_full or 0),
                    "preempted_old": int(preempted_old or 0),
                    "qsize": self._analyze_queue.qsize(),
                    "ts": round(time.time(), 1),
                }
            )

    def _enqueue_news_ids(
        self,
        news_ids: list[int],
        *,
        log_label: str,
        allow_preempt: bool = False,
        jump_stock_to_front: bool = False,
    ) -> tuple[int, int, int]:
        """按 id 入队；返回 (入队数, 因队列满跳过数, 抢占丢弃的旧条目数)。

        已在队列中的 id 静默跳过。``allow_preempt=True`` 时，队列满会从 FIFO
        头部取出最老的存量给新 id 让位——事件驱动的核心是时效性，新采集的新闻
        价值远高于已排队多时的存量。抢占出的旧条目仍在库中，由 catchup 下轮捞回。

        ``jump_stock_to_front=True``：对本轮带个股代码的 id 做真插队——排空队列后
        把个股 id 放到队头，宏观/无代码存量排后；超容从队尾丢弃（快重试 + catchup）。
        """
        enqueued = 0
        skipped_full = 0
        preempted_old = 0
        # 被踢出/超容丢弃的 id：短延迟重入队，避免干等 CATCHUP_MIN_AGE（默认 5 分钟）
        evicted_for_retry: list[int] = []

        if jump_stock_to_front and news_ids:
            stock_in_batch = _news_ids_with_stock_codes(news_ids)
            priority_new = [
                int(nid)
                for nid in news_ids
                if int(nid) in stock_in_batch and int(nid) not in self._queued_ids
            ]
            if priority_new:
                existing = self._drain_analyze_queue()
                # 只摘掉队列内 id；正在分析的 id 仍留在 _queued_ids，避免重复入队。
                for eid in existing:
                    self._queued_ids.discard(eid)
                stock_in_existing = (
                    _news_ids_with_stock_codes(existing) if existing else set()
                )
                existing_stock = [eid for eid in existing if eid in stock_in_existing]
                existing_other = [eid for eid in existing if eid not in stock_in_existing]
                priority_set = set(priority_new)
                other_new = [
                    int(nid)
                    for nid in news_ids
                    if int(nid) not in self._queued_ids and int(nid) not in priority_set
                ]
                # 去重保序：新个股 → 存量个股 → 新其它 → 存量其它
                seen: set[int] = set()
                merged: list[int] = []
                for nid in [*priority_new, *existing_stock, *other_new, *existing_other]:
                    if nid in seen:
                        continue
                    seen.add(nid)
                    merged.append(nid)
                if len(merged) > ANALYZE_QUEUE_MAXSIZE:
                    dropped = merged[ANALYZE_QUEUE_MAXSIZE:]
                    merged = merged[:ANALYZE_QUEUE_MAXSIZE]
                    preempted_old += len(dropped)
                    skipped_full += len(dropped)
                    evicted_for_retry.extend(int(x) for x in dropped)
                for nid in merged:
                    self._analyze_queue.put_nowait(nid)
                    self._queued_ids.add(nid)
                new_set = {int(x) for x in news_ids}
                enqueued = sum(1 for nid in merged if nid in new_set)
                logger.info(
                    "分析 id 入队：%s enqueued=%s skipped_full=%s preempted_old=%s "
                    "stock_jump=%s qsize=%s/%s",
                    log_label,
                    enqueued,
                    skipped_full,
                    preempted_old,
                    len(priority_new),
                    self._analyze_queue.qsize(),
                    ANALYZE_QUEUE_MAXSIZE,
                )
                if evicted_for_retry:
                    self._schedule_analyze_retry(
                        evicted_for_retry,
                        delay_sec=max(15.0, float(ANALYZE_RETRY_DELAY_SEC) * 0.4),
                    )
                return enqueued, skipped_full, preempted_old

        for index, raw_id in enumerate(news_ids):
            news_id = int(raw_id)
            if news_id in self._queued_ids:
                continue
            try:
                self._analyze_queue.put_nowait(news_id)
            except asyncio.QueueFull:
                if allow_preempt:
                    # 抢占最老的存量：从队列头部取出并标记移除，为新 id 腾位。
                    try:
                        evicted = self._analyze_queue.get_nowait()
                        # 与 get_nowait 配对释放未完成计数，防止停服时 queue.join() 永久挂起。
                        self._analyze_queue.task_done()
                        self._queued_ids.discard(evicted)
                        preempted_old += 1
                        evicted_for_retry.append(int(evicted))
                        self._analyze_queue.put_nowait(news_id)
                    except asyncio.QueueEmpty:
                        # 极端竞争：刚好被 worker 取走（单 loop 内几乎不会发生）。
                        skipped_full = len(news_ids) - index
                        break
                else:
                    skipped_full = len(news_ids) - index
                    break
            self._queued_ids.add(news_id)
            enqueued += 1
        if evicted_for_retry:
            self._schedule_analyze_retry(
                evicted_for_retry,
                delay_sec=max(15.0, float(ANALYZE_RETRY_DELAY_SEC) * 0.4),
            )
        if enqueued or skipped_full or preempted_old:
            logger.info(
                "分析 id 入队：%s enqueued=%s skipped_full=%s preempted_old=%s qsize=%s/%s",
                log_label,
                enqueued,
                skipped_full,
                preempted_old,
                self._analyze_queue.qsize(),
                ANALYZE_QUEUE_MAXSIZE,
            )
        elif news_ids:
            logger.debug(
                "分析 id 入队：%s 候选均已在队列中 candidates=%s",
                log_label,
                len(news_ids),
            )
        return enqueued, skipped_full, preempted_old

    def _enqueue_unanalyzed(
        self,
        *,
        limit: int,
        log_label: str,
        job_id: str,
        older_than: datetime | None = None,
        newer_than: datetime | None = None,
    ) -> int:
        """从库中捞未分析新闻 id 入队。

        队列满时仍捞一批交给 ``allow_preempt`` 入队，避免补扫在高压下整轮空转。
        """
        free = max(0, ANALYZE_QUEUE_MAXSIZE - self._analyze_queue.qsize())
        # 满队时也至少捞 CATCHUP_ANALYZE_LIMIT，靠抢占给遗漏项腾位。
        pull = max(1, min(max(1, int(limit or 1)), free if free > 0 else max(1, int(CATCHUP_ANALYZE_LIMIT))))

        db = SessionLocal()
        try:
            call_kwargs: dict = {"limit": pull, "older_than": older_than}
            if newer_than is not None:
                try:
                    params = inspect.signature(list_unanalyzed).parameters
                    if "newer_than" in params or any(
                        p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
                    ):
                        call_kwargs["newer_than"] = newer_than
                except (TypeError, ValueError):
                    pass
            rows = list_unanalyzed(db, **call_kwargs)
            news_ids = [int(row.id) for row in rows if row.id is not None]
        finally:
            db.close()

        # 补扫也允许有限抢占：队列满时别把遗漏的个股催化干等到下一轮 5min。
        # 盘中顺带个股优先，避免宏观存量压住可交易快讯。
        fast = should_run_fast_ingest(market_phase())
        ordered_ids = (
            _prioritize_stock_news_ids(news_ids) if fast and len(news_ids) > 1 else news_ids
        )
        with track_job_run("news_flow", job_id, persist_idle=False) as summary:
            enqueued, skipped_full, preempted_old = self._enqueue_news_ids(
                ordered_ids,
                log_label=log_label,
                allow_preempt=True,
                jump_stock_to_front=fast,
            )
            self._record_enqueue_metrics(
                log_label, enqueued, skipped_full, preempted_old
            )
            summary["candidates"] = len(news_ids)
            summary["enqueued"] = enqueued
            summary["skipped_full"] = skipped_full
            summary["preempted_old"] = preempted_old
            summary["qsize"] = self._analyze_queue.qsize()
            if older_than is not None:
                summary["older_than_minutes"] = int(CATCHUP_MIN_AGE_MINUTES)
            if enqueued <= 0:
                summary["_idle"] = True
        return enqueued

    def _fill_nowait(self, batch: list[int], size: int) -> None:
        """把队列里已排队的 id 立刻取走，不等待。"""
        while len(batch) < size:
            try:
                batch.append(int(self._analyze_queue.get_nowait()))
            except asyncio.QueueEmpty:
                return

    async def _wait_more(self, batch: list[int], size: int, linger: float) -> None:
        """跨轮凑批：队列已空，等下一轮采集的新闻一起分析。

        只在非交易时段调用（``batch_linger_sec() > 0``）。等待期间持续吸收新到
        的 id；一旦市场进入盘中/盘前（等待额度归零）立刻放行，避免把开盘后的
        第一条快讯一起拖住。
        """
        deadline = time.monotonic() + linger
        recheck_at = time.monotonic() + BATCH_PHASE_RECHECK_SEC
        while len(batch) < size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            await asyncio.sleep(min(BATCH_POLL_INTERVAL_SEC, remaining))
            self._fill_nowait(batch, size)
            if len(batch) >= size:
                return
            if time.monotonic() >= recheck_at:
                recheck_at = time.monotonic() + BATCH_PHASE_RECHECK_SEC
                if self._current_linger() <= 0:
                    logger.debug(
                        "市场阶段已切换（进入盘中/盘前）或手动采集，攒批提前放行 batch=%s",
                        len(batch),
                    )
                    return

    def _current_linger(self) -> float:
        """本次取批允许的等待秒数；手动采集后的窗口期内一律不等。"""
        if time.monotonic() < self._force_immediate_until:
            return 0.0
        return batch_linger_sec()

    async def _next_batch(self) -> list[int]:
        """取一批 id：先把已排队的取空，只在非交易时段等下一轮凑批。

        取批阶段用 ``_collect_lock`` 串行化——否则多个 worker 会同时各抢一条，
        把一次采集入队的 N 条拆成 N 次单条调用（固定指令要付 N 遍）。
        同一轮采集是同步 put 的，``get_nowait`` 一次就能取空，不需要等待。
        """
        batch: list[int] = []
        try:
            async with self._collect_lock:
                batch.append(int(await self._analyze_queue.get()))
                # 在拿到首条元素之后再按当前时段计算 linger 与批大小，避免从非交易时段挂起跨入
                # 开盘后仍误用旧时段的攒批等待或大批量。
                phase = market_phase()
                size = effective_batch_size(phase)
                linger = (
                    0.0
                    if time.monotonic() < self._force_immediate_until
                    else max(0.0, float(batch_linger_sec(phase)))
                )
                self._fill_nowait(batch, size)
                if linger > 0 and len(batch) < size:
                    await self._wait_more(batch, size, linger)
        except asyncio.CancelledError:
            # 取批途中被取消（关服务）：已取出的 id 要交还 task_done，否则 join() 挂住。
            for _ in batch:
                self._analyze_queue.task_done()
            raise
        return batch

    async def _analyze_worker(self, worker_index: int) -> None:
        """消费队列中的新闻 id，攒成小批一次分析。"""
        client = None
        loaded_at = 0.0
        loaded_nonce = -1
        # 同一类异常的最近打印时间，做日志节流（见 ANALYZE_ERROR_LOG_INTERVAL_SEC）。
        last_logged: dict[str, float] = {}

        def _due(kind: str) -> bool:
            now = time.monotonic()
            if now - last_logged.get(kind, 0.0) < ANALYZE_ERROR_LOG_INTERVAL_SEC:
                return False
            last_logged[kind] = now
            return True

        async def _wait_breaker_clear(*, claim_probe: bool = False) -> bool:
            """等待全局熔断结束；支持分段短睡（<=5s 换模型秒级恢复）与半开单探针防惊群。

            ``claim_probe=True`` 时返回本 worker 是否持有了半开探针占位（调用方须在 finally 释放）。
            """
            logged = False
            while True:
                if claim_probe:
                    can_go, is_probe = claim_analysis_breaker_probe()
                    if can_go:
                        return is_probe
                remaining = analysis_breaker_remaining()
                if remaining <= 0 and not claim_probe:
                    return False
                if not logged:
                    logger.debug(
                        "分析 worker-%s 熔断/探针等待中（剩余 %.0fs）",
                        worker_index,
                        remaining,
                    )
                    logged = True
                await asyncio.sleep(min(remaining, 5.0) if remaining > 0 else 1.5)

        while True:
            # 调用级熔断：模型链整体不可用时先等，不要把队列里的 id 一条条
            # 取出来再失败（既浪费调用，也白白耗掉每条的重试额度）。
            await _wait_breaker_clear(claim_probe=False)

            batch = await self._next_batch()
            holding_probe = False
            try:
                # 取批后再次检查熔断并竞争半开单探针：熔断到期瞬间只放行 1 个 worker 探测，
                # 避免双 worker 同时醒来并发双撞 429。
                holding_probe = await _wait_breaker_clear(claim_probe=True)
                now = time.monotonic()
                stale = (
                    now - loaded_at >= ANALYZE_CLIENT_REFRESH_SEC
                    or loaded_nonce != _analysis_client_reload_nonce
                )
                if client is None or not getattr(client, "model", None) or stale:
                    try:
                        client = _load_analysis_client()
                        loaded_at = time.monotonic()
                        loaded_nonce = _analysis_client_reload_nonce
                    except Exception as exc:
                        # 未配置模型是常态：保持逐条重试（配好模型立刻生效），
                        # 但不再每条都打整段堆栈。
                        client = None
                        if _due("client"):
                            logger.warning(
                                "分析 worker-%s 模型客户端不可用（%ss 内同类告警只打一次，"
                                "新闻留在库里等补扫）：%s: %s",
                                worker_index,
                                ANALYZE_ERROR_LOG_INTERVAL_SEC,
                                type(exc).__name__,
                                str(exc)[:200],
                            )
                t0 = time.monotonic()
                done_ids = await analyze_many(client, batch)
                done_set = {int(x) for x in (done_ids or [])}
                missed_ids = [int(x) for x in batch if int(x) not in done_set]
                if done_ids:
                    elapsed = max(0.0, time.monotonic() - t0)
                    self._metric_analyze_sec.append(elapsed)
                    logger.debug(
                        "分析完成 worker-%s ids=%s（批量 %s 条，耗时 %.2fs）",
                        worker_index,
                        done_ids,
                        len(batch),
                        elapsed,
                    )
                    self._schedule_strong_signals(done_ids)
                if missed_ids:
                    # 调用失败/解析未完成：短延迟重入队，不等 5 分钟补扫门闩。
                    self._schedule_analyze_retry(missed_ids)
            except Exception:
                if _due("analyze"):
                    logger.exception(
                        "分析队列 worker-%s 异常 ids=%s（%ss 内同类异常只打一次）",
                        worker_index,
                        batch,
                        ANALYZE_ERROR_LOG_INTERVAL_SEC,
                    )
                else:
                    logger.debug(
                        "分析队列 worker-%s 异常 ids=%s",
                        worker_index,
                        batch,
                        exc_info=True,
                    )
                # 整批异常同样快重试，避免只靠 catchup。
                self._schedule_analyze_retry([int(x) for x in batch])
            finally:
                if holding_probe:
                    release_analysis_breaker_probe()
                for item_id in batch:
                    self._queued_ids.discard(item_id)
                    self._analyze_queue.task_done()

    async def _push_strong_signals(self, news_ids: list[int]) -> None:
        """强信号主动推送；只有真正跑起来的调度器才推，避免测试/离线实例乱发通知。

        并发推送：各 id 的 DB 读取、格式化可以并行，内部限流锁保证通知速率不被突破。
        任何一条失败不影响其余。
        """
        if _active_scheduler is not self or not news_ids:
            return

        async def _push_one(nid: int) -> None:
            try:
                await push_if_strong(nid)
            except Exception:
                logger.exception("强信号推送异常 id=%s", nid)

        await asyncio.gather(*[_push_one(nid) for nid in news_ids])
        await self._maybe_trigger_opportunity_refresh(news_ids)

    def _inspect_batch_signals(self, news_ids: list[int]) -> tuple[bool, bool, list[str]]:
        """检查本批已分析新闻：(是否有强信号, 是否命中模拟盘持仓直接重大利空, 直接正向催化 A 股列表)。"""
        if not news_ids:
            return False, False, []
        from src.modules.paper_trading.paper_trading_engine import (
            NEWS_BEARISH_EXIT_BULLISH,
            NEWS_BEARISH_EXIT_ENABLED,
            NEWS_BEARISH_EXIT_MAX_FANOUT,
            NEWS_BEARISH_EXIT_RELATION,
        )
        from src.modules.strategy.entry_candidates import (
            EVENT_DRIVEN_MAX_FANOUT,
            EVENT_DRIVEN_MIN_BULLISH,
            EVENT_DRIVEN_MIN_RELATION,
            _is_st_name,
            is_cn_list_symbol,
        )
        from src.platform.persistence.models import MarketNews, PaperTradingPosition

        db = SessionLocal()
        try:
            rows = (
                db.query(
                    MarketNews.relation_level,
                    MarketNews.bullish_level,
                    MarketNews.relations_stocks,
                )
                .filter(MarketNews.id.in_(news_ids), MarketNews.analyzed == 1)
                .all()
            )
            has_strong = any(is_strong_signal(rel, bull) for rel, bull, _ in rows)
            bearish_codes: set[str] = set()
            bullish_codes: set[str] = set()
            for rel, bull, rel_stocks in rows:
                rel_i = int(rel or 0)
                bull_i = int(bull or 0)
                rel_items = [x for x in (rel_stocks or []) if isinstance(x, dict)]
                uniq_pairs: dict[str, str] = {}
                for item in rel_items:
                    code = str(item.get("code") or "").strip().upper()
                    if code and code not in uniq_pairs:
                        uniq_pairs[code] = str(item.get("name") or "").strip()
                if not uniq_pairs:
                    continue
                if (
                    NEWS_BEARISH_EXIT_ENABLED
                    and rel_i >= int(NEWS_BEARISH_EXIT_RELATION)
                    and bull_i <= int(NEWS_BEARISH_EXIT_BULLISH)
                    and len(uniq_pairs) <= int(NEWS_BEARISH_EXIT_MAX_FANOUT)
                ):
                    bearish_codes.update(uniq_pairs.keys())
                if (
                    rel_i >= int(EVENT_DRIVEN_MIN_RELATION)
                    and bull_i >= int(EVENT_DRIVEN_MIN_BULLISH)
                    and len(uniq_pairs) <= int(EVENT_DRIVEN_MAX_FANOUT)
                ):
                    for code, sname in uniq_pairs.items():
                        if is_cn_list_symbol(code) and not _is_st_name(sname):
                            bullish_codes.add(code)

            hits_open_position = False
            if bearish_codes:
                open_syms = {
                    str(sym or "").strip().upper()
                    for (sym,) in db.query(PaperTradingPosition.stock_symbol)
                    .filter(
                        PaperTradingPosition.status == "open",
                        PaperTradingPosition.stock_market == "CN",
                    )
                    .all()
                }
                hits_open_position = bool(bearish_codes & open_syms)
            return has_strong, hits_open_position, sorted(bullish_codes)
        except Exception:
            return False, False, []
        finally:
            db.close()

    async def _run_fast_path_for_symbols(self, symbols: list[str]) -> None:
        """执行单票快车道增量刷新；若产出可执行信号，按短防抖立即唤醒模拟盘建仓扫描。"""
        uniq = sorted({str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()})
        if not uniq:
            return
        try:
            from src.modules.strategy.strategy_engine import (
                refresh_strategy_signals_for_symbols,
            )

            t0 = time.monotonic()
            fast_res = await asyncio.to_thread(
                refresh_strategy_signals_for_symbols, uniq
            )
            elapsed = max(0.0, time.monotonic() - t0)
            self._metric_fast_path_sec.append(elapsed)
            # 全量刷新占锁时勿丢票：挂回 pending，主要由 finish 钩子在 0.2s 内秒级拉起；
            # 定时退避仅作异常兜底（初始 15s，避免在 10~12s 全量刷新中途白撞一次）。
            if (fast_res or {}).get("skipped") == "refresh_busy":
                self._pending_fast_symbols.update(uniq)
                delay = float(self._fast_busy_backoff_sec or 15.0)
                self._fast_busy_backoff_sec = min(45.0, max(15.0, delay) * 1.5)
                self._schedule_fast_path_flush(delay, replace=True)
                logger.info(
                    "[事件驱动] 快车道遇全量刷新忙，%s 只标的已挂起 %.1fs 后补跑（耗时 %.2fs）",
                    len(uniq),
                    delay,
                    elapsed,
                )
                return
            self._fast_busy_backoff_sec = 15.0
            actionable = list((fast_res or {}).get("actionable_symbols") or [])
            if actionable:
                now_scan = time.monotonic()
                last_scan = getattr(self, "_last_paper_entry_scan_at", 0.0)
                rem_scan = (
                    0.0
                    if not last_scan
                    else max(0.0, EVENT_PAPER_ENTRY_SCAN_COOLDOWN_SEC - (now_scan - last_scan))
                )
                if rem_scan <= 0.0:
                    self._last_paper_entry_scan_at = now_scan
                    self._pending_entry_scan = False
                    from src.modules.paper_trading.paper_trading_engine import ENGINE

                    logger.info(
                        "[事件驱动] 快车道产出可执行信号 %s（耗时 %.2fs），立即唤醒模拟盘建仓扫描",
                        actionable,
                        elapsed,
                    )
                    await ENGINE.request_scan_soon()
                else:
                    self._pending_entry_scan = True
                    self._schedule_entry_scan_flush(rem_scan)
        except Exception:
            logger.warning("事件驱动单票快车道刷新失败", exc_info=True)

    def _schedule_entry_scan_flush(self, delay_sec: float, *, replace: bool = False) -> None:
        """建仓唤醒冷却期结束后若期间快车道又产出可执行信号，自动补扫一次模拟盘。

        非 trading 不清 pending，顺延到下一连续竞价（与快车道对齐）。
        """
        if self._entry_flush_task is not None and not self._entry_flush_task.done():
            if not replace:
                return
            self._entry_flush_task.cancel()

        async def _flush() -> None:
            try:
                await asyncio.sleep(max(0.05, float(delay_sec)))
                if not self._pending_entry_scan:
                    return
                if market_phase() != "trading":
                    defer = seconds_until_trading()
                    logger.debug("建仓补扫非交易时段顺延 %.1fs", defer)
                    self._schedule_entry_scan_flush(defer, replace=True)
                    return
                self._pending_entry_scan = False
                self._last_paper_entry_scan_at = time.monotonic()
                from src.modules.paper_trading.paper_trading_engine import ENGINE

                logger.info("[事件驱动] 冷却期后补扫快车道新产出的可执行信号")
                await ENGINE.request_scan_soon()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("事件驱动延迟补扫模拟盘建仓失败", exc_info=True)

        self._entry_flush_task = asyncio.create_task(
            _flush(), name="news_flow_entry_scan_flush"
        )

    def _schedule_fast_path_flush(self, delay_sec: float, *, replace: bool = False) -> None:
        """冷却期结束后把期间积攒的待刷新标的合并补跑一次快车道，确保零漏票。

        非 trading（午休/盘前等）不清空 pending，而是顺延到下一连续竞价窗口再刷。
        """
        if self._fast_flush_task is not None and not self._fast_flush_task.done():
            if not replace:
                return
            self._fast_flush_task.cancel()

        async def _flush() -> None:
            try:
                await asyncio.sleep(max(0.05, float(delay_sec)))
                if market_phase() != "trading":
                    # 保留标的，挂到开盘（或下一轮询）再刷，避免午休分析成果被清掉。
                    defer = seconds_until_trading()
                    logger.debug(
                        "快车道非交易时段顺延 %.1fs pending=%s",
                        defer,
                        len(self._pending_fast_symbols),
                    )
                    self._schedule_fast_path_flush(defer, replace=True)
                    return
                symbols = sorted(self._pending_fast_symbols)
                self._pending_fast_symbols.clear()
                if not symbols:
                    return
                self._last_fast_path_at = time.monotonic()
                await self._run_fast_path_for_symbols(symbols)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("快车道延迟补刷异常", exc_info=True)

        self._fast_flush_task = asyncio.create_task(
            _flush(), name="news_flow_fast_path_flush"
        )

    def _schedule_opp_refresh_flush(self, delay_sec: float, *, replace: bool = False) -> None:
        """全量机会刷新冷却结束或解锁后，自动补跑期间挂起的宏观强信号全量刷新。

        非 trading 不清 pending，顺延到下一连续竞价（与快车道对齐）。
        """
        if self._opp_flush_task is not None and not self._opp_flush_task.done():
            if not replace:
                return
            self._opp_flush_task.cancel()

        async def _flush() -> None:
            try:
                await asyncio.sleep(max(0.05, float(delay_sec)))
                if not self._pending_opp_refresh:
                    return
                if market_phase() != "trading":
                    defer = seconds_until_trading()
                    logger.debug("宏观机会刷新非交易时段顺延 %.1fs", defer)
                    self._schedule_opp_refresh_flush(defer, replace=True)
                    return
                self._pending_opp_refresh = False
                from src.modules.research.context_scheduler import (
                    trigger_opportunity_refresh_soon,
                )

                started = await trigger_opportunity_refresh_soon(
                    reason="news_strong_signal_deferred"
                )
                if started:
                    self._last_opp_refresh_at = time.monotonic()
                else:
                    # 仍忙：重新挂起，待全量 finish 钩子再次拉起
                    self._pending_opp_refresh = True
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("宏观强信号延迟补刷机会池失败", exc_info=True)

        self._opp_flush_task = asyncio.create_task(
            _flush(), name="news_flow_opp_refresh_flush"
        )

    def _on_opportunity_refresh_finish(self, *, name: str, state: dict) -> None:
        """全量机会刷新结束后立刻冲一次 pending 快车道或宏观补刷，避免固定退避空转。

        ``finish`` 常在工作线程调用，因此用 ``call_soon_threadsafe`` 回到事件循环。
        """
        if name != "refresh":
            return
        has_fast = bool(self._pending_fast_symbols)
        has_opp = bool(self._pending_opp_refresh)
        if not has_fast and not has_opp:
            return
        if has_fast:
            self._fast_busy_backoff_sec = 15.0
        loop = getattr(self, "_asyncio_loop", None)
        if loop is None or not loop.is_running():
            return

        def _kick() -> None:
            if self._pending_fast_symbols:
                self._schedule_fast_path_flush(0.2, replace=True)
            if self._pending_opp_refresh:
                # 稍微错开 1s，优先让单票快车道先写完
                self._schedule_opp_refresh_flush(1.0, replace=True)

        try:
            loop.call_soon_threadsafe(_kick)
        except Exception:
            logger.debug("调度 finish 补跑失败", exc_info=True)

    def _schedule_exit_scan_flush(self, delay_sec: float, *, replace: bool = False) -> None:
        """利空风控冷却期结束后若期间仍有持仓命中利空，自动补扫一次模拟盘。

        非 trading/break 不清 pending，顺延到下一平仓窗口（与 entry/fast/opp 对齐）。
        """
        if self._exit_flush_task is not None and not self._exit_flush_task.done():
            if not replace:
                return
            self._exit_flush_task.cancel()

        async def _flush() -> None:
            try:
                await asyncio.sleep(max(0.05, float(delay_sec)))
                if not self._pending_exit_scan:
                    return
                # 平仓窗口含午休：break 也补扫，与纸面 _is_exit_session 对齐。
                if market_phase() not in ("trading", "break"):
                    defer = seconds_until_exit_session()
                    logger.debug("利空风控补扫非平仓窗口顺延 %.1fs", defer)
                    self._schedule_exit_scan_flush(defer, replace=True)
                    return
                self._pending_exit_scan = False
                self._last_paper_exit_scan_at = time.monotonic()
                from src.modules.paper_trading.paper_trading_engine import ENGINE

                logger.info("[事件驱动] 冷却期后补扫持仓重大利空风控")
                await ENGINE.request_scan_soon()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("事件驱动延迟补扫模拟盘风控失败", exc_info=True)

        self._exit_flush_task = asyncio.create_task(
            _flush(), name="news_flow_exit_scan_flush"
        )

    async def _flush_after_breaker_clear(self) -> None:
        """熔断刚解除：立刻捞未分析新闻入队，不设 CATCHUP_MIN_AGE 门闩。"""
        if analysis_breaker_remaining() > 0:
            return
        try:
            enqueued = self._enqueue_unanalyzed(
                limit=max(20, ANALYZE_QUEUE_MAXSIZE),
                log_label="熔断恢复补扫",
                job_id="news_flow_analyze_breaker_recovery",
                older_than=None,
                newer_than=(
                    datetime.now(timezone.utc) - timedelta(hours=int(CATCHUP_MAX_AGE_HOURS))
                    if CATCHUP_MAX_AGE_HOURS > 0
                    else None
                ),
            )
            if enqueued:
                logger.info("熔断恢复补扫入队 enqueued=%s", enqueued)
        except Exception:
            logger.debug("熔断恢复补扫失败", exc_info=True)

    async def _maybe_trigger_opportunity_refresh(self, news_ids: list[int]) -> None:
        """盘中分析产出信号时联动下游（事件 → 机会 → 模拟盘秒级闭环，Trailing Debounce 零漏票）：
        1. 若命中当前模拟盘持仓的个股直接重大利空：未在冷却期立即唤醒模拟盘风控扫描；
           在 30s 冷却期内则标记待补扫，到期自动补扫，不漏第二只持仓；
           午休（break）同样可立即唤醒风控（纸面平仓窗口含 break）；
           盘前/盘后命中则挂起 `_pending_exit_scan`，顺延到下一平仓窗口；
        2. 若命中直接正向个股催化：未在冷却期立即走「单票快车道」（1-2s）；
           在 10s 冷却期内则并入 `_pending_fast_symbols`，到期合并补跑，零漏票；
           快车道产出可执行信号后立即唤醒模拟盘建仓；
           午休/盘前分析出的个股催化写入 pending，顺延到下一 trading 再刷；
           仅宏观强信号则挂起 `_pending_opp_refresh`，开盘补刷机会池；
        3. 若仅出现宏观/行业级强信号（无明确单票），按 180s 防抖触发全量机会池刷新兜底。
        """
        def _remaining(attr: str, cooldown: float, now_ts: float) -> float:
            last = getattr(self, attr, 0.0)
            if not last:
                return 0.0
            return max(0.0, cooldown - (now_ts - last))

        has_strong, hits_open_position, bullish_symbols = await asyncio.to_thread(
            self._inspect_batch_signals, news_ids
        )
        phase = market_phase()
        now_post = time.monotonic()

        # 非连续竞价：积攒快车道标的 / 宏观强信号并挂到开盘；午休仍可触发持仓利空风控。
        if phase != "trading":
            defer = seconds_until_trading()
            if bullish_symbols:
                self._pending_fast_symbols.update(bullish_symbols)
                self._schedule_fast_path_flush(defer)
                logger.info(
                    "[事件驱动] 非交易时段积攒快车道标的 %s，顺延 %.0fs phase=%s",
                    sorted(set(bullish_symbols))[:8],
                    defer,
                    phase,
                )
            elif has_strong:
                # 仅宏观/行业强信号：开盘补刷机会池（有个股催化时走快车道即可）。
                self._pending_opp_refresh = True
                self._schedule_opp_refresh_flush(defer)
                logger.info(
                    "[事件驱动] 非交易时段挂起宏观强信号机会刷新，顺延 %.0fs phase=%s",
                    defer,
                    phase,
                )
            if hits_open_position:
                if phase == "break":
                    exit_rem = _remaining(
                        "_last_paper_exit_scan_at",
                        EVENT_PAPER_EXIT_SCAN_COOLDOWN_SEC,
                        now_post,
                    )
                    if exit_rem <= 0.0:
                        self._last_paper_exit_scan_at = now_post
                        self._pending_exit_scan = False
                        try:
                            from src.modules.paper_trading.paper_trading_engine import ENGINE

                            logger.info(
                                "[事件驱动] 午休持仓命中重大利空，立即触发模拟盘风控扫描"
                            )
                            await ENGINE.request_scan_soon()
                        except Exception:
                            logger.debug("事件驱动午休风控扫描失败", exc_info=True)
                    else:
                        self._pending_exit_scan = True
                        self._schedule_exit_scan_flush(exit_rem)
                else:
                    # 盘前/盘后：挂起，顺延到下一平仓窗口（trading|break）
                    self._pending_exit_scan = True
                    self._schedule_exit_scan_flush(seconds_until_exit_session())
                    logger.info(
                        "[事件驱动] 非平仓窗口挂起持仓利空风控，顺延 %.0fs phase=%s",
                        seconds_until_exit_session(),
                        phase,
                    )
            return

        # 在 await 返回后再次校验并立即落时间戳，消除双 worker 并发完成时的防抖竞态
        exit_rem = _remaining("_last_paper_exit_scan_at", EVENT_PAPER_EXIT_SCAN_COOLDOWN_SEC, now_post)
        should_exit_scan = hits_open_position and exit_rem <= 0.0
        if should_exit_scan:
            self._last_paper_exit_scan_at = now_post
            self._pending_exit_scan = False
        elif hits_open_position:
            self._pending_exit_scan = True
            self._schedule_exit_scan_flush(exit_rem)

        fast_rem = _remaining("_last_fast_path_at", EVENT_FAST_PATH_COOLDOWN_SEC, now_post)
        should_fast_path = bool(bullish_symbols) and fast_rem <= 0.0
        fast_run_symbols: list[str] = []
        if should_fast_path:
            self._last_fast_path_at = now_post
            # 顺带合并可能已积攒的待刷新标的
            fast_run_symbols = sorted(set(bullish_symbols) | self._pending_fast_symbols)
            self._pending_fast_symbols.clear()
        elif bullish_symbols:
            self._pending_fast_symbols.update(bullish_symbols)
            self._schedule_fast_path_flush(fast_rem)

        opp_rem = _remaining("_last_opp_refresh_at", EVENT_OPPORTUNITY_REFRESH_COOLDOWN_SEC, now_post)
        should_opp_refresh = has_strong and not bullish_symbols and opp_rem <= 0.0
        if has_strong and not bullish_symbols and opp_rem > 0.0:
            self._pending_opp_refresh = True
            self._schedule_opp_refresh_flush(opp_rem)

        if should_exit_scan:
            try:
                from src.modules.paper_trading.paper_trading_engine import ENGINE

                logger.info("[事件驱动] 持仓命中直接重大利空，立即触发模拟盘风控扫描")
                await ENGINE.request_scan_soon()
            except Exception:
                logger.debug("事件驱动触发模拟盘风控扫描失败", exc_info=True)

        if should_fast_path:
            await self._run_fast_path_for_symbols(fast_run_symbols)

        if should_opp_refresh:
            try:
                from src.modules.research.context_scheduler import trigger_opportunity_refresh_soon

                started = await trigger_opportunity_refresh_soon(reason="news_strong_signal")
                if started:
                    self._last_opp_refresh_at = time.monotonic()
                    self._pending_opp_refresh = False
                else:
                    # 全量刷新占锁忙：不误打 180s 冷却，挂起待 finish 钩子补跑。
                    self._pending_opp_refresh = True
                    logger.info("[事件驱动] 宏观强信号触发机会刷新遇忙，已挂起待本轮刷新结束后补跑")
            except Exception:
                logger.debug("事件驱动触发机会刷新失败", exc_info=True)

    def _schedule_strong_signals(self, news_ids: list[int]) -> None:
        """把推送丢到后台：推送渠道（webhook/邮件）慢的时候不能卡住队列消费。"""
        if _active_scheduler is not self:
            return
        task = asyncio.create_task(
            self._push_strong_signals(list(news_ids)),
            name="news_flow_push_strong",
        )
        self._push_tasks.add(task)
        task.add_done_callback(self._push_tasks.discard)

    def _record_ingest_lag(self, created_ids: list[int]) -> None:
        """采样记录本轮新入库快讯的发现延迟（created_at - news_time，仅统计 <= 1h 的实时流）。"""
        if not created_ids:
            return
        from src.platform.persistence.models import MarketNews

        db = SessionLocal()
        try:
            rows = (
                db.query(MarketNews.news_time, MarketNews.created_at)
                .filter(MarketNews.id.in_(created_ids[:20]))
                .all()
            )
            for nt, ct in rows:
                if nt is None or ct is None:
                    continue
                if nt.tzinfo is None:
                    nt = nt.replace(tzinfo=timezone.utc)
                if ct.tzinfo is None:
                    ct = ct.replace(tzinfo=timezone.utc)
                lag = (ct - nt).total_seconds()
                if 0.0 <= lag <= 3600.0:
                    self._metric_ingest_lag_sec.append(lag)
        except Exception:
            pass
        finally:
            db.close()

    def _enqueue_created_ids(self, created_ids: list[int]) -> int:
        """采集后：直接把本轮新入库 id 入队（不查库扫全量 pending）。

        盘中优先将已标注明确个股代码的快讯插到队列前部，避免被宏观/泛财经条目堵住；
        开启 allow_preempt：队列满时抢占最老存量给新采集的新闻让位。
        若 AI 处于余额/鉴权长熔断期，只保留 DB 入库、不再往内存队列灌入，避免恢复瞬间泄洪。
        """
        if created_ids:
            self._record_ingest_lag(created_ids)
        from src.modules.market.news_analysis import is_quota_breaker_active

        if is_quota_breaker_active():
            rem = analysis_breaker_remaining()
            logger.debug(
                "AI 配额/鉴权长熔断中（剩余 %.0fs），采集新入库 %s 条暂不入分析队列（恢复后由补扫消费）",
                rem,
                len(created_ids),
            )
            return 0
        fast = should_run_fast_ingest(market_phase())
        ordered_ids = (
            _prioritize_stock_news_ids(created_ids)
            if len(created_ids) > 1 and fast
            else list(created_ids)
        )
        with track_job_run(
            "news_flow", "news_flow_analyze_after_ingest", persist_idle=False
        ) as summary:
            enqueued, skipped_full, preempted_old = self._enqueue_news_ids(
                ordered_ids,
                log_label="采集后分析",
                allow_preempt=True,
                # 盘中真插队：越过队列中已有宏观/无代码存量，避免只重排本轮仍堵在队尾。
                jump_stock_to_front=fast,
            )
            self._record_enqueue_metrics(
                "采集后分析", enqueued, skipped_full, preempted_old
            )
            summary["candidates"] = len(created_ids)
            summary["enqueued"] = enqueued
            summary["skipped_full"] = skipped_full
            summary["preempted_old"] = preempted_old
            summary["qsize"] = self._analyze_queue.qsize()
            if enqueued <= 0:
                summary["_idle"] = True
        return enqueued

    def _enqueue_catchup(self) -> None:
        """补扫：只捞入库超过 N 分钟、且未超出时效上限的未分析 id（漏入队 / 队列满 / 历史积压）。"""
        rem = analysis_breaker_remaining()
        if rem > 0:
            logger.debug("AI 分析熔断中（剩余 %.0fs），本轮遗漏补扫跳过入队", rem)
            with track_job_run("news_flow", "news_flow_analyze", persist_idle=False) as summary:
                summary["enqueued"] = 0
                summary["breaker_remaining_sec"] = round(rem, 1)
                summary["_idle"] = True
            return
        # 先清掉已超分析时效窗的僵尸未分析，避免 pending 指标长期虚高、误导运维。
        if CATCHUP_MAX_AGE_HOURS > 0:
            try:
                from src.modules.market.news_store import expire_stale_unanalyzed

                db = SessionLocal()
                try:
                    expire_stale_unanalyzed(
                        db,
                        max_age_hours=int(CATCHUP_MAX_AGE_HOURS),
                        limit=max(100, ANALYZE_QUEUE_MAXSIZE),
                    )
                finally:
                    db.close()
            except Exception:
                logger.exception("清理超窗未分析快讯失败")
        now_utc = datetime.now(timezone.utc)
        older_than = now_utc - timedelta(
            minutes=max(1, int(CATCHUP_MIN_AGE_MINUTES))
        )
        newer_than = (
            now_utc - timedelta(hours=int(CATCHUP_MAX_AGE_HOURS))
            if CATCHUP_MAX_AGE_HOURS > 0
            else None
        )
        # 最多只占队列的一半：全占满会让「刚采集到的新新闻」直接 skipped_full。
        limit = max(
            CATCHUP_ANALYZE_LIMIT,
            int(ANALYZE_QUEUE_MAXSIZE * CATCHUP_QUEUE_SHARE),
        )
        self._enqueue_unanalyzed(
            limit=limit,
            log_label="事件驱动遗漏扫描",
            job_id="news_flow_analyze",
            older_than=older_than,
            newer_than=newer_than,
        )

    async def _ingest_job(self) -> None:
        """定时采集：按市场阶段节流，休市/午休/夜间自动降频。"""
        phase = market_phase()
        interval = ingest_min_interval_sec(phase)
        if interval > 0 and self._last_ingest_at:
            elapsed = time.monotonic() - self._last_ingest_at
            if elapsed < interval:
                if self._last_throttle_phase != phase:
                    self._last_throttle_phase = phase
                    logger.debug(
                        "采集节流：阶段=%s 最小间隔=%ss 距上轮=%.0fs，本轮跳过",
                        phase,
                        interval,
                        elapsed,
                    )
                return
        self._last_throttle_phase = None
        # 盘中高频快通道活跃时，3 分钟全源轮次跳过已由快通道 30s 抓取的主源，避免整点重复请求。
        exclude = (
            FAST_INGEST_SOURCES
            if (
                FAST_INGEST_INTERVAL_SEC > 0
                and FAST_INGEST_SOURCES
                and should_run_fast_ingest(phase)
            )
            else None
        )
        if exclude:
            try:
                params = inspect.signature(self._run_ingest).parameters
                if "exclude_sources" in params or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
                ):
                    await self._run_ingest(exclude_sources=exclude)
                    return
            except (TypeError, ValueError):
                pass
        await self._run_ingest()

    async def _fast_ingest_job(self) -> None:
        """盘中高频快讯轮询：仅抓取首发最快、免详情页的主源（默认 cls/eastmoney）。"""
        if FAST_INGEST_INTERVAL_SEC <= 0 or not FAST_INGEST_SOURCES:
            return
        if not should_run_fast_ingest(market_phase()):
            return
        await self._run_ingest(
            trigger_source="schedule",
            only_sources=FAST_INGEST_SOURCES,
            job_id="news_flow_ingest_fast",
            update_throttle_clock=False,
        )

    async def ingest_now(self) -> dict:
        """页面手动采集：与定时采集共用互斥，并带冷却。"""
        wait = int(self._manual_ingest_until - time.monotonic())
        if wait > 0:
            return {"status": "cooldown", "retry_after": wait}
        if self._ingesting:
            return {"status": "busy"}
        self._manual_ingest_until = time.monotonic() + MANUAL_INGEST_COOLDOWN_SEC
        # 手动采集是用户主动发起的，本条新闻要立刻分析：否则周末/夜间会
        # 被跨轮攒批拖住半小时，页面上看不到结果。
        self._force_immediate_until = (
            time.monotonic() + FORCE_IMMEDIATE_AFTER_MANUAL_SEC
        )
        # 全量互斥；快采可并行，手动走全量路径。
        result = await self._run_ingest(trigger_source="manual")
        if result is None:
            return {"status": "busy"}
        if result.pop("failed", False):
            self._manual_ingest_until = 0.0
            return {"status": "failed"}
        return {"status": "ok", **result}

    async def _run_ingest(
        self,
        *,
        trigger_source: str = "schedule",
        only_sources: tuple[str, ...] | list[str] | set[str] | None = None,
        exclude_sources: tuple[str, ...] | list[str] | set[str] | None = None,
        job_id: str = "news_flow_ingest",
        update_throttle_clock: bool = True,
    ) -> dict | None:
        """采集一轮并把新 id 入分析队列；同类采集已在跑时返回 None。

        高频快采（``only_sources``）与全量采集分锁，全量占锁时快通道仍可旁路写入。
        """
        is_fast = bool(only_sources)
        if is_fast:
            if self._ingesting_fast:
                return None
            self._ingesting_fast = True
        else:
            if self._ingesting:
                return None
            self._ingesting = True
        created_ids: list[int] = []
        counts: dict[str, int] = {}
        failed = False
        try:
            with track_job_run(
                "news_flow",
                job_id,
                trigger_source=trigger_source,
                persist_idle=False,
            ) as summary:
                # 采集是同步网络 IO，放线程里跑，避免卡住事件循环。
                # 仅在需要筛选源且目标函数支持该关键字参数时传入，保持与既有 mock 兼容。
                call_kwargs: dict = {}
                if only_sources or exclude_sources:
                    try:
                        params = inspect.signature(ingest_news_sources).parameters
                        if only_sources and ("only_sources" in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())):
                            call_kwargs["only_sources"] = only_sources
                        if exclude_sources and ("exclude_sources" in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())):
                            call_kwargs["exclude_sources"] = exclude_sources
                    except (TypeError, ValueError):
                        if only_sources:
                            call_kwargs["only_sources"] = only_sources
                if call_kwargs:
                    result = (
                        await asyncio.to_thread(ingest_news_sources, **call_kwargs)
                        or {}
                    )
                else:
                    result = await asyncio.to_thread(ingest_news_sources) or {}
                created_ids = [
                    int(x) for x in (result.get("created_ids") or []) if x is not None
                ]
                counts = {
                    str(key): int(value or 0)
                    for key, value in (result.get("sources") or {}).items()
                }
                summary["sources"] = counts
                summary["created"] = len(created_ids)
                total = sum(counts.values())
                if total <= 0:
                    summary["_idle"] = True
                else:
                    logger.info(
                        "事件驱动采集(%s)：入库 %s（%s）",
                        job_id,
                        total,
                        " ".join(f"{key}={value}" for key, value in counts.items()),
                    )
        except Exception:
            failed = True
            logger.exception("事件驱动采集失败 job_id=%s", job_id)
        finally:
            if is_fast:
                self._ingesting_fast = False
            else:
                self._ingesting = False
        if not failed and update_throttle_clock:
            # 只有成功的全量轮次才推进节流时钟：失败时下一 tick 应立刻重试，
            # 高频主源轮次不应干扰全量采集节流。
            self._last_ingest_at = time.monotonic()
        # 不 await：本轮新 id 直接入队；队列满则多余跳过，由 catchup 补。
        enqueued = self._enqueue_created_ids(created_ids) if created_ids else 0
        return {
            **counts,
            "created": len(created_ids),
            "enqueued": enqueued,
            "failed": failed,
        }

    async def _analyze_catchup_job(self) -> None:
        """定时扫遗漏：把库里未分析 id 补进队列。"""
        self._enqueue_catchup()

    async def _digest_job(self) -> None:
        if self._digesting:
            return
        self._digesting = True
        try:
            with track_job_run("news_flow", "news_flow_digest") as summary:
                result = await job_news_digest_hourly()
                if isinstance(result, dict):
                    summary.update(result)
                elif result is not None:
                    summary["result"] = result
        except Exception:
            logger.exception("事件驱动速览失败")
        finally:
            self._digesting = False

    def _ensure_workers(self) -> None:
        alive = [t for t in self._analyze_worker_tasks if t is not None and not t.done()]
        self._analyze_worker_tasks = alive
        need = max(1, int(ANALYZE_WORKER_CONCURRENCY or 1)) - len(alive)
        for i in range(need):
            idx = len(self._analyze_worker_tasks)
            task = asyncio.create_task(
                self._analyze_worker(idx),
                name=f"news_flow_analyze_worker_{idx}",
            )
            self._analyze_worker_tasks.append(task)

    def stats(self) -> dict:
        """队列积压 / 待分析存量，供页面与监控读取。"""
        from src.modules.market.news_store import count_pending_analysis

        db = SessionLocal()
        try:
            newer_than = (
                datetime.now(timezone.utc) - timedelta(hours=int(CATCHUP_MAX_AGE_HOURS))
                if CATCHUP_MAX_AGE_HOURS > 0
                else None
            )
            pending = count_pending_analysis(db, newer_than=newer_than)
            sources = source_summary(db)
        except Exception:
            pending = -1
            sources = []
        finally:
            db.close()
        phase = market_phase()
        failover_cooldown: list[dict] = []
        try:
            from src.platform.ai.ai_failover import failover_cooldown_snapshot

            failover_cooldown = failover_cooldown_snapshot()
        except Exception:
            failover_cooldown = []
        return {
            "queue_size": self._analyze_queue.qsize(),
            "queue_max": ANALYZE_QUEUE_MAXSIZE,
            "queue_in_flight": len(self._queued_ids),
            "workers": len([t for t in self._analyze_worker_tasks if not t.done()]),
            "worker_concurrency": ANALYZE_WORKER_CONCURRENCY,
            "batch_size": effective_batch_size(phase),
            "batch_size_trading": BATCH_ANALYZE_SIZE_TRADING,
            "batch_linger_sec": batch_linger_sec(phase),
            "pending_analysis": pending,
            "ingesting": self._ingesting,
            "digesting": self._digesting,
            "market_phase": phase,
            "ingest_min_interval_sec": ingest_min_interval_sec(phase),
            "fast_ingest_sources": list(FAST_INGEST_SOURCES),
            "fast_ingest_interval_sec": FAST_INGEST_INTERVAL_SEC,
            "analysis_breaker": analysis_breaker_info(),
            "enqueue_pressure": {
                "skipped_full_total": int(self._metric_skipped_full_total),
                "preempted_old_total": int(self._metric_preempted_old_total),
                "recent": list(self._metric_enqueue_events),
            },
            "failover_cooldown": failover_cooldown,
            "latency_metrics": {
                "ingest_lag": _summarize_latency(self._metric_ingest_lag_sec),
                "analyze_batch": _summarize_latency(self._metric_analyze_sec),
                "fast_path": _summarize_latency(self._metric_fast_path_sec),
            },
            "news_sources": sources,
        }

    def start(self) -> None:
        self._ensure_workers()
        # 恢复被服务商级 400 误扣满失败次数的快讯，使其重新进入补扫窗口。
        try:
            from src.modules.market.news_store import reset_exhausted_analyze_failures

            db = SessionLocal()
            try:
                newer_than = (
                    datetime.now(timezone.utc) - timedelta(hours=int(CATCHUP_MAX_AGE_HOURS))
                    if CATCHUP_MAX_AGE_HOURS > 0
                    else None
                )
                recovered = reset_exhausted_analyze_failures(db, newer_than=newer_than)
                if recovered:
                    logger.info(
                        "已重置 %s 条失败次数用尽的待分析快讯，重新纳入补扫",
                        recovered,
                    )
            finally:
                db.close()
        except Exception:
            logger.debug("启动时重置失败次数用尽快讯异常", exc_info=True)
        # 盘中全源：09:00-14:57 每 3 分钟；盘后：15:00-次日 08:00 每 15 分钟。
        self.scheduler.add_job(
            self._ingest_job,
            "cron",
            minute="*/3",
            hour="9-14",
            id="news_flow_ingest",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        if FAST_INGEST_INTERVAL_SEC > 0 and FAST_INGEST_SOURCES:
            self.scheduler.add_job(
                self._fast_ingest_job,
                "interval",
                seconds=FAST_INGEST_INTERVAL_SEC,
                id="news_flow_ingest_fast",
                replace_existing=True,
                coalesce=True,
                max_instances=1,
            )
        self.scheduler.add_job(
            self._ingest_job,
            "cron",
            minute="*/15",
            hour="15-23,0-8",
            id="news_flow_ingest_after_hours",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self.scheduler.add_job(
            self._analyze_catchup_job,
            "interval",
            minutes=5,
            id="news_flow_analyze",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self.scheduler.add_job(
            self._digest_job,
            "cron",
            hour=f"{REFRESH_HOUR_START}-{REFRESH_HOUR_END}",
            minute=REFRESH_MINUTE,
            id="news_flow_digest",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self.scheduler.start()
        from src.platform.scheduling.job_manager import apply_configs_to_scheduler
        from src.platform.scheduling.scheduler_registry import register
        from src.modules.strategy import refresh_state

        register("news_flow", self.scheduler)
        apply_configs_to_scheduler("news_flow", self.scheduler, timezone=self.scheduler.timezone)
        try:
            self._asyncio_loop = asyncio.get_running_loop()
        except RuntimeError:
            self._asyncio_loop = None
        refresh_state.register_finish_hook(self._on_opportunity_refresh_finish)
        global _active_scheduler
        _active_scheduler = self
        logger.info(
            "事件驱动调度器已启动（不立即采集；盘中*/3@9-14 / 盘后*/15@15-8；"
            "午休%smin / 夜间%smin / 休市%smin 自动降频；"
            "分析队列 maxsize=%s workers=%s 批量=%s；"
            "攒批等待：盘中即时 / 盘后%ds / 夜间与休市%ds）",
            INGEST_INTERVAL_BREAK_SEC // 60,
            INGEST_INTERVAL_NIGHT_SEC // 60,
            INGEST_INTERVAL_NON_TRADING_SEC // 60,
            ANALYZE_QUEUE_MAXSIZE,
            ANALYZE_WORKER_CONCURRENCY,
            BATCH_ANALYZE_SIZE,
            int(BATCH_LINGER_AFTER_CLOSE_SEC),
            int(BATCH_LINGER_NIGHT_SEC),
        )

    def shutdown(self) -> None:
        global _active_scheduler
        if _active_scheduler is self:
            _active_scheduler = None
        try:
            from src.modules.strategy import refresh_state

            refresh_state.unregister_finish_hook(self._on_opportunity_refresh_finish)
        except Exception:
            pass
        for task in self._push_tasks:
            if task is not None and not task.done():
                task.cancel()
        self._push_tasks.clear()
        for task in list(self._analyze_retry_tasks):
            if task is not None and not task.done():
                task.cancel()
        self._analyze_retry_tasks.clear()
        self._pending_analyze_retry_ids.clear()
        for task in (
            self._fast_flush_task,
            self._opp_flush_task,
            self._exit_flush_task,
            self._entry_flush_task,
        ):
            if task is not None and not task.done():
                task.cancel()
        self._fast_flush_task = None
        self._opp_flush_task = None
        self._exit_flush_task = None
        self._entry_flush_task = None
        self._pending_fast_symbols.clear()
        self._pending_opp_refresh = False
        self._pending_exit_scan = False
        self._pending_entry_scan = False
        for task in self._analyze_worker_tasks:
            if task is not None and not task.done():
                task.cancel()
        self._analyze_worker_tasks = []
        try:
            self.scheduler.shutdown(wait=False)
        except Exception:
            pass
        logger.info("事件驱动调度器已关闭")
