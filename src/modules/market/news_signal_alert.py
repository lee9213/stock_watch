"""强信号新闻推送：分析出「高关联 + 明确方向」的新闻时主动通知。

事件驱动链路原本只把结果写进库，等用户打开页面才看得到。这里在分析成功后
把真正够强的信号（关联度高、方向明确）直接推到已配置的通知渠道。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque

from src.platform.notifications.notifier import NotifierManager
from src.platform.notifications.notify_policy import load_notify_policy
from src.platform.persistence.database import SessionLocal
from src.platform.persistence.models import AppSettings, MarketNews, NotifyChannel

logger = logging.getLogger(__name__)

# 关联度达到此值且方向绝对值达到 STRONG_BULLISH_ABS 才算「强信号」
# （驱动机会刷新 / 快车道；与飞书推送门槛分开，避免抬高推送阈值后拖慢策略链路）。
STRONG_RELATION_LEVEL = 7
STRONG_BULLISH_ABS = 6
# 飞书推送：关联度达标且 |利多/利空| ≥ 8。
NOTIFY_RELATION_LEVEL = 7
NOTIFY_BULLISH_ABS = 8
# 开关与渠道：news_signal_alert_enabled=true/false；渠道留空用默认渠道。
ENABLED_KEY = "news_signal_alert_enabled"
CHANNEL_IDS_KEY = "news_signal_alert_channel_ids"
# 限流：每小时最多 N 条、两条之间至少间隔 N 秒，避免批量分析时刷屏。
MAX_PER_HOUR = 8
MIN_INTERVAL_SEC = 20
# 与模拟盘建仓通知跨模块去重窗口（分钟）：同标的已推建仓则跳过利多新闻，避免双推。
CROSS_DEDUPE_WITH_PAPER_MINUTES = 30
# 同标的新闻自身去重窗口（分钟）
SYMBOL_DEDUPE_MINUTES = 25
# 限流尾随补推队列上限
PENDING_NOTIFY_MAX = 48

_sent_at: deque[float] = deque(maxlen=64)
_last_sent = 0.0
# 4 个分析 worker 会并发进来：限流检查与「占位」之间隔着 await notify，
# 不加锁就会同时通过检查、把「每小时最多 6 条 / 间隔 30s」一起突破。
# 推送本身是低频动作（≤6 条/小时），整段串行没有性能问题。
_push_lock = asyncio.Lock()
# 限流未发出的 news_id：间隔到期后尾随补推，避免永久丢票。
_pending_notify_ids: deque[int] = deque()
_pending_notify_set: set[int] = set()
_notify_flush_task: asyncio.Task | None = None


def is_strong_signal(relation_level, bullish_level) -> bool:
    try:
        relation = int(relation_level or 0)
        bullish = int(bullish_level or 0)
    except (TypeError, ValueError):
        return False
    return relation >= STRONG_RELATION_LEVEL and abs(bullish) >= STRONG_BULLISH_ABS


def is_notify_signal(relation_level, bullish_level) -> bool:
    """飞书推送门槛：高关联 + 利多/利空绝对值 ≥ 8。"""
    try:
        relation = int(relation_level or 0)
        bullish = int(bullish_level or 0)
    except (TypeError, ValueError):
        return False
    return relation >= NOTIFY_RELATION_LEVEL and abs(bullish) >= NOTIFY_BULLISH_ABS


def _setting(db, key: str, default: str = "") -> str:
    row = db.query(AppSettings).filter(AppSettings.key == key).first()
    if row is None or row.value is None:
        return default
    return str(row.value)


def _channels(db) -> list[NotifyChannel]:
    raw = _setting(db, CHANNEL_IDS_KEY, "").strip()
    ids = [int(part) for part in raw.replace(" ", "").split(",") if part.isdigit()]
    query = db.query(NotifyChannel).filter(NotifyChannel.enabled.is_(True))
    if ids:
        return query.filter(NotifyChannel.id.in_(ids)).all()
    return query.filter(NotifyChannel.is_default.is_(True)).all()


def _build_notifier(channels: list[NotifyChannel], db=None) -> NotifierManager | None:
    if not channels:
        return None
    try:
        policy = load_notify_policy(db)
    except Exception:  # 配置异常不应阻断推送
        policy = None
    manager = NotifierManager(policy=policy)
    for channel in channels:
        manager.add_channel(channel.type, channel.config or {})
    return manager


def _format(row: MarketNews) -> tuple[str, str]:
    bullish = int(row.bullish_level or 0)
    direction = "利好" if bullish > 0 else "利空"
    sign = f"+{bullish}" if bullish > 0 else str(bullish)
    stocks = row.relations_stocks or []
    names = "、".join(
        f"{item.get('name') or item.get('code')}({item.get('code')})"
        for item in stocks[:3]
        if isinstance(item, dict)
    )
    title = f"事件驱动 · {direction}信号"
    lines = [
        f"【{direction} {sign} · 关联度 {int(row.relation_level or 0)}】",
        row.digest or "",
        f"关联标的：{names or '—'}",
    ]
    reason = (row.bullish_level_reason or row.relation_reason or "").strip()
    if reason:
        lines.append(f"依据：{reason}")
    if row.url:
        lines.append(f"来源：{row.url}")
    return title, "\n\n".join(line for line in lines if line)


def _prune_sent_window(now: float) -> None:
    while _sent_at and now - _sent_at[0] > 3600:
        _sent_at.popleft()


def _rate_limited(now: float) -> bool:
    _prune_sent_window(now)
    if len(_sent_at) >= MAX_PER_HOUR:
        return True
    return now - _last_sent < MIN_INTERVAL_SEC


def _rate_limit_wait_sec(now: float) -> float:
    """距下次可推送的秒数；当前可推返回 0。"""
    _prune_sent_window(now)
    waits: list[float] = []
    if len(_sent_at) >= MAX_PER_HOUR:
        waits.append(max(1.0, 3600.0 - (now - _sent_at[0]) + 0.5))
    gap = MIN_INTERVAL_SEC - (now - _last_sent)
    if gap > 0:
        waits.append(gap)
    return max(waits) if waits else 0.0


def _enqueue_pending_notify(news_id: int) -> None:
    nid = int(news_id)
    if nid in _pending_notify_set:
        return
    while len(_pending_notify_ids) >= PENDING_NOTIFY_MAX:
        old = _pending_notify_ids.popleft()
        _pending_notify_set.discard(old)
    _pending_notify_ids.append(nid)
    _pending_notify_set.add(nid)
    _schedule_notify_flush()


def _schedule_notify_flush(delay_sec: float | None = None) -> None:
    global _notify_flush_task
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    if _notify_flush_task is not None and not _notify_flush_task.done():
        return
    wait = float(
        MIN_INTERVAL_SEC if delay_sec is None else max(0.05, delay_sec)
    )

    async def _flush() -> None:
        global _notify_flush_task
        try:
            await asyncio.sleep(wait)
            while _pending_notify_ids:
                now = time.monotonic()
                rem = _rate_limit_wait_sec(now)
                if rem > 0:
                    _notify_flush_task = None
                    _schedule_notify_flush(rem)
                    return
                nid = _pending_notify_ids.popleft()
                _pending_notify_set.discard(nid)
                try:
                    await push_if_strong(nid)
                except Exception:
                    logger.debug("强信号尾随补推失败 id=%s", nid, exc_info=True)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("强信号尾随补推异常", exc_info=True)
        finally:
            if _notify_flush_task is asyncio.current_task():
                _notify_flush_task = None
            if _pending_notify_ids and (
                _notify_flush_task is None or _notify_flush_task.done()
            ):
                _schedule_notify_flush(_rate_limit_wait_sec(time.monotonic()) or MIN_INTERVAL_SEC)

    _notify_flush_task = asyncio.create_task(
        _flush(), name="news_signal_notify_flush"
    )


async def push_if_strong(news_id: int) -> bool:
    """分析成功后调用：够强就推一条。任何异常只记日志，不影响分析流程。"""
    async with _push_lock:
        return await _push_if_strong_locked(news_id)


async def _push_if_strong_locked(news_id: int) -> bool:
    global _last_sent
    db = SessionLocal()
    try:
        row = db.get(MarketNews, int(news_id))
        if row is None or int(row.analyzed or 0) != 1:
            return False
        if not is_notify_signal(row.relation_level, row.bullish_level):
            return False
        if _setting(db, ENABLED_KEY, "true").strip().lower() != "true":
            return False
        notifier = _build_notifier(_channels(db), db)
        if notifier is None:
            logger.debug("强信号新闻未推送：未配置通知渠道 id=%s", news_id)
            return False
        bullish = int(row.bullish_level or 0)
        title, content = _format(row)
        stock_codes = [
            str(item.get("code") or "").strip().upper()
            for item in (row.relations_stocks or [])
            if isinstance(item, dict) and str(item.get("code") or "").strip()
        ][:3]
    finally:
        db.close()

    now = time.monotonic()
    if _rate_limited(now):
        _enqueue_pending_notify(news_id)
        logger.debug(
            "强信号新闻限流：已入尾随队列 id=%s wait≈%.1fs pending=%s",
            news_id,
            _rate_limit_wait_sec(now),
            len(_pending_notify_ids),
        )
        return False

    from src.platform.notifications.notify_dedupe import (
        check_and_mark_notify,
        claim_notify_slot,
        release_notify_slot,
    )

    # 利多：若同标的刚推过模拟盘建仓，跳过新闻，避免飞书双推。利空始终推。
    if bullish > 0 and stock_codes:
        for code in stock_codes:
            if not check_and_mark_notify(
                agent_name="paper_trading_entry",
                scope=f"CN:{code}",
                ttl_minutes=int(CROSS_DEDUPE_WITH_PAPER_MINUTES),
                mark=False,
            ):
                logger.debug(
                    "强信号新闻未推送：同标的刚有建仓通知 id=%s code=%s",
                    news_id,
                    code,
                )
                return False

    claims = []
    if stock_codes:
        claimed_any = False
        for code in stock_codes:
            ok_slot, claim = claim_notify_slot(
                agent_name="news_signal",
                scope=f"CN:{code}",
                ttl_minutes=int(SYMBOL_DEDUPE_MINUTES),
            )
            if ok_slot:
                claimed_any = True
                if claim is not None:
                    claims.append(claim)
        if not claimed_any:
            logger.debug("强信号新闻未推送：同标的新闻去重命中 id=%s", news_id)
            return False

    try:
        # 事件驱动利多/利空高分推送不受静默时段限制。
        result = await notifier.notify_with_result(
            title, content, bypass_quiet_hours=True
        )
        if (result or {}).get("skipped"):
            for claim in claims:
                release_notify_slot(claim)
            logger.debug("强信号新闻未推送：skipped=%s id=%s", result.get("skipped"), news_id)
            return False
        ok = bool((result or {}).get("success"))
    except Exception as exc:
        for claim in claims:
            release_notify_slot(claim)
        logger.warning(
            "强信号新闻推送失败 id=%s: %s: %s", news_id, type(exc).__name__, str(exc)[:200]
        )
        return False
    if ok:
        _sent_at.append(now)
        _last_sent = now
        logger.info("强信号新闻已推送 id=%s bullish=%s", news_id, bullish)
        # 成功后若还有积压，按间隔继续补推
        if _pending_notify_ids:
            _schedule_notify_flush(float(MIN_INTERVAL_SEC))
    else:
        for claim in claims:
            release_notify_slot(claim)
    return ok
