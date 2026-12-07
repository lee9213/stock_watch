"""上下文维护调度器：后验评估 + 过期数据清理 + 机会自动刷新。"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from src.platform.marketdata.collectors.kline_collector import kline_source
from src.modules.automation.agent_runs import cleanup_agent_runs
from src.modules.automation.suggestion_pool import cleanup_expired_suggestions
from src.modules.research.context_store import cleanup_context_data
from src.modules.research.orchestration.repository import cleanup_research_audit_data
from src.modules.strategy.entry_candidates import evaluate_entry_candidate_outcomes
from src.modules.strategy import refresh_state
from src.modules.strategy.retention import cleanup_strategy_data
from src.modules.research.prediction_outcome import evaluate_pending_prediction_outcomes
from src.modules.strategy.strategy_engine import (
    evaluate_strategy_outcomes,
    rebalance_strategy_weights,
    refresh_strategy_signals,
)
from src.platform.ai.usage_recorder import cleanup_llm_token_usage
from src.platform.persistence.database import engine as db_engine
from src.platform.scheduling.job_runs import cleanup_job_runs, track_job_run

logger = logging.getLogger(__name__)


def _run_sqlite_maintenance() -> None:
    """每日清理末尾执行轻量 SQLite 维护：刷新统计信息并做非阻塞 WAL checkpoint。"""
    try:
        with db_engine.connect() as conn:
            conn.exec_driver_sql("PRAGMA optimize")
            conn.exec_driver_sql("PRAGMA wal_checkpoint(PASSIVE)")
    except Exception as exc:
        logger.debug("[上下文维护] SQLite 轻量维护跳过: %s", exc)

# 机会自动刷新：交易日盘中每 3 分钟 + 盘后 22:00 汇总
# APScheduler CronTrigger 直接接受 "mon-fri" 作为 day_of_week
REFRESH_JOB_ID_INTRADAY = "context_maintenance_refresh_opportunities_intraday"
REFRESH_JOB_ID_AFTER_HOURS = "context_maintenance_refresh_opportunities_after_hours"
REFRESH_LEGACY_SLOTS = ((9, 15), (10, 30), (13, 30), (14, 30), (22, 0))  # 旧时点,启动时清理
# 启动后延迟多久检查是否需要补跑，避开启动期的新闻采集写库
STARTUP_CATCHUP_DELAY_SECONDS = 90


def _latest_candidate_snapshot() -> str:
    from src.platform.persistence.database import SessionLocal
    from src.platform.persistence.models import EntryCandidate

    db = SessionLocal()
    try:
        row = db.query(EntryCandidate.snapshot_date).order_by(EntryCandidate.snapshot_date.desc()).first()
        return row[0] if row else ""
    finally:
        db.close()


def needs_startup_catchup(now: datetime, latest_snapshot: str) -> bool:
    """进入盘中刷新窗口后启动、且今天还没有快照时需要补跑。"""
    if now.hour < 9:
        return False
    return (latest_snapshot or "") < now.date().isoformat()


_active_context_scheduler: "ContextMaintenanceScheduler | None" = None


async def trigger_opportunity_refresh_soon(*, reason: str = "event") -> bool:
    """事件驱动等上游产出强信号时，安全请求一次机会刷新（受 refresh_state 互斥锁保护）。

    返回 True 表示本轮真正执行了机会刷新；返回 False 表示调度器未就绪、非交易日或已有刷新占锁。
    """
    sched = _active_context_scheduler
    if sched is None:
        return False
    logger.info("[上下文维护] 收到事件驱动刷新请求: reason=%s", reason)
    return bool(await sched._refresh_opportunities_job())


def _intraday_refresh_markets(markets: list[str]) -> list[str]:
    """筛选当前处于有效盘中或盘前预演窗口（如 09:15-09:29）的市场，跳过午休与收盘后空转。"""
    from src.platform.scheduling import trading_calendar

    active: list[str] = []
    for m in markets:
        status = trading_calendar.market_status(m)
        if status == "trading":
            active.append(m)
            continue
        if status == "pre_market":
            local_now = trading_calendar._now_in_market_tz(m)
            # 盘前仅在开盘前 15 分钟内做预演刷新（A 股 09:15-09:29），避免 09:00-09:14 反复空转
            if local_now.hour == 9 and local_now.minute >= 15:
                active.append(m)
    return active


class ContextMaintenanceScheduler:
    def __init__(
        self,
        timezone: str = "UTC",
        evaluation_hour: int = 4,
        evaluation_minute: int = 30,
        snapshot_retention_days: int = 180,
        outcome_retention_days: int = 365,
    ):
        self.scheduler = AsyncIOScheduler(
            timezone=timezone,
            job_defaults={
                "coalesce": True,
                "max_instances": 1,
                "misfire_grace_time": 120,
            },
        )
        self.evaluation_hour = max(0, min(23, int(evaluation_hour)))
        self.evaluation_minute = max(0, min(59, int(evaluation_minute)))
        self.snapshot_retention_days = max(30, int(snapshot_retention_days))
        self.outcome_retention_days = max(60, int(outcome_retention_days))
        self._evaluating = False
        self._cleaning = False
        self._refreshing = False
        self._last_opportunity_refresh_finished_at = 0.0

    async def _evaluate_job(self):
        if self._evaluating:
            logger.debug("[上下文维护] 上一轮后验评估仍在执行，跳过本轮")
            return
        # 与 API 手动触发的 /outcomes/evaluate 共用 evaluate 锁：两边同时跑会
        # 各自查"已评估"集合漏掉对方刚插入的行，撞唯一约束后整批 rollback。
        started, _state = refresh_state.try_begin(source="scheduler", name="evaluate")
        if not started:
            logger.debug("[上下文维护] 已有后验评估在执行，跳过本轮")
            return
        self._evaluating = True
        try:
            with track_job_run("context", "context_maintenance_evaluate") as job_summary:
                await self._run_evaluate_body(job_summary)
            evaluated = int(
                (job_summary.get("entry_candidates") or {}).get("evaluated", 0)
                or 0
            ) + int((job_summary.get("strategy_outcomes") or {}).get("evaluated", 0) or 0)
            refresh_state.finish(count=evaluated, name="evaluate")
        except Exception as e:
            refresh_state.finish(error=str(e), name="evaluate")
            logger.exception(f"[上下文维护] 后验评估异常: {e}")
        finally:
            self._evaluating = False

    async def _run_evaluate_body(self, job_summary: dict) -> None:
        stats = await asyncio.to_thread(evaluate_pending_prediction_outcomes)
        job_summary["agent_predictions"] = {
            "evaluated": stats.get("evaluated", 0),
            "eligible": stats.get("eligible", 0),
        }
        level = logging.INFO if stats.get("evaluated", 0) else logging.DEBUG
        logger.log(
            level,
            "[上下文维护] 后验评估完成: pending=%s eligible=%s evaluated=%s skipped_not_due=%s skipped_no_price=%s",
            stats.get("total_pending", 0),
            stats.get("eligible", 0),
            stats.get("evaluated", 0),
            stats.get("skipped_not_due", 0),
            stats.get("skipped_no_price", 0),
        )
        with kline_source("outcome_eval"):
            cand_stats = await asyncio.to_thread(
                evaluate_entry_candidate_outcomes,
                horizons=(1, 3, 5, 10),
                snapshot_days=45,
                limit=500,
            )
        job_summary["entry_candidates"] = {
            "evaluated": cand_stats.get("evaluated", 0),
            "eligible": cand_stats.get("eligible", 0),
        }
        level = logging.INFO if cand_stats.get("evaluated", 0) else logging.DEBUG
        logger.log(
            level,
            "[上下文维护] 候选后验评估完成: total=%s eligible=%s evaluated=%s skipped_not_due=%s skipped_no_price=%s",
            cand_stats.get("total_candidates", 0),
            cand_stats.get("eligible", 0),
            cand_stats.get("evaluated", 0),
            cand_stats.get("skipped_not_due", 0),
            cand_stats.get("skipped_no_price", 0),
        )
        with kline_source("outcome_eval"):
            strategy_stats = await asyncio.to_thread(
                evaluate_strategy_outcomes,
                horizons=(1, 3, 5, 10),
                snapshot_days=60,
                limit=1200,
            )
        job_summary["strategy_outcomes"] = {
            "evaluated": strategy_stats.get("evaluated", 0),
            "eligible": strategy_stats.get("eligible", 0),
        }
        level = logging.INFO if strategy_stats.get("evaluated", 0) else logging.DEBUG
        logger.log(
            level,
            "[上下文维护] 策略后验评估完成: total=%s eligible=%s evaluated=%s skipped_not_due=%s skipped_no_price=%s",
            strategy_stats.get("total_signals", 0),
            strategy_stats.get("eligible", 0),
            strategy_stats.get("evaluated", 0),
            strategy_stats.get("skipped_not_due", 0),
            strategy_stats.get("skipped_no_price", 0),
        )
        rebalance = await asyncio.to_thread(
            rebalance_strategy_weights,
            window_days=45,
            min_samples=8,
            alpha=0.35,
            regime="default",
        )
        job_summary["strategy_rebalance"] = {
            "changed": rebalance.get("changed", 0),
            "checked": rebalance.get("checked", 0),
        }
        level = logging.INFO if rebalance.get("changed", 0) else logging.DEBUG
        logger.log(
            level,
            "[上下文维护] 策略调权完成: changed=%s checked=%s skipped_low_sample=%s",
            rebalance.get("changed", 0),
            rebalance.get("checked", 0),
            rebalance.get("skipped_low_sample", 0),
        )

        # Phase 4 → 因子自校准闭环:把 IC/IR 接进每因子权重的轻量标定
        try:
            from src.modules.strategy.factor_calibration import calibrate_all_markets

            fcal = await asyncio.to_thread(calibrate_all_markets)
            changed = sum(r.get("changed", 0) for r in fcal.values())
            job_summary["factor_calibration_changed"] = changed
            logger.log(
                logging.INFO if changed else logging.DEBUG,
                "[上下文维护] 因子自校准完成: changed=%s detail=%s",
                changed,
                {m: r.get("changed", 0) for m, r in fcal.items()},
            )
        except Exception as fc_err:
            logger.debug("[上下文维护] 因子自校准跳过: %s", fc_err)

    async def _cleanup_job(self):
        if self._cleaning:
            logger.debug("[上下文维护] 上一轮清理仍在执行，跳过本轮")
            return
        self._cleaning = True
        try:
            with track_job_run("context", "context_maintenance_cleanup") as summary:
                deleted = await asyncio.to_thread(
                    cleanup_context_data,
                    snapshot_days=self.snapshot_retention_days,
                    topic_days=self.snapshot_retention_days,
                    context_run_days=self.snapshot_retention_days,
                    outcome_days=self.outcome_retention_days,
                )
                job_runs_deleted = await asyncio.to_thread(
                    cleanup_job_runs, retention_days=30
                )
                # 策略链路（候选/信号/评估/热榜快照）此前完全没清理，一年后是几十万行。
                strategy_deleted = await asyncio.to_thread(cleanup_strategy_data)
                token_usage_deleted = await asyncio.to_thread(
                    cleanup_llm_token_usage, retention_days=90
                )
                research_audit_deleted = await asyncio.to_thread(
                    cleanup_research_audit_data, retention_days=30
                )
                suggestions_deleted = await asyncio.to_thread(
                    cleanup_expired_suggestions, days=30
                )
                agent_runs_deleted = await asyncio.to_thread(
                    cleanup_agent_runs, retention_days=60
                )
                await asyncio.to_thread(_run_sqlite_maintenance)
                summary["context_deleted"] = deleted if isinstance(deleted, dict) else {"deleted": deleted}
                summary["strategy_deleted"] = strategy_deleted
                summary["scheduler_job_runs_deleted"] = int(job_runs_deleted or 0)
                summary["llm_token_usage_deleted"] = int(token_usage_deleted or 0)
                summary["research_audit_deleted"] = research_audit_deleted
                summary["expired_suggestions_deleted"] = int(suggestions_deleted or 0)
                summary["agent_runs_deleted"] = int(agent_runs_deleted or 0)
                has_work = (
                    bool(deleted and any(deleted.values()) if isinstance(deleted, dict) else deleted)
                    or bool(job_runs_deleted)
                    or bool(token_usage_deleted)
                    or bool(suggestions_deleted)
                    or bool(agent_runs_deleted)
                    or bool(strategy_deleted and any(strategy_deleted.values()))
                    or bool(research_audit_deleted and any(research_audit_deleted.values()))
                )
                if not has_work:
                    summary["_idle"] = True
                level = logging.INFO if has_work else logging.DEBUG
                logger.log(
                    level,
                    "[上下文维护] 清理完成: %s job_runs=%s agent_runs=%s llm_token_usage=%s research_audit=%s suggestions=%s",
                    deleted,
                    job_runs_deleted,
                    agent_runs_deleted,
                    token_usage_deleted,
                    research_audit_deleted,
                    suggestions_deleted,
                )
        except Exception as e:
            logger.exception(f"[上下文维护] 清理异常: {e}")
        finally:
            self._cleaning = False

    async def evaluate_once(self) -> dict:
        started, state = refresh_state.try_begin(source="manual", name="evaluate")
        if not started:
            return {
                "queued": False,
                "running": True,
                "skipped": True,
                "message": "后验评估正在执行中，本次跳过",
                "state": state,
            }
        try:
            result = await self._run_evaluate_once_body()
            refresh_state.finish(
                count=int((result.get("entry_candidates") or {}).get("evaluated", 0) or 0)
                + int((result.get("strategy_outcomes") or {}).get("evaluated", 0) or 0),
                name="evaluate",
            )
            return result
        except Exception as e:
            refresh_state.finish(error=str(e), name="evaluate")
            raise

    async def _run_evaluate_once_body(self) -> dict:
        # 顺序执行：1) rebalance 依赖刚落库的 strategy_outcomes 样本；
        # 2) 避免 4 个写事务并发抢占单写者 SQLite 触发 database is locked。
        agent_stats = await asyncio.to_thread(evaluate_pending_prediction_outcomes)
        with kline_source("outcome_eval"):
            candidate_stats = await asyncio.to_thread(
                evaluate_entry_candidate_outcomes,
                horizons=(1, 3, 5, 10),
                snapshot_days=45,
                limit=500,
            )
        with kline_source("outcome_eval"):
            strategy_eval_stats = await asyncio.to_thread(
                evaluate_strategy_outcomes,
                horizons=(1, 3, 5, 10),
                snapshot_days=60,
                limit=1200,
            )
        strategy_rebalance_stats = await asyncio.to_thread(
            rebalance_strategy_weights,
            window_days=45,
            min_samples=8,
            alpha=0.35,
            regime="default",
        )
        # 因子自校准:须在 outcome 评估之后(IC 才新鲜)。
        from src.modules.strategy.factor_calibration import calibrate_all_markets

        factor_calibration_stats = await asyncio.to_thread(calibrate_all_markets)
        return {
            "agent_predictions": agent_stats,
            "entry_candidates": candidate_stats,
            "strategy_outcomes": strategy_eval_stats,
            "strategy_rebalance": strategy_rebalance_stats,
            "factor_calibration": factor_calibration_stats,
        }

    async def _refresh_opportunities_intraday_job(self):
        """盘中每 3 分钟定时刷新：自动跳过午休（break）与收盘后（after_hours）空转。"""
        from src.platform.scheduling.trading_calendar import eligible_markets
        from src.modules.strategy.opportunity_markets import resolve_opportunity_markets

        # 若刚通过事件驱动/手动完成全量刷新（<60s），跳过本次定时轮询，避免背靠背重复扫盘
        if (
            self._last_opportunity_refresh_finished_at > 0
            and (time.monotonic() - self._last_opportunity_refresh_finished_at) < 60.0
        ):
            logger.debug("[上下文维护] 距上次机会全量刷新不足 60s，跳过本轮定时刷新")
            return

        markets = resolve_opportunity_markets(eligible_markets())
        active_markets = _intraday_refresh_markets(markets)
        if not active_markets:
            logger.debug("[上下文维护] 当前非盘中/盘前预演窗口，跳过机会刷新")
            return
        await self._refresh_opportunities_job(markets_override=active_markets)

    async def _refresh_opportunities_job(
        self, *, markets_override: list[str] | None = None
    ) -> bool:
        """定时刷新机会池（候选 + 策略信号）。全市场休市日跳过；返回是否真正启动执行。"""
        from src.platform.scheduling.trading_calendar import eligible_markets
        from src.modules.strategy.opportunity_markets import resolve_opportunity_markets

        markets = (
            list(markets_override)
            if markets_override is not None
            else resolve_opportunity_markets(eligible_markets())
        )
        if not markets:
            logger.debug("[上下文维护] 非交易日，跳过机会刷新")
            return False
        # 与手动刷新、启动补跑共用同一把锁：此前 API 用模块级状态、调度器用
        # self._refreshing，两处互不知情，撞在同一分钟会重复拉行情并争抢写锁。
        started, _state = refresh_state.try_begin(source="scheduler")
        if not started:
            logger.debug("[上下文维护] 已有机会刷新在执行，跳过本轮")
            return False
        self._refreshing = True
        try:
            with track_job_run("context", "context_maintenance_refresh_opportunities") as summary:
                with kline_source("refresh_opportunities"):
                    result = await asyncio.to_thread(
                        refresh_strategy_signals,
                        rebuild_candidates=True,
                        markets=markets,
                        max_inputs=500,
                        market_scan_limit=80,
                        max_kline_symbols=100,
                        limit_candidates=2000,
                    )
                summary["snapshot_date"] = result.get("snapshot_date", "")
                summary["count"] = int(result.get("count", 0) or 0)
                summary["markets"] = list(markets)
                if not summary["count"]:
                    summary["_idle"] = True
                level = logging.INFO if result.get("count", 0) else logging.DEBUG
                logger.log(
                    level,
                    "[上下文维护] 机会自动刷新完成: snapshot_date=%s count=%s",
                    result.get("snapshot_date", ""),
                    result.get("count", 0),
                )
                refresh_state.finish(
                    snapshot_date=result.get("snapshot_date", "") or "",
                    count=int(result.get("count", 0) or 0),
                )
                self._last_opportunity_refresh_finished_at = time.monotonic()
            return True
        except Exception as e:
            logger.exception(f"[上下文维护] 机会自动刷新异常: {e}")
            refresh_state.finish(error=str(e))
            return True
        finally:
            self._refreshing = False

    async def _startup_catchup_refresh_job(self):
        """服务停机错过定时刷新时，启动后补跑一次（休市日由刷新任务自身跳过）。"""
        slot_jobs = [
            self.scheduler.get_job(REFRESH_JOB_ID_INTRADAY),
            self.scheduler.get_job(REFRESH_JOB_ID_AFTER_HOURS),
        ]
        if not any(job is not None and job.next_run_time is not None for job in slot_jobs):
            return  # 定时刷新已全部暂停，尊重配置不补跑
        now = datetime.now(self.scheduler.timezone)
        latest = await asyncio.to_thread(_latest_candidate_snapshot)
        if not needs_startup_catchup(now, latest):
            return
        logger.info("[上下文维护] 启动补跑机会刷新：最新快照=%s，今天=%s", latest or "-", now.date())
        await self._refresh_opportunities_job()

    async def refresh_opportunities_once(self) -> dict:
        """手动触发一次机会刷新（遵守全局刷新锁）。"""
        started, state = refresh_state.try_begin(source="manual")
        if not started:
            return {"queued": False, "running": True, "snapshot_date": "", "count": 0, "items": []}
        try:
            with kline_source("refresh_opportunities"):
                result = await asyncio.to_thread(
                    refresh_strategy_signals,
                    rebuild_candidates=True,
                    max_inputs=500,
                    market_scan_limit=80,
                    max_kline_symbols=60,
                    limit_candidates=2000,
                )
            refresh_state.finish(
                snapshot_date=(result or {}).get("snapshot_date", "") or "",
                count=int((result or {}).get("count", 0) or 0),
            )
            self._last_opportunity_refresh_finished_at = time.monotonic()
            return result
        except Exception as e:
            refresh_state.finish(error=str(e))
            raise

    async def cleanup_once(self) -> dict:
        deleted = await asyncio.to_thread(
            cleanup_context_data,
            snapshot_days=self.snapshot_retention_days,
            topic_days=self.snapshot_retention_days,
            context_run_days=self.snapshot_retention_days,
            outcome_days=self.outcome_retention_days,
        )
        deleted["strategy"] = await asyncio.to_thread(cleanup_strategy_data)
        deleted["llm_token_usage"] = await asyncio.to_thread(
            cleanup_llm_token_usage, retention_days=90
        )
        deleted["research_audit"] = await asyncio.to_thread(
            cleanup_research_audit_data, retention_days=30
        )
        deleted["expired_suggestions"] = await asyncio.to_thread(
            cleanup_expired_suggestions, days=30
        )
        deleted["agent_runs"] = await asyncio.to_thread(
            cleanup_agent_runs, retention_days=60
        )
        await asyncio.to_thread(_run_sqlite_maintenance)
        return deleted

    async def _refresh_trading_calendar_job(self):
        """刷新本地近期窗口,不联网拉取历史日历。"""
        from src.platform.scheduling.trading_calendar import refresh

        try:
            await refresh()
        except Exception as e:  # refresh 内部已兜异常,这里只防意外
            logger.exception(f"[上下文维护] 交易日历刷新异常: {e}")

    async def _refresh_stock_list_job(self):
        """交易日盘前刷新证券清单：新股/新 ETF/北交所改号都要当天进表。

        清单是「代码是否可交易」与「名称↔代码对齐」的唯一事实来源，
        长时间不刷新会让新标的因「不在清单」被关联层剔除。
        """
        from src.platform.marketdata.stock_list import refresh_stock_list

        try:
            stocks = await asyncio.to_thread(refresh_stock_list)
            logger.info("[上下文维护] 证券清单刷新完成：%d 条", len(stocks))
        except Exception as e:
            logger.warning(f"[上下文维护] 证券清单刷新失败,沿用现有缓存: {e}")

    def start(self):
        # 夜间全量后验（含多日到期样本）
        self.scheduler.add_job(
            self._evaluate_job,
            "cron",
            hour=self.evaluation_hour,
            minute=self.evaluation_minute,
            jitter=120,  # 错峰,避免与 price_alert/paper_trading(60s)同刻写 SQLite
            id="context_maintenance_evaluate",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        # A 股收盘后快速复盘（未到期样本会 skip，不抢夜间全量）
        self.scheduler.add_job(
            self._evaluate_job,
            "cron",
            hour=15,
            minute=45,
            jitter=90,
            id="context_maintenance_evaluate_cn_close",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self.scheduler.add_job(
            self._cleanup_job,
            "cron",
            hour=4,
            minute=15,
            jitter=120,
            id="context_maintenance_cleanup",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        # 交易日历每日刷新 —— 03:00,早于所有盘前通知
        self.scheduler.add_job(
            self._refresh_trading_calendar_job,
            "cron",
            hour=3,
            minute=0,
            jitter=120,
            id="context_maintenance_trading_calendar",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        # 证券清单交易日盘前刷新 —— 08:30,早于 09:00 盘前分析与当日采集
        self.scheduler.add_job(
            self._refresh_stock_list_job,
            "cron",
            day_of_week="mon-fri",
            hour=8,
            minute=30,
            jitter=120,
            id="context_maintenance_stock_list",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        # 清理旧时点 job（升级兼容：旧版本用固定 5 时点，新版本合并为 2 个）
        for h, m in REFRESH_LEGACY_SLOTS:
            try:
                self.scheduler.remove_job(f"context_maintenance_refresh_opportunities_{h:02d}{m:02d}")
            except Exception:
                pass
        # 交易日盘中每 3 分钟刷新（minute="1-59/3" 与新闻全量采集 */3 错峰 1 分钟，
        # 避免新闻快车道在 :00~:06 秒频繁撞上全量机会刷新；由 _refresh_opportunities_intraday_job 跳过午休与收盘后空转）
        self.scheduler.add_job(
            self._refresh_opportunities_intraday_job,
            "cron",
            minute="1-59/3",
            hour="9-11,13-15",
            day_of_week="mon-fri",
            jitter=25,  # 适配 3 分钟周期：小幅错峰避免与其它调度同刻写 SQLite，且不打乱刷新间隔
            id=REFRESH_JOB_ID_INTRADAY,
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        # 盘后汇总 22:00
        self.scheduler.add_job(
            self._refresh_opportunities_job,
            "cron",
            hour=22,
            minute=0,
            day_of_week="mon-fri",
            jitter=120,
            id=REFRESH_JOB_ID_AFTER_HOURS,
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self.scheduler.add_job(
            self._startup_catchup_refresh_job,
            "date",
            run_date=datetime.now(self.scheduler.timezone) + timedelta(seconds=STARTUP_CATCHUP_DELAY_SECONDS),
            id="context_maintenance_refresh_opportunities_catchup",
            replace_existing=True,
        )
        self.scheduler.start()
        global _active_context_scheduler
        _active_context_scheduler = self
        from src.platform.scheduling.scheduler_registry import register
        from src.platform.scheduling.job_manager import apply_configs_to_scheduler
        register("context", self.scheduler)
        apply_configs_to_scheduler("context", self.scheduler, timezone=str(self.scheduler.timezone))
        logger.info(
            "上下文维护调度器已启动（后验评估 %02d:%02d + 15:45，快照保留 %s 天，后验保留 %s 天，机会自动刷新 交易日盘中每3分钟 + 盘后22:00，交易日历刷新 03:00，证券清单刷新交易日 08:30）",
            self.evaluation_hour,
            self.evaluation_minute,
            self.snapshot_retention_days,
            self.outcome_retention_days,
        )

    def shutdown(self):
        global _active_context_scheduler
        if _active_context_scheduler is self:
            _active_context_scheduler = None
        try:
            self.scheduler.shutdown(wait=False)
        except Exception:
            pass
        logger.info("上下文维护调度器已关闭")
