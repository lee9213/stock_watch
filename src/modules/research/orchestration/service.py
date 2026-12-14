"""Scope-isolated graph execution and single-owner result delivery for all three sessions."""
from datetime import datetime, timezone
from copy import copy, deepcopy
from zoneinfo import ZoneInfo
import asyncio
import hashlib
import json
import os
import uuid
import time
import logging

from pan_investment_research import InvestmentResearch, ResearchPolicy

from src.modules.automation.base import AnalysisResult
from src.modules.research.signals.actions import normalize_suggestion
from src.platform.observability.log_context import get_log_context
from src.platform.persistence.json_store import read_json, write_json_atomic
from . import repository
from .evidence import prepare
from .reporting import build_report
from .gateway import EvidenceTools, ResearchModelGateway

from .policies import PROFILES, validate_config

logger = logging.getLogger(__name__)

# Output-quality failures (unusable JSON / schema violations / length) cool the
# offending candidate so the next attempt can fail over within the same pool.
RESEARCH_QUALITY_COOLDOWN_SEC = max(
    0.0, float(os.getenv("RESEARCH_QUALITY_COOLDOWN_SEC", "300") or 300)
)
# 盘中连续失败静默：达到阈值的那一轮才推送告警，成功一轮即清零。
INTRADAY_FAILURE_ALERT_THRESHOLD = max(
    1, int(os.getenv("INTRADAY_FAILURE_ALERT_THRESHOLD", "3") or 3)
)


def _intraday_streak_path() -> str:
    from src.platform.runtime.paths import get_data_dir
    return str(get_data_dir() / "state/intraday_failure_streak.json")


def _bump_intraday_failure_streak() -> int:
    path = _intraday_streak_path()
    state = read_json(path, default={})
    streak = int(state.get("count") or 0) + 1 if isinstance(state, dict) else 1
    write_json_atomic(path, {"count": streak, "updated_at": datetime.now(timezone.utc).isoformat()})
    return streak


def _reset_intraday_failure_streak() -> None:
    path = _intraday_streak_path()
    state = read_json(path, default={})
    if isinstance(state, dict) and state.get("count"):
        write_json_atomic(path, {"count": 0, "updated_at": datetime.now(timezone.utc).isoformat()})


def _should_alert_failure_streak(streak: int) -> bool:
    """仅当连续失败刚跨过阈值的那一轮告警；持续故障不再每轮重复推送。"""
    return int(streak or 0) == INTRADAY_FAILURE_ALERT_THRESHOLD


def _intraday_failure_brief(agent, research, prepared, language) -> str:
    """失败告警用简短摘要，替代整份草案报告，避免盘中通知冗长。"""
    reason = str(research.reason or "").strip()
    count = len(prepared.securities)
    if language == "en-US":
        detail = f" Reason: {reason}." if reason else ""
        return (f"[{agent.display_name}] Intraday research did not complete "
                f"({research.completion}).{detail} No formal recommendation this round; "
                f"{count} target(s) remain under monitoring.")
    detail = f"原因：{reason}。" if reason else ""
    return (f"【{agent.display_name}】本轮研究未完成（{research.completion}）。{detail}"
            f"未生成正式建议，{count} 只标的继续监测中。")


# InvestmentResearch holds reusable compiled LangGraph graphs with all per-run
# mutable state isolated in Runtime.context; instantiate once per process.
_RESEARCH_ENGINE: InvestmentResearch | None = None


def _quality_failure_cooldown(label: str) -> None:
    if RESEARCH_QUALITY_COOLDOWN_SEC <= 0:
        return
    from src.platform.ai.ai_failover import cooldown_model_label
    cooldown_model_label(label, RESEARCH_QUALITY_COOLDOWN_SEC)


def _get_research_engine() -> InvestmentResearch:
    global _RESEARCH_ENGINE
    if _RESEARCH_ENGINE is None:
        _RESEARCH_ENGINE = InvestmentResearch(on_quality_failure=_quality_failure_cooldown)
    return _RESEARCH_ENGINE


def scope_policy(policy, config, targets):
    """Size default capacities for target coverage, retaining explicit global caps."""
    groups = (targets + policy.max_group_size - 1) // policy.max_group_size
    updates = {}
    if "max_attempts" not in config:
        updates["max_attempts"] = min(100, policy.max_attempts + 6 * (groups - 1))
    defaults = {
        "max_tools": min(30, policy.max_tools * groups),
        "max_total_tokens": min(1000000, policy.max_total_tokens * targets),
        "max_input_chars": min(250000, policy.max_input_chars + 12000 * (targets - 1)),
        "max_output_tokens": min(16000, policy.max_output_tokens + 1024 * (targets - 1)),
    }
    updates.update({key: value for key, value in defaults.items() if key not in config})
    return ResearchPolicy.model_validate({**policy.model_dump(), **updates})


class Events:
    def __init__(self, run_id, *, drop_skipped_gate: bool = False):
        self.run_id = run_id
        self.drop_skipped_gate = drop_skipped_gate

    async def publish(self, event):
        if (
            self.drop_skipped_gate
            and isinstance(event, dict)
            and event.get("role") == "gate"
            and event.get("status") == "skipped"
        ):
            return
        await repository.progress(self.run_id, event)


async def execute(agent, context, config):
    mode, policy = validate_config(config, agent.name)
    keys = sorted(f"{s.market.value}:{s.symbol}" for s in context.watchlist)
    scope = hashlib.sha256(json.dumps(keys).encode()).hexdigest()
    trace = getattr(context, "_trace_id", None) or get_log_context().get("trace_id") or str(uuid.uuid4())
    run_id = hashlib.sha256(f"{trace}/{agent.name}/{scope}/{mode}".encode()).hexdigest()
    prior = await repository.start(run_id, trace, agent.name, scope, mode)
    if prior is not None:
        if prior.get("busy"):
            return AnalysisResult(agent.name, agent.display_name, "Research already running", raw_data={"skipped": True})
        return AnalysisResult(agent.name, **prior)
    try:
        started = time.monotonic()
        context = copy(context)
        context.config, context.portfolio = deepcopy(context.config), deepcopy(context.portfolio)
        context._research_shadow = False
        context._research_fast = policy.graph == "intraday_fast"
        context._research_specialists = policy.specialists
        context._research_force = policy.trigger_mode == "always"
        prepared, details, snapshots, meta = await asyncio.wait_for(prepare(agent, context, run_id), policy.deadline_seconds)
        if prepared is None:
            await repository.fail(run_id, "No eligible targets")
            return AnalysisResult(agent.name, agent.display_name, "No eligible targets", raw_data={"skipped": True})
        # Input groups get an explicit run budget, preserving every target.
        policy = scope_policy(policy, config, len(prepared.securities))
        remaining = policy.deadline_seconds - (time.monotonic() - started)
        if remaining <= 0:
            raise TimeoutError("Research preparation exhausted the deadline")
        policy = policy.model_copy(update={"deadline_seconds": remaining})
        drop_skipped_gate = agent.name == "intraday_monitor" and str(trace).startswith("sch-")
        research = await _get_research_engine().run(prepared, model=ResearchModelGateway(context.ai_client),
            tools=EvidenceTools(details), events=Events(run_id, drop_skipped_gate=drop_skipped_gate), policy=policy)
        result = present(agent, context, prepared, research, elapsed_seconds=time.monotonic() - started, context_meta=meta)
        agent.localize_result_title(result, context)
        if agent.name == "intraday_monitor" and research.completion not in {"complete", "skipped"}:
            # 失败通知用简短摘要；完整草案仍保留在 raw_data.research_report 供历史详情投影。
            result.content = _intraday_failure_brief(agent, research, prepared, context.report_language)
        targets = context.notifier.delivery_targets() if hasattr(context.notifier, "delivery_targets") else [("configured", context.notifier)]
        notify = research.completion != "skipped" and not getattr(context, "suppress_notify", False)
        if context.notify_policy and context.notify_policy.is_quiet_now():
            notify = False
        streak_gated = False
        if agent.name == "intraday_monitor":
            if research.completion in {"complete", "skipped"}:
                _reset_intraday_failure_streak()
            else:
                streak = _bump_intraday_failure_streak()
                if not _should_alert_failure_streak(streak):
                    notify, streak_gated = False, True
            notify = notify and result.raw_data["should_alert"]
        ttl = (0 if getattr(agent, "bypass_throttle", False) else agent.throttle_minutes) if agent.name == "intraday_monitor" else agent._notify_dedupe_ttl_minutes(context)
        status = await repository.commit(run_id, agent, prepared, research, result, snapshots,
                                        [key for key, _ in targets], notify, ttl)
        if status != "stale" and research.completion in {"complete", "skipped"}:
            from .signals import acknowledge
            try:
                await asyncio.to_thread(acknowledge, getattr(context, "_research_gate_observations", {}))
            except OSError:
                # Delivery is already committed; a cache failure must not erase its audit result.
                logger.warning("Intraday change baseline could not be saved; next run may reanalyse")
                await repository.progress(run_id, {"role": "gate", "status": "warning", "baseline_saved": False})
        result.raw_data["notified"] = False
        if status == "stale":
            result.raw_data["notify_skipped"] = "stale_input"
            return result
        for key, notifier in targets:
            if await repository.claim(run_id, key):
                try:
                    outcome = await notifier.notify_with_result(result.title, result.content)
                except Exception:
                    outcome = {"success": False, "error": "Notification acknowledgement unknown"}
                await repository.sent(run_id, key, outcome)
                result.raw_data["notified"] |= bool(outcome.get("success"))
        if not notify or not targets:
            result.raw_data["notify_skipped"] = "failure_streak" if streak_gated else ("policy" if not notify else "no_channels")
        return result
    except asyncio.CancelledError:
        await asyncio.shield(repository.fail(run_id, "cancelled"))
        raise
    except Exception as exc:
        await repository.fail(run_id, type(exc).__name__)
        raise


def _app_today(context) -> str:
    """Business day must follow the app timezone, not the server-local clock."""
    try:
        tz = context.config.settings.app_timezone or "Asia/Shanghai"
    except AttributeError:
        tz = "Asia/Shanghai"
    return datetime.now(ZoneInfo(tz)).date().isoformat()


def present(agent, context, prepared, research, *, elapsed_seconds=None, context_meta=None):
    meta = context_meta or {}
    title = f"【{agent.display_name}】" + ", ".join(s.name or s.key for s in prepared.securities)
    report = build_report(agent.name, research.model_dump(mode="json"),
        securities=[s.model_dump(mode="json") for s in prepared.securities],
        evidence=[e.model_dump(mode="json") for e in prepared.evidence], as_of=prepared.as_of.isoformat(),
        language=context.report_language, timezone=context.config.settings.app_timezone, elapsed_seconds=elapsed_seconds,
        quality_overview=meta.get("quality_overview"))
    suggestions = {rec.stock_key: normalize_suggestion(rec.model_dump(), agent_name=agent.name)
                   for rec in research.recommendations} if research.completion == "complete" else {}
    raw = {"engine": "langgraph", "research_run_id": prepared.run_id, "result_status": research.status,
        "completion": research.completion, "graph": research.graph, "skipped": research.completion == "skipped", "research_reason": research.reason, "research_report": report,
        "drafts": [r.model_dump() for r in research.recommendations] if research.completion != "complete" else [],
        "suggestions": suggestions, "symbols": [s.key.split(":", 1)[1] for s in prepared.securities],
        "scope": [s.key for s in prepared.securities], "analysis_date": _app_today(context),
        "usage": research.usage, "should_alert": research.completion not in {"complete", "skipped"} or any(s["should_alert"] for s in suggestions.values())}
    if meta.get("news"):
        raw["news"] = meta["news"]
    if meta.get("quality_overview"):
        raw["quality_overview"] = meta["quality_overview"]
    return AnalysisResult(agent_name=agent.name, title=title, content=report["content"], raw_data=raw)
