"""Worker-owned transactions for research audit, business output and notification claims."""
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import uuid
from copy import deepcopy

from sqlalchemy import update
from sqlalchemy.dialects.sqlite import insert

from src.modules.automation.suggestion_pool import save_suggestion, AGENT_EXPIRY_HOURS
from src.modules.research.analysis_history import save_analysis
from src.modules.research.context_store import save_agent_context_run, save_agent_prediction_outcome
from src.modules.research.signals.actions import normalize_suggestion
from src.platform.notifications.notify_dedupe import build_notify_dedupe_key
from src.platform.persistence.database import SessionLocal, engine
from src.platform.persistence.worker import run_db_operation
from .models import ResearchRun, ResearchArtifact, ResearchDelivery, ResearchOutbox


async def transaction(operation):
    def apply(db):
        with db.begin():
            return operation(db)
    return await run_db_operation(engine, apply)


async def start(run_id, trace, agent, scope, mode):
    def apply(db):
        inserted = db.execute(insert(ResearchRun).values(id=run_id, trace_id=trace, agent_name=agent,
            scope_hash=scope, engine=mode, as_of=datetime.now(timezone.utc).isoformat(), status="running")
            .on_conflict_do_nothing(index_elements=["id"])).rowcount
        if not inserted:
            delivery = db.get(ResearchDelivery, run_id)
            if not delivery:
                return {"busy": True}
            payload = deepcopy(delivery.payload)
            rows = db.query(ResearchOutbox).filter(ResearchOutbox.run_id == run_id).all()
            payload["raw_data"]["notified"] = any(row.status == "sent" for row in rows)
            return payload
        return None
    return await transaction(apply)


async def progress(run_id, event):
    def apply(db):
        row = db.get(ResearchRun, run_id)
        stages = dict(row.progress or {})
        stages[event["role"]] = event
        row.progress = stages
    await transaction(apply)


async def fail(run_id, reason):
    def apply(db):
        row = db.get(ResearchRun, run_id)
        row.status, row.payload = "failed", {"error": reason[:1000]}
        row.finished_at = datetime.now(timezone.utc)
    await transaction(apply)


async def commit(run_id, agent, prepared, research, result, snapshots, targets, notify, ttl_minutes):
    def apply(db):
        existing = db.get(ResearchDelivery, run_id)
        if existing:
            return existing.status
        run = db.get(ResearchRun, run_id)
        run.status, run.payload = "completed", research.model_dump(mode="json")
        run.finished_at = datetime.now(timezone.utc)
        run.as_of = prepared.as_of.isoformat()
        for artifact in research.artifacts:
            db.add(ResearchArtifact(run_id=run_id, artifact_id=artifact.id, payload=artifact.model_dump(mode="json")))
        newer = db.query(ResearchRun).filter(ResearchRun.agent_name == agent.name,
            ResearchRun.scope_hash == run.scope_hash, ResearchRun.as_of > run.as_of,
            ResearchRun.status == "completed", ResearchRun.engine == "langgraph").first()
        delivery_status = (
            "stale"
            if newer
            else "skipped"
            if research.completion == "skipped"
            else "committed"
        )
        if delivery_status == "skipped":
            # 盘中定时轮询的无变化空跑不会被重入、不推送也不写分析历史，
            # 直接清理临时 ResearchRun，避免每 5 分钟产生大量 skipped 垃圾写放大。
            if agent.name == "intraday_monitor" and str(run.trace_id or "").startswith("sch-"):
                db.query(ResearchArtifact).filter(ResearchArtifact.run_id == run_id).delete(
                    synchronize_session=False
                )
                db.delete(run)
                return "skipped"
            # 手动触发或非盘中定时跳过仍保留精简审计记录，裁剪庞大的 research_report 渲染树。
            compact_raw = {
                k: v for k, v in (result.raw_data or {}).items() if k != "research_report"
            }
            first_line = next(
                (ln.strip() for ln in (result.content or "").splitlines() if ln.strip()),
                "",
            )[:200]
            payload = {"title": result.title, "content": first_line, "raw_data": compact_raw}
        else:
            payload = {"title": result.title, "content": result.content, "raw_data": result.raw_data}
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        db.add(ResearchDelivery(run_id=run_id, payload_hash=digest, payload=payload, status=delivery_status))
        db.flush()  # Unique run_id claims ALL business writes in the same transaction.
        if newer:
            return "stale"
        if research.completion == "skipped":
            return "skipped"
        day = result.raw_data["analysis_date"]
        names = {s.key: s.name for s in prepared.securities}
        for rec in research.recommendations if research.completion == "complete" else []:
            market, symbol = rec.stock_key.split(":", 1)
            suggestion = normalize_suggestion(rec.model_dump(), agent_name=agent.name)
            save_suggestion(symbol, names[rec.stock_key], rec.action, suggestion["action_label"], agent.name,
                reason=rec.reason, agent_label=agent.display_name, stock_market=market,
                ai_response=result.content, suggestion_state=suggestion, db_session=db,
                meta={"run_id": run_id, "engine": "langgraph", "plan": rec.model_dump(), "analysis_date": day})
            prediction_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}/{rec.stock_key}"))
            for horizon in (1, 5):
                save_agent_prediction_outcome(agent_name=agent.name, stock_symbol=symbol, stock_market=market,
                    prediction_date=day, horizon_days=horizon, action=rec.action, action_label=suggestion["action_label"],
                    prediction_group_id=prediction_id, confidence=rec.confidence,
                    meta={"run_id": run_id, "suggestion_state": suggestion}, db_session=db,
                    dedupe_pending=agent.name == "intraday_monitor")
        # 单只标的研究（如 intraday_monitor 逐只模式）按具体股票代码独立落库，
        # 避免同一天多只自选股的分析历史互相覆盖在 stock_symbol="*" 上。
        history_symbol = (
            prepared.securities[0].key.split(":", 1)[1]
            if len(prepared.securities) == 1
            else "*"
        )
        save_agent_context_run(agent_name=agent.name, stock_symbol=history_symbol, analysis_date=day,
            context_payload={"run_id": run_id, "symbols": snapshots}, db_session=db)
        save_analysis(agent.name, history_symbol, result.content, result.title, raw_data=result.raw_data,
                      analysis_date=date.fromisoformat(day), db_session=db)
        for channel_key in targets:
            # Intraday throttles are scope-based; other reports also dedupe content.
            discriminator = "" if agent.name == "intraday_monitor" else build_notify_dedupe_key(agent.name, result.title, result.content)
            scope = f"{agent.name}/{run.scope_hash}/{channel_key}/{discriminator}"
            cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=ttl_minutes)
            recent = db.query(ResearchOutbox).filter(ResearchOutbox.policy_scope == scope,
                ResearchOutbox.status.in_(["sent", "sending", "unknown"]), ResearchOutbox.updated_at >= cutoff).first()
            db.add(ResearchOutbox(run_id=run_id, channel_key=channel_key, policy_scope=scope,
                ttl_minutes=ttl_minutes, status="pending" if notify and not recent else "suppressed"))
        return "committed"
    return await transaction(apply)


async def claim(run_id, channel):
    def apply(db):
        changed = db.execute(update(ResearchOutbox).where(ResearchOutbox.run_id == run_id,
            ResearchOutbox.channel_key == channel, ResearchOutbox.status == "pending").values(status="sending")).rowcount
        if not changed:
            return False
        row = db.get(ResearchOutbox, (run_id, channel))
        # Claim content/scope atomically against other committed delivery attempts.
        prior = db.query(ResearchOutbox).filter(ResearchOutbox.policy_scope == row.policy_scope,
            ResearchOutbox.run_id != run_id, ResearchOutbox.status.in_(["sent", "sending", "unknown"]),
            ResearchOutbox.updated_at >= datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=row.ttl_minutes)).first()
        if prior:
            row.status = "suppressed"
            return False
        return True
    return await transaction(apply)


async def sent(run_id, channel, outcome):
    def apply(db):
        row = db.get(ResearchOutbox, (run_id, channel))
        row.status = "sent" if outcome.get("success") else "suppressed" if outcome.get("skipped") else "unknown"
        row.error = str(outcome.get("error") or outcome.get("skipped") or "")[:500]
    await transaction(apply)


def cleanup_research_audit_data(
    retention_days: int = 30,
    skipped_retention_days: int = 3,
) -> dict[str, int]:
    """按保留天数级联清理过期的投研编排审计表（runs / artifacts / deliveries / outbox）。

    - 常规审计记录保留 ``retention_days`` 天（默认 30 天）；
    - 盘中门禁跳过的空转记录（``ResearchDelivery.status == 'skipped'``）保留
      ``skipped_retention_days`` 天（默认 3 天），防止每 5 分钟空跑迅速撑大 SQLite。
    仅清理编排过程审计记录，不影响业务层 AnalysisHistory、StockSuggestion 及预测后验表。
    """
    days = max(7, int(retention_days or 30))
    skipped_days = max(1, min(days, int(skipped_retention_days or 3)))
    now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff = now_naive - timedelta(days=days)
    skipped_cutoff = now_naive - timedelta(days=skipped_days)
    counts = {
        "research_runs": 0,
        "research_artifacts": 0,
        "research_deliveries": 0,
        "research_outbox": 0,
    }
    db = SessionLocal()
    try:
        expired_ids = {
            row[0]
            for row in db.query(ResearchRun.id)
            .filter(ResearchRun.created_at < cutoff)
            .all()
        }
        skipped_ids = {
            row[0]
            for row in db.query(ResearchRun.id)
            .join(ResearchDelivery, ResearchDelivery.run_id == ResearchRun.id)
            .filter(
                ResearchDelivery.status == "skipped",
                ResearchRun.created_at < skipped_cutoff,
            )
            .all()
        }
        stale_ids = sorted(expired_ids | skipped_ids)
        batch_size = 500
        for idx in range(0, len(stale_ids), batch_size):
            chunk = stale_ids[idx : idx + batch_size]
            counts["research_artifacts"] += (
                db.query(ResearchArtifact)
                .filter(ResearchArtifact.run_id.in_(chunk))
                .delete(synchronize_session=False)
            )
            counts["research_deliveries"] += (
                db.query(ResearchDelivery)
                .filter(ResearchDelivery.run_id.in_(chunk))
                .delete(synchronize_session=False)
            )
            counts["research_outbox"] += (
                db.query(ResearchOutbox)
                .filter(ResearchOutbox.run_id.in_(chunk))
                .delete(synchronize_session=False)
            )
            counts["research_runs"] += (
                db.query(ResearchRun)
                .filter(ResearchRun.id.in_(chunk))
                .delete(synchronize_session=False)
            )
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    return counts
