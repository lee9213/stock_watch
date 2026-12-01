"""Notification dedupe helpers.

We reuse the existing notify_throttle table to implement idempotency for
batch agents (avoid duplicate notifications on restarts/manual triggers).
"""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import text

from src.platform.scheduling.timezone import utc_now
from src.platform.persistence.database import SessionLocal
from src.platform.persistence.models import NotifyThrottle

_CLAIM_LOCK = threading.Lock()


@dataclass(frozen=True)
class NotifyClaim:
    """单次原子去重占位凭证，用于发送失败/被静默跳过时精确回滚。"""

    agent_name: str
    scope: str
    claimed_at: datetime
    previous_at: datetime | None


def build_notify_dedupe_key(agent_name: str, title: str, content: str) -> str:
    base = "|".join(
        [
            (agent_name or "").strip(),
            (title or "").strip(),
            " ".join((content or "").strip().split())[:1200],
        ]
    )
    return hashlib.sha1(base.encode("utf-8")).hexdigest()


def _now_utc_naive() -> datetime:
    return utc_now().replace(tzinfo=None)


def claim_notify_slot(
    *,
    agent_name: str,
    scope: str,
    ttl_minutes: int,
) -> tuple[bool, NotifyClaim | None]:
    """原子抢占通知去重槽位，避免并发触发同时通过检查后重复推送。

    Returns:
        ``(True, claim)`` 表示允许发送（``claim`` 为 ``None`` 表示未启用去重或 DB 降级）；
        ``(False, None)`` 表示 TTL 窗口内已占位，应跳过发送。
    """
    if ttl_minutes <= 0:
        return True, None

    with _CLAIM_LOCK:
        db = SessionLocal()
        try:
            now = _now_utc_naive()
            threshold = now - timedelta(minutes=ttl_minutes)
            prev_row = (
                db.query(NotifyThrottle.last_notify_at)
                .filter(
                    NotifyThrottle.agent_name == agent_name,
                    NotifyThrottle.stock_symbol == scope,
                )
                .first()
            )
            previous_at = prev_row[0] if prev_row else None

            res = db.execute(
                text(
                    """
                    INSERT INTO notify_throttle (agent_name, stock_symbol, last_notify_at, notify_count)
                    VALUES (:agent_name, :scope, :now, 1)
                    ON CONFLICT(agent_name, stock_symbol) DO UPDATE SET
                        last_notify_at = :now,
                        notify_count = COALESCE(notify_throttle.notify_count, 0) + 1
                    WHERE notify_throttle.last_notify_at IS NULL
                       OR notify_throttle.last_notify_at < :threshold
                    """
                ),
                {
                    "agent_name": agent_name,
                    "scope": scope,
                    "now": now,
                    "threshold": threshold,
                },
            )
            db.commit()
            if (res.rowcount or 0) <= 0:
                return False, None
            return True, NotifyClaim(
                agent_name=agent_name,
                scope=scope,
                claimed_at=now,
                previous_at=previous_at,
            )
        except Exception:
            db.rollback()
            # If dedupe fails, prefer sending rather than dropping.
            return True, None
        finally:
            db.close()


def release_notify_slot(claim: NotifyClaim | None) -> None:
    """发送被静默跳过或发送失败时释放本次占位，不影响已成功发送的新占位。"""
    if claim is None:
        return

    with _CLAIM_LOCK:
        db = SessionLocal()
        try:
            if claim.previous_at is not None:
                db.execute(
                    text(
                        """
                        UPDATE notify_throttle
                        SET last_notify_at = :prev,
                            notify_count = MAX(0, COALESCE(notify_count, 1) - 1)
                        WHERE agent_name = :agent_name
                          AND stock_symbol = :scope
                          AND last_notify_at = :claimed_at
                        """
                    ),
                    {
                        "prev": claim.previous_at,
                        "agent_name": claim.agent_name,
                        "scope": claim.scope,
                        "claimed_at": claim.claimed_at,
                    },
                )
            else:
                db.execute(
                    text(
                        """
                        DELETE FROM notify_throttle
                        WHERE agent_name = :agent_name
                          AND stock_symbol = :scope
                          AND last_notify_at = :claimed_at
                        """
                    ),
                    {
                        "agent_name": claim.agent_name,
                        "scope": claim.scope,
                        "claimed_at": claim.claimed_at,
                    },
                )
            db.commit()
        except Exception:
            db.rollback()
        finally:
            db.close()


def check_and_mark_notify(
    *,
    agent_name: str,
    scope: str,
    ttl_minutes: int,
    mark: bool,
) -> bool:
    """Check whether a notification should be allowed.

    Args:
        agent_name: agent name.
        scope: a unique scope under the agent (we store in stock_symbol).
        ttl_minutes: within this window we treat as duplicate.
        mark: whether to update last_notify_at when allowed.

    Returns:
        True if allowed; False if deduped.
    """
    if ttl_minutes <= 0:
        return True
    if mark:
        allowed, _ = claim_notify_slot(
            agent_name=agent_name,
            scope=scope,
            ttl_minutes=ttl_minutes,
        )
        return allowed

    db = SessionLocal()
    try:
        now = _now_utc_naive()
        threshold = now - timedelta(minutes=ttl_minutes)
        record = (
            db.query(NotifyThrottle.last_notify_at)
            .filter(
                NotifyThrottle.agent_name == agent_name,
                NotifyThrottle.stock_symbol == scope,
            )
            .first()
        )
        if record and record[0] and record[0] >= threshold:
            return False
        return True
    except Exception:
        return True
    finally:
        db.close()
