from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo


_QUIET_RE = re.compile(r"^(?P<s>\d{1,2}:\d{2})\s*-\s*(?P<e>\d{1,2}:\d{2})$")


def _parse_hhmm(s: str) -> time:
    hh, mm = s.split(":", 1)
    h = int(hh)
    m = int(mm)
    if h < 0 or h > 23 or m < 0 or m > 59:
        raise ValueError("invalid time")
    return time(hour=h, minute=m)


def validate_quiet_hours(value: str) -> str:
    """校验静默时段格式（空串或 HH:MM-HH:MM），非法抛 ValueError。"""
    q = (value or "").strip()
    if not q:
        return ""
    m = _QUIET_RE.match(q)
    if not m:
        raise ValueError("invalid quiet hours format")
    _parse_hhmm(m.group("s"))
    _parse_hhmm(m.group("e"))
    return q


@dataclass(frozen=True)
class NotifyPolicy:
    timezone: str = "UTC"
    quiet_hours: str = ""  # HH:MM-HH:MM
    retry_attempts: int = 0
    retry_backoff_seconds: float = 0.0
    dedupe_ttl_overrides: dict[str, int] | None = None

    def tzinfo(self):
        try:
            return ZoneInfo(self.timezone)
        except Exception:
            return ZoneInfo("UTC")

    def is_quiet_now(self, now: datetime | None = None) -> bool:
        q = (self.quiet_hours or "").strip()
        if not q:
            return False

        m = _QUIET_RE.match(q)
        if not m:
            return False

        start = _parse_hhmm(m.group("s"))
        end = _parse_hhmm(m.group("e"))
        tz = self.tzinfo()
        dt = now.astimezone(tz) if now else datetime.now(tz)
        t = dt.time()

        if start == end:
            return True  # treat as always quiet

        if start < end:
            return start <= t < end
        # crosses midnight
        return t >= start or t < end

    def dedupe_ttl_minutes(self, agent_name: str, default: int) -> int:
        overrides = self.dedupe_ttl_overrides or {}
        try:
            v = overrides.get(agent_name)
            if v is None:
                return default
            return int(v)
        except Exception:
            return default


def parse_dedupe_overrides(value: str) -> dict[str, int]:
    raw = (value or "").strip()
    if not raw:
        return {}
    try:
        obj = json.loads(raw)
    except Exception:
        return {}
    if not isinstance(obj, dict):
        return {}
    out: dict[str, int] = {}
    for k, v in obj.items():
        if not isinstance(k, str):
            continue
        try:
            out[k] = int(v)
        except Exception:
            continue
    return out


_POLICY_SETTING_KEYS = (
    "notify_quiet_hours",
    "notify_retry_attempts",
    "notify_retry_backoff_seconds",
    "notify_dedupe_ttl_overrides",
)


def load_notify_policy(db=None) -> NotifyPolicy:
    """从 app_settings（UI 覆盖）+ 环境变量加载统一的通知策略。"""
    from src.platform.persistence.database import SessionLocal
    from src.platform.persistence.models import AppSettings
    from src.platform.runtime.config import Settings

    settings = Settings()
    values: dict[str, str] = {}
    own_session = db is None
    session = db
    try:
        if own_session:
            session = SessionLocal()
        rows = (
            session.query(AppSettings.key, AppSettings.value)
            .filter(AppSettings.key.in_(_POLICY_SETTING_KEYS))
            .all()
        )
        for key, value in rows:
            if value is not None:
                values[str(key)] = str(value).strip()
    except Exception:
        # 尚未建表或读取异常时回退环境变量默认配置
        values = {}
    finally:
        if own_session and session is not None:
            session.close()

    quiet_hours = values.get("notify_quiet_hours") or settings.notify_quiet_hours
    overrides_raw = (
        values.get("notify_dedupe_ttl_overrides")
        or settings.notify_dedupe_ttl_overrides
    )
    retry_attempts_raw = values.get("notify_retry_attempts")
    backoff_raw = values.get("notify_retry_backoff_seconds")

    try:
        retry_attempts = (
            int(retry_attempts_raw)
            if retry_attempts_raw
            else settings.notify_retry_attempts
        )
    except Exception:
        retry_attempts = settings.notify_retry_attempts
    try:
        retry_backoff_seconds = (
            float(backoff_raw)
            if backoff_raw
            else settings.notify_retry_backoff_seconds
        )
    except Exception:
        retry_backoff_seconds = settings.notify_retry_backoff_seconds

    return NotifyPolicy(
        timezone=settings.app_timezone or "UTC",
        quiet_hours=quiet_hours or "",
        retry_attempts=retry_attempts,
        retry_backoff_seconds=retry_backoff_seconds,
        dedupe_ttl_overrides=parse_dedupe_overrides(overrides_raw or ""),
    )
