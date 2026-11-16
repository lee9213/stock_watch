"""新闻源健康度：把「抓取失败」「抓到 0 条」「抓到但全被闸门/判重拦掉」分开记。

原来的链路里，这三件事在日志上都只表现为 ``cls=0``：适配器吞掉异常返回 ``[]``，
上游接口变更导致的静默停采（例如财联社 rn>50 直接返回空）根本没人能发现。
这里按「源 × 轮次」记状态，跨阈值时打结构化告警，并在 ``/api/news/sources`` 里暴露。

只放内存：进程重启后从第一轮重新累计，避免历史状态造成误告警；真正落地到
「这源多久没带来新信息」由 ``source_summary`` 里的 ``last_insert_at`` 回答。
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

# 盘中 3 分钟一轮：连续 3 轮空 ≈ 9 分钟就能发现静默停采；
# 失败连续 2 轮 ≈ 6 分钟，避开单次网络抖动。
EMPTY_ALERT_ROUNDS = 3
FAILURE_ALERT_ROUNDS = 2
# 超过阈值后不能每轮都刷屏，按 10 轮/20 轮... 复报一次。
_REPEAT_ALERT_EVERY = 10

# 源侧发布滞后：中位滞后超过 3 小时连续 2 轮即告警。实测证券之星列表页会把
# 夜间批量稿延后数小时上架，表现为「抓取正常但内容很旧」，与停采是两件事。
LAG_ALERT_SEC = 3 * 3600
LAG_ALERT_ROUNDS = 2


@dataclass
class SourceHealth:
    key: str
    attempts: int = 0
    last_attempt_at: datetime | None = None
    last_ok_at: datetime | None = None
    last_error: str = ""
    last_error_at: datetime | None = None
    last_fetched: int = 0
    last_kept: int = 0
    last_inserted: int = 0
    last_lag_sec: float | None = None
    consecutive_empty: int = 0
    consecutive_failures: int = 0
    consecutive_stale: int = 0


_lock = threading.Lock()
_states: dict[str, SourceHealth] = {}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _should_alert(count: int, threshold: int) -> bool:
    if count < threshold:
        return False
    return count == threshold or count % _REPEAT_ALERT_EVERY == 0


def record(
    key: str,
    *,
    ok: bool,
    fetched: int,
    kept: int,
    error: str = "",
    lag_seconds: float | None = None,
    lag_counted: bool = True,
) -> tuple[str, str] | None:
    """记一轮采集结果。返回 ``(level, message)``，无需告警时为 None。

    ``lag_seconds``：本轮条目的「发布时间→当前」中位滞后，用来识别
    「抓取正常但内容很旧」的源（与抓取失败、0 条是三件不同的事）。
    ``lag_counted=False``（非交易日时段）只更新展示值，不累计告警：
    休市时源的列表天然以昨日稿为主，中位滞后必然超阈值，不算退化。
    """
    with _lock:
        state = _states.setdefault(key, SourceHealth(key=key))
        state.attempts += 1
        state.last_attempt_at = _now()
        state.last_fetched = fetched
        state.last_kept = kept

        if not ok:
            state.consecutive_failures += 1
            state.consecutive_empty = 0
            state.last_error = error or "unknown error"
            state.last_error_at = state.last_attempt_at
            if _should_alert(state.consecutive_failures, FAILURE_ALERT_ROUNDS):
                message = (
                    f"新闻源连续 {state.consecutive_failures} 轮抓取失败 "
                    f"source={key} 错误={state.last_error}"
                )
                logger.warning("[source-health] %s", message)
                return "warning", message
            return None

        recovered = (
            state.consecutive_failures >= FAILURE_ALERT_ROUNDS
            or state.consecutive_empty >= EMPTY_ALERT_ROUNDS
        )
        state.consecutive_failures = 0
        state.last_error = ""

        if fetched <= 0:
            state.consecutive_empty += 1
            if _should_alert(state.consecutive_empty, EMPTY_ALERT_ROUNDS):
                message = (
                    f"新闻源连续 {state.consecutive_empty} 轮抓取 0 条 "
                    f"source={key} 末次抓到数据={_iso(state.last_ok_at)}"
                )
                logger.warning("[source-health] %s", message)
                return "warning", message
            return None

        state.consecutive_empty = 0
        state.last_ok_at = state.last_attempt_at
        state.last_lag_sec = None if lag_seconds is None else float(lag_seconds)
        if lag_counted:
            if lag_seconds is not None and lag_seconds >= LAG_ALERT_SEC:
                state.consecutive_stale += 1
            else:
                state.consecutive_stale = 0
            if _should_alert(state.consecutive_stale, LAG_ALERT_ROUNDS):
                message = (
                    f"新闻源发布滞后 source={key} "
                    f"中位滞后={state.last_lag_sec / 3600:.1f}h（阈值 {LAG_ALERT_SEC // 3600}h）"
                )
                logger.warning("[source-health] %s", message)
                return "warning", message
        if recovered:
            message = f"新闻源恢复 source={key}（本轮抓到 {fetched} 条）"
            logger.info("[source-health] %s", message)
            return "info", message
        return None


def record_inserted(key: str, inserted: int) -> None:
    """补记本轮真正入库条数，供前端区分「抓到了」和「带来了新信息」。"""
    with _lock:
        state = _states.setdefault(key, SourceHealth(key=key))
        state.last_inserted = inserted


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _as_dict(state: SourceHealth) -> dict:
    if state.consecutive_failures >= FAILURE_ALERT_ROUNDS:
        status = "failing"
    elif state.consecutive_empty >= EMPTY_ALERT_ROUNDS:
        status = "empty"
    elif state.consecutive_stale >= LAG_ALERT_ROUNDS:
        status = "stale"
    elif state.attempts == 0:
        status = "unknown"
    else:
        status = "ok"
    return {
        "status": status,
        "attempts": state.attempts,
        "last_attempt_at": _iso(state.last_attempt_at),
        "last_ok_at": _iso(state.last_ok_at),
        "last_fetched": state.last_fetched,
        "last_kept": state.last_kept,
        "last_inserted": state.last_inserted,
        "last_lag_sec": state.last_lag_sec,
        "consecutive_empty": state.consecutive_empty,
        "consecutive_failures": state.consecutive_failures,
        "consecutive_stale": state.consecutive_stale,
        "last_error": state.last_error,
    }


def snapshot() -> dict[str, dict]:
    with _lock:
        return {key: _as_dict(state) for key, state in _states.items()}


def reset() -> None:
    with _lock:
        _states.clear()
