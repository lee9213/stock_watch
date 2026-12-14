"""ATR-adaptive intraday price threshold shared by the change gate."""

from __future__ import annotations

from typing import Any


def _safe_float(v: Any) -> float | None:
    try:
        if v is None:
            return None
        return float(v)
    except Exception:
        return None


# ATR 自适应异动默认倍数:涨跌幅 >= k×ATR% 视为相对个股自身波动的异动。
DEFAULT_ATR_K = 1.5


def adaptive_price_threshold(
    atr_pct: float | None,
    fixed_threshold: float,
    k: float = DEFAULT_ATR_K,
) -> float:
    """返回自适应价格异动阈值 = max(固定阈值, k×ATR%)。

    ATR% 缺失/非正(None/0/负/异常)时退回固定阈值,保证不丢失原有行为。
    固定阈值始终作为下限(floor),避免极低波动个股阈值过松。
    """
    fixed = _safe_float(fixed_threshold) or 0.0
    ap = _safe_float(atr_pct)
    if ap is None or ap <= 0:
        return fixed
    return max(fixed, (_safe_float(k) or DEFAULT_ATR_K) * ap)
