"""Deterministic intraday changes and successful-run baselines, scoped by market."""
from datetime import datetime, timedelta, timezone
import hashlib
import math
import os
from pathlib import Path
import re
import threading
from zoneinfo import ZoneInfo

from pan_investment_research import ResearchSignal

from src.modules.strategy.intraday_event_gate import adaptive_price_threshold
from src.platform.persistence.json_store import read_json, write_json_atomic
from src.platform.runtime.paths import get_data_dir

_LOCK = threading.Lock()

# Only A-shares are supported; unknown markets keep the old fail-closed behavior
# (published() drops the item) and the gates fall back to UTC day boundaries.
_ZONE_BY_MARKET = {"CN": "Asia/Shanghai"}


def _path():
    return str(get_data_dir() / "state/intraday_research_signals.json")


def number(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def published(item, now, market):
    value = item.get("time") or item.get("publish_time") or item.get("published_at")
    try:
        value = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if value.tzinfo is None:
            value = value.replace(tzinfo=ZoneInfo(_ZONE_BY_MARKET[market]))
        return value.astimezone(timezone.utc)
    except (KeyError, TypeError, ValueError):
        return None


def event_id(item):
    title = re.sub(r"\s+", "", str(item.get("title") or "")).lower()
    body = str(item.get("content") or item.get("summary") or "")[:600]
    return hashlib.sha256((title + body if title else str(item.get("url") or "")).encode()).hexdigest()


def material(item):
    return (number(item.get("importance")) or 0) >= 2


def _normalize_tech_signature(tech: dict) -> dict:
    """提取用于盘中变化门禁的技术状态签名。

    剥离 ``macd_status`` 括号内的持续天数（如 ``金叉(6日)`` -> ``金叉``），
    避免仅因跨日或 K 线源盘中 bar 差 1 根而误触发技术状态突变。
    """
    sig = {k: tech.get(k) for k in ("trend", "macd_status", "rsi_status", "kdj_status", "boll_status", "kline_pattern")}
    macd = sig.get("macd_status")
    if isinstance(macd, str):
        sig["macd_status"] = re.sub(r"\(\d+日\)", "", macd).strip()
    return sig


def _within_technical_cooldown(previous: dict, now: datetime, agent) -> bool:
    """检查纯技术指标抖动是否仍处于单股冷却窗口内（复用 agent.throttle_minutes）。"""
    if getattr(agent, "bypass_throttle", False):
        return False
    throttle_min = int(getattr(agent, "throttle_minutes", 0) or 0)
    if throttle_min <= 0:
        return False
    last_raw = previous.get("last_technical_run_at")
    if not last_raw:
        return False
    try:
        last_dt = datetime.fromisoformat(str(last_raw).replace("Z", "+00:00"))
        if last_dt.tzinfo is None:
            last_dt = last_dt.replace(tzinfo=timezone.utc)
        return (now - last_dt.astimezone(timezone.utc)) < timedelta(minutes=throttle_min)
    except (TypeError, ValueError):
        return False


def inspect_changes(key, pack, positions, now, agent, *, event_only=True):
    market = key.split(":", 1)[0]
    day = now.astimezone(ZoneInfo(_ZONE_BY_MARKET.get(market, "UTC"))).date().isoformat()
    with _LOCK:
        state = read_json(_path(), default={})
    previous = state.get(key, {}) if isinstance(state, dict) else {}
    if previous.get("day") != day:
        previous = {}
    quote, tech = pack.quote, pack.technical or {}
    cp, price = number(getattr(quote, "change_pct", None)), number(getattr(quote, "current_price", None))
    vr = number(tech.get("volume_ratio"))
    styles = [getattr(p, "trading_style", "swing") for p in positions]
    style_floors = getattr(agent, "style_floors", None) or {"short": 2, "swing": 3, "long": 5}
    style_floor = min((style_floors.get(style, 3) for style in styles), default=0)
    threshold = adaptive_price_threshold(
        number(tech.get("atr_pct")),
        max(agent.price_alert_threshold, style_floor),
        k=getattr(agent, "atr_k", 1.5),
    )
    technical = []
    old_cp, old_vr, old_price = previous.get("change_pct"), previous.get("volume_ratio"), previous.get("price")
    if cp is not None and threshold > 0 and abs(cp) >= threshold and (
        old_cp is None or abs(old_cp) < threshold or cp * old_cp < 0 or abs(cp - old_cp) >= max(.5, threshold / 2)
    ):
        technical.append("atr_price_change")
    if vr is not None and agent.volume_alert_ratio > 0 and vr >= agent.volume_alert_ratio and (
        old_vr is None or old_vr < agent.volume_alert_ratio or vr - old_vr >= .5
    ):
        technical.append("volume_change")
    signature = _normalize_tech_signature(tech)
    prev_sig = _normalize_tech_signature(previous["technical"]) if isinstance(previous.get("technical"), dict) else None
    if prev_sig and signature != prev_sig:
        technical.append("technical_state_changed")
    for level, reason in (("support", "support_broken"), ("resistance", "resistance_broken")):
        value = number(tech.get(level))
        if value and price and old_price and ((old_price >= value > price) if level == "support" else (old_price <= value < price)):
            technical.append(reason)
    warnings = []
    for p in positions:
        if price and p.cost_price > 0:
            qty = float(getattr(p, "quantity", 0) or 0)
            mv = price * qty
            ratio = p.cost_price / price
            # 小额观察底仓（市值<1000且成本偏离>=5x）多为历史清仓/减仓已实现盈亏摊薄所致，
            # 不按重仓浮亏触发盘中止损预警，避免每日开盘误报。
            if qty > 0 and mv < 1000.0 and (ratio >= 5.0 or ratio <= 0.2):
                continue
            pnl = (price / p.cost_price - 1) * 100
            if pnl <= agent.stop_loss_warning:
                warnings.append(f"{p.account_id}:stop_loss")
            elif pnl >= agent.take_profit_warning:
                warnings.append(f"{p.account_id}:take_profit")
    if set(warnings) - set(previous.get("position_warnings", [])):
        technical.append("position_risk_changed")
    items = [*(pack.news.items if pack.news else []), *(pack.events.items if pack.events else [])]
    seen = set(previous.get("events", []))
    new_events = [i for i in items if event_id(i) not in seen and (t := published(i, now, market)) is not None
                  and now - timedelta(hours=24) <= t <= now]
    # 仅有纯技术指标标签抖动（无价格异动/放量/破位/持仓预警/新事件）时，
    # 遵守单股冷却期，避免指标临界点或盘中微幅震荡反复烧 LLM。
    pure_tech_jitter = (
        event_only
        and technical == ["technical_state_changed"]
        and not new_events
        and _within_technical_cooldown(previous, now, agent)
    )
    if pure_tech_jitter:
        technical = []
    signals = []
    if technical or not event_only:
        signals.append(ResearchSignal(stock_key=key, domain="technical", reasons=technical or ["explicit_continuous_analysis"], observed_at=now))
    if new_events:
        signals.append(ResearchSignal(stock_key=key, domain="events", reasons=["new_captured_event"], observed_at=now,
            material=any(material(i) for i in new_events)))
    last_tech_run = (
        now.astimezone(timezone.utc).isoformat()
        if (technical or not event_only)
        else previous.get("last_technical_run_at")
    )
    # 若本次纯技术抖动被冷却抑制，保留上次 technical 基线，待冷却期满若状态仍变化再放行。
    saved_tech_sig = previous.get("technical") if pure_tech_jitter else signature
    observation = {
        "day": day,
        "change_pct": cp,
        "price": price,
        "volume_ratio": vr,
        "technical": saved_tech_sig,
        "last_technical_run_at": last_tech_run,
        "position_warnings": warnings,
        "events": list(dict.fromkeys([*(event_id(i) for i in items if (t := published(i, now, market)) is None or t <= now), *previous.get("events", [])]))[:200],
    }
    context = {"atr_pct": number(tech.get("atr_pct")), "adaptive_price_threshold": threshold, "style_price_floor": style_floor,
        "volume_threshold": agent.volume_alert_ratio, "stop_loss_warning": agent.stop_loss_warning,
        "take_profit_warning": agent.take_profit_warning, "position_warnings": warnings}
    return signals, observation, context


def acknowledge(observations):
    """Advance only after a successful graph or a no-signal baseline; failures can retry."""
    if not observations:
        return
    with _LOCK:
        state = read_json(_path(), default={})
        state = state if isinstance(state, dict) else {}
        state.update(observations)
        write_json_atomic(_path(), state)
