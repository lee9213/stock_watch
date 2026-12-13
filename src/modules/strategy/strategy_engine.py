"""策略层：信号生成、后验评估、调权与统计。"""

from __future__ import annotations

from src.platform.marketdata.outcome_prices import forward_bars
from src.modules.strategy.plan_outcome import evaluate_plan_path, outcome_day_str

import logging
from datetime import date, datetime, timedelta
from math import sqrt, tanh

from sqlalchemy import and_, case, func, select

from src.modules.market.news_store import MIN_SIGNAL_STRENGTH
from src.modules.strategy.entry_candidates import (
    normalize_stock_name,
    phase_allows_freeze,
    market_phase,
    prefetch_evaluation_klines,
    refresh_entry_candidates,
    refresh_event_driven_candidates,
)
from src.modules.strategy.scoring_config import (
    ACTIONABLE_RANK_CEIL,
    ACTIONABLE_RANK_FLOOR,
    CAP_INACTIVE_SCORE,
    CAP_NO_ENTRY_PLAN,
    CAP_WATCH_HOLDING,
    CAP_WATCH_UNHELD,
    DIRECT_NEWS_COUNT_CAP as DIRECT_NEWS_COUNT_CAP_CFG,
    EVENT_SCORE_CAP as EVENT_SCORE_CAP_CFG,
    MAX_HIGH_RISK_RATIO_BY_MARKET as MAX_HIGH_RISK_RATIO_BY_MARKET_CFG,
    MAX_SINGLE_STRATEGY_SHARE as MAX_SINGLE_STRATEGY_SHARE_CFG,
    MAX_UNHELD_ACTIVE_BY_MARKET as MAX_UNHELD_ACTIVE_BY_MARKET_CFG,
    MIN_EVENT_BIAS_FOR_SIGNAL as MIN_EVENT_BIAS_FOR_SIGNAL_THRESHOLD,
    MIN_PLAN_QUALITY_FOR_ACTIVE as MIN_PLAN_QUALITY_FOR_ACTIVE_CFG,
    NEWS_BEARISH_WEIGHT as NEWS_BEARISH_WEIGHT_CFG,
    NEWS_CATALYST_CAP as NEWS_CATALYST_CAP_CFG,
    NEWS_IMPACT_HALF_LIFE_HOURS as NEWS_IMPACT_HALF_LIFE_HOURS_CFG,
    NEWS_IMPACT_SCALE as NEWS_IMPACT_SCALE_CFG,
    NEWS_MISSING_CAP as NEWS_MISSING_CAP_CFG,
    NEWS_MISSING_PENALTY as NEWS_MISSING_PENALTY_CFG,
    NEWS_MISSING_REQUIRES_DATA as NEWS_MISSING_REQUIRES_DATA_CFG,
    NEWS_NAME_ONLY_WEIGHT as NEWS_NAME_ONLY_WEIGHT_CFG,
    POINT_IN_TIME_START,
)
from src.platform.persistence.json_safe import to_jsonable
from src.modules.strategy.strategy_catalog import (
    ensure_strategy_catalog,
    get_effective_weight_map,
    get_strategy_profile_map,
    list_strategy_catalog,
)
from src.modules.strategy.factor_weights import get_factor_weights
from src.modules.strategy.benchmark import compute_excess, load_benchmark_returns
from src.platform.scheduling.timezone import app_now, to_iso_with_tz, utc_now
from src.platform.marketdata.models import MarketCode
from src.platform.persistence.database import SessionLocal
from src.platform.persistence.models import (
    EntryCandidate,
    MarketNews,
    MarketRegimeSnapshot,
    PortfolioRiskSnapshot,
    StrategyFactorSnapshot,
    StrategyOutcome,
    StrategySignalRun,
    StrategyWeight,
    StrategyWeightHistory,
)

logger = logging.getLogger(__name__)


SOURCE_POOL_LABELS = {
    "watchlist": "关注池",
    "market_scan": "市场池",
    "event_driven": "事件驱动",
    "mixed": "市场+关注",
}


def _compact_source_meta(meta: dict | None) -> dict:
    raw = meta if isinstance(meta, dict) else {}
    if not raw:
        return {}
    out: dict[str, object] = {}
    for key in (
        "trace_id",
        "context_quality_score",
        "trigger_price",
        "entry_low",
        "entry_high",
        "stop_loss",
        "target_price",
        "invalidation",
        "source",
    ):
        value = raw.get(key)
        if value is None:
            continue
        if isinstance(value, str):
            text = value.strip()
            if not text:
                continue
            out[key] = text[:240]
        else:
            out[key] = value

    quote = raw.get("quote") if isinstance(raw.get("quote"), dict) else {}
    if quote:
        out["quote"] = {
            "current_price": _safe_float(quote.get("current_price")),
            "change_pct": _safe_float(quote.get("change_pct")),
            "turnover": _safe_float(quote.get("turnover")),
            "volume": _safe_float(quote.get("volume")),
        }
    plan = raw.get("plan") if isinstance(raw.get("plan"), dict) else {}
    if plan:
        compact_plan = {
            "entry_low": _safe_float(plan.get("entry_low")),
            "entry_high": _safe_float(plan.get("entry_high")),
            "stop_loss": _safe_float(plan.get("stop_loss")),
            "target_price": _safe_float(plan.get("target_price")),
            "invalidation": str(plan.get("invalidation") or "").strip()[:160],
        }
        out["plan"] = compact_plan
    return to_jsonable(out)


def _compact_signal_payload(payload: dict | None) -> dict:
    raw = payload if isinstance(payload, dict) else {}
    if not raw:
        return {}
    compact = {
        "source_meta": _compact_source_meta(
            raw.get("source_meta") if isinstance(raw.get("source_meta"), dict) else {}
        ),
        "score_breakdown": raw.get("score_breakdown") if isinstance(raw.get("score_breakdown"), dict) else {},
        "market_regime": raw.get("market_regime") if isinstance(raw.get("market_regime"), dict) else {},
        "cross_feature": raw.get("cross_feature") if isinstance(raw.get("cross_feature"), dict) else {},
        "news_metric": raw.get("news_metric") if isinstance(raw.get("news_metric"), dict) else {},
        "constrained": bool(raw.get("constrained")),
        "constraint_reasons": raw.get("constraint_reasons") if isinstance(raw.get("constraint_reasons"), list) else [],
    }
    return to_jsonable(compact)


def _normalize_action_view(
    *,
    action: str,
    action_label: str,
    is_holding: bool,
    rank_score: float,
    has_entry_plan: bool,
) -> tuple[str, str, float]:
    act = (action or "watch").strip().lower() or "watch"
    label = (action_label or "").strip()
    score = float(rank_score or 0.0)

    if is_holding:
        if act == "buy":
            act = "add"
            label = "准备加仓"
    else:
        if act == "add":
            act = "buy"
            label = "建仓"
        elif act == "hold":
            act = "watch"
            label = "观望"
        if label in ("持有", "继续持有"):
            act = "watch"
            label = "观望"

    if act in ("watch", "hold"):
        score = min(score, 78.0 if is_holding else 65.0)
        if not label:
            label = "持有" if is_holding else "观望"
    elif act == "buy":
        if not label:
            label = "建仓"
    elif act == "add":
        if not label:
            label = "准备加仓"
    else:
        if not label:
            label = "观望"

    if act in ("buy", "add") and not has_entry_plan:
        score = min(score, 66.0)

    return act, label, _clamp(score, 0.0, 100.0)

RISK_LEVEL_LABELS = {
    "low": "低风险",
    "medium": "中风险",
    "high": "高风险",
}

REGIME_LABELS = {
    "bullish": "多头",
    "neutral": "震荡",
    "bearish": "空头",
}

# 事件新闻 relation_level（0-10）达到该值视为与个股直接相关；大盘综述类挂靠多在 2-4
DIRECT_NEWS_RELATION_LEVEL = 5
# 一条新闻挂靠超过该数量代码，视为板块/大盘综述，不计个股直接新闻（工行银行综述）
GENERIC_NEWS_SYMBOL_CAP = 3
# 信号层偏空下限：event_bias 低于此值的买入信号降为观望
MIN_EVENT_BIAS_FOR_SIGNAL = float(MIN_EVENT_BIAS_FOR_SIGNAL_THRESHOLD)

MAX_UNHELD_ACTIVE_BY_MARKET = dict(MAX_UNHELD_ACTIVE_BY_MARKET_CFG)

MAX_HIGH_RISK_RATIO_BY_MARKET = dict(MAX_HIGH_RISK_RATIO_BY_MARKET_CFG)

MAX_SINGLE_STRATEGY_SHARE = float(MAX_SINGLE_STRATEGY_SHARE_CFG)


def _clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def _safe_float(value) -> float | None:
    try:
        if value is None:
            return None
        return float(value)
    except Exception:
        return None


def _to_market(value: str | None) -> MarketCode:
    try:
        return MarketCode((value or "CN").strip().upper())
    except Exception:
        return MarketCode.CN


def _parse_day(value: str | None) -> date | None:
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d", "%Y/%m/%d"):
        try:
            return datetime.strptime(text[:10], fmt).date()
        except Exception:
            continue
    return None


def _pick_close_on_or_before(klines: list, target: date) -> float | None:
    if not klines:
        return None
    rows: list[tuple[date, float]] = []
    for k in klines:
        d = _parse_day(getattr(k, "date", None))
        c = getattr(k, "close", None)
        if d is None or c is None:
            continue
        try:
            rows.append((d, float(c)))
        except Exception:
            continue
    if not rows:
        return None
    rows.sort(key=lambda x: x[0])
    for d, c in reversed(rows):
        if d <= target:
            return c
    return None


def _strategy_codes_for_candidate(row: EntryCandidate) -> list[str]:
    tags = [str(x).strip() for x in (row.strategy_tags or []) if str(x).strip()]
    codes: list[str] = []
    for tag in tags:
        codes.append(tag)
    if (row.candidate_source or "").strip() in ("market_scan", "event_driven", "mixed"):
        codes.append("market_scan")
    if not codes:
        codes.append("watchlist_agent")
    out: list[str] = []
    seen = set()
    for c in codes:
        if c in seen:
            continue
        out.append(c)
        seen.add(c)
    return out


def _compute_rank_score(
    *,
    row: EntryCandidate,
    weight: float,
    risk_level: str,
) -> float:
    base = float(row.score or 0.0)
    quality_bonus = min(12.0, max(0.0, float(row.plan_quality or 0) / 12.0))
    src = (row.candidate_source or "").strip()
    source_bonus = (
        2.0 if src in ("market_scan", "event_driven") else 1.2 if src == "mixed" else 0.0
    )
    status_penalty = -14.0 if (row.status or "inactive") != "active" else 0.0
    risk_penalty = 0.0
    if risk_level == "high":
        risk_penalty = -1.0
    rank = base * float(weight or 1.0) + quality_bonus + source_bonus + status_penalty + risk_penalty
    return _clamp(rank, 0.0, 100.0)


def _iso(dt) -> str:
    if not dt:
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=utc_now().tzinfo)
    return to_iso_with_tz(dt)


def _source_label(value: str) -> str:
    return SOURCE_POOL_LABELS.get((value or "").strip(), value or "")


def _risk_label(value: str) -> str:
    return RISK_LEVEL_LABELS.get((value or "").strip(), value or "")


def _regime_label(value: str) -> str:
    return REGIME_LABELS.get((value or "").strip(), value or "")


def _stdev(values: list[float]) -> float | None:
    if len(values) < 2:
        return None
    mean = sum(values) / len(values)
    var = sum((x - mean) ** 2 for x in values) / (len(values) - 1)
    return sqrt(max(var, 0.0))


def _extract_candidate_quote_change_pct(row: EntryCandidate) -> float | None:
    meta = row.meta if isinstance(row.meta, dict) else {}
    quote = meta.get("quote") if isinstance(meta.get("quote"), dict) else {}
    if quote.get("change_pct") is not None:
        return _safe_float(quote.get("change_pct"))
    source_meta = meta.get("source_meta") if isinstance(meta.get("source_meta"), dict) else {}
    source_quote = source_meta.get("quote") if isinstance(source_meta.get("quote"), dict) else {}
    return _safe_float(source_quote.get("change_pct"))


def _extract_candidate_volume_ratio(row: EntryCandidate) -> float | None:
    meta = row.meta if isinstance(row.meta, dict) else {}
    kline = meta.get("kline") if isinstance(meta.get("kline"), dict) else {}
    return _safe_float(kline.get("volume_ratio"))


def _extract_candidate_turnover(row: EntryCandidate) -> float | None:
    meta = row.meta if isinstance(row.meta, dict) else {}
    quote = meta.get("quote") if isinstance(meta.get("quote"), dict) else {}
    if quote.get("turnover") is not None:
        return _safe_float(quote.get("turnover"))
    source_meta = meta.get("source_meta") if isinstance(meta.get("source_meta"), dict) else {}
    source_quote = source_meta.get("quote") if isinstance(source_meta.get("quote"), dict) else {}
    return _safe_float(source_quote.get("turnover"))


def _extract_candidate_kline_value(row: EntryCandidate, key: str) -> float | None:
    meta = row.meta if isinstance(row.meta, dict) else {}
    kline = meta.get("kline") if isinstance(meta.get("kline"), dict) else {}
    value = _safe_float(kline.get(key))
    if value is not None:
        return value
    source_meta = meta.get("source_meta") if isinstance(meta.get("source_meta"), dict) else {}
    source_kline = source_meta.get("kline") if isinstance(source_meta.get("kline"), dict) else {}
    return _safe_float(source_kline.get(key))


def _classify_market_regime(
    *,
    breadth_up_pct: float | None,
    avg_change_pct: float | None,
    active_ratio: float,
) -> tuple[str, float, float]:
    breadth_norm = (
        _clamp(((breadth_up_pct or 50.0) - 50.0) / 50.0, -1.0, 1.0)
        if breadth_up_pct is not None
        else 0.0
    )
    change_norm = (
        _clamp((avg_change_pct or 0.0) / 3.2, -1.0, 1.0)
        if avg_change_pct is not None
        else 0.0
    )
    active_norm = _clamp((active_ratio - 0.5) / 0.5, -1.0, 1.0)
    score = 0.45 * breadth_norm + 0.30 * change_norm + 0.25 * active_norm
    if score >= 0.20:
        regime = "bullish"
    elif score <= -0.20:
        regime = "bearish"
    else:
        regime = "neutral"
    confidence = _clamp(abs(score) * 1.45 + 0.15, 0.0, 1.0)
    return regime, round(score, 4), round(confidence, 4)


def _build_market_regime_rows(
    *,
    snapshot: str,
    candidates: list[EntryCandidate],
) -> dict[str, dict]:
    by_market: dict[str, list[EntryCandidate]] = {}
    for row in candidates:
        mkt = (row.stock_market or "CN").strip().upper() or "CN"
        by_market.setdefault(mkt, []).append(row)

    out: dict[str, dict] = {}
    for market, rows in by_market.items():
        sample_size = len(rows)
        if sample_size <= 0:
            continue
        active_count = sum(1 for x in rows if (x.status or "inactive") == "active")
        active_ratio = active_count / sample_size if sample_size else 0.0
        changes = [x for x in (_extract_candidate_quote_change_pct(r) for r in rows) if x is not None]
        breadth_up_pct = (sum(1 for c in changes if c > 0) / len(changes) * 100.0) if changes else None
        avg_change_pct = (sum(changes) / len(changes)) if changes else None
        volatility_pct = _stdev(changes) if len(changes) >= 2 else None
        regime, regime_score, confidence = _classify_market_regime(
            breadth_up_pct=breadth_up_pct,
            avg_change_pct=avg_change_pct,
            active_ratio=active_ratio,
        )
        out[market] = {
            "snapshot_date": snapshot,
            "market": market,
            "regime": regime,
            "regime_label": _regime_label(regime),
            "regime_score": regime_score,
            "confidence": confidence,
            "breadth_up_pct": round(breadth_up_pct, 4) if breadth_up_pct is not None else None,
            "avg_change_pct": round(avg_change_pct, 4) if avg_change_pct is not None else None,
            "volatility_pct": round(volatility_pct, 4) if volatility_pct is not None else None,
            "active_ratio": round(active_ratio, 4),
            "sample_size": sample_size,
            "meta": {
                "active_signals": active_count,
                "total_signals": sample_size,
            },
        }
    return out


def _upsert_market_regime_snapshots(
    *,
    db,
    snapshot: str,
    candidates: list[EntryCandidate],
) -> dict[str, dict]:
    rows = _build_market_regime_rows(snapshot=snapshot, candidates=candidates)
    for market, data in rows.items():
        row = (
            db.query(MarketRegimeSnapshot)
            .filter(
                MarketRegimeSnapshot.snapshot_date == snapshot,
                MarketRegimeSnapshot.market == market,
            )
            .first()
        )
        if not row:
            row = MarketRegimeSnapshot(
                snapshot_date=snapshot,
                market=market,
            )
            db.add(row)
        row.regime = data["regime"]
        row.regime_score = float(data["regime_score"] or 0.0)
        row.confidence = float(data["confidence"] or 0.0)
        row.breadth_up_pct = data["breadth_up_pct"]
        row.avg_change_pct = data["avg_change_pct"]
        row.volatility_pct = data["volatility_pct"]
        row.active_ratio = float(data["active_ratio"] or 0.0)
        row.sample_size = int(data["sample_size"] or 0)
        row.meta = to_jsonable(data.get("meta") or {})
        row.updated_at = utc_now()
    return rows


def _news_fingerprint(text: str | None) -> str:
    """同一条新闻（转载/多源重复）对同一股票只计一次热度和偏向。"""
    return normalize_stock_name(text)[:160]


def _fresh_news_symbols(
    symbols: set[str],
    fingerprint: str,
    seen: set[tuple[str, str]],
) -> set[str]:
    if not fingerprint:
        return set(symbols)
    fresh: set[str] = set()
    for sym in symbols:
        key = (sym, fingerprint)
        if key in seen:
            continue
        seen.add(key)
        fresh.add(sym)
    return fresh


def _accumulate_news_metric(
    metrics: dict[str, dict],
    *,
    symbols: set[str],
    importance: int,
    event_bias: float,
    age_hours: float,
    direct: bool = False,
    impact: float = 0.0,
) -> None:
    recency_weight = _clamp(1.0 - age_hours / 72.0, 0.05, 1.0)
    event_weight = recency_weight * (0.8 + 0.6 * max(0, int(importance)))
    for sym in symbols:
        m = metrics.setdefault(
            sym,
            {
                "news_count": 0,
                "high_importance_count": 0,
                "direct_news_count": 0,
                "importance_weighted": 0.0,
                "event_bias_sum": 0.0,
                "news_impact": 0.0,
                "latest_age_hours": None,
                "event_score": 0.0,
                "event_bias": 0.0,
            },
        )
        m["news_count"] += 1
        m["news_impact"] += float(impact)
        if importance >= 2:
            m["high_importance_count"] += 1
        if direct:
            m["direct_news_count"] += 1
        m["importance_weighted"] += float(event_weight)
        m["event_bias_sum"] += float(event_bias * recency_weight)
        if (m["latest_age_hours"] is None) or (age_hours < float(m["latest_age_hours"])):
            m["latest_age_hours"] = float(age_hours)


def _finalize_news_metrics(metrics: dict[str, dict]) -> dict[str, dict]:
    for _sym, m in metrics.items():
        cnt = int(m["news_count"] or 0)
        imp = float(m["importance_weighted"] or 0.0)
        hi_cnt = int(m["high_importance_count"] or 0)
        latest_age = float(m["latest_age_hours"] or 72.0)
        freshness_bonus = _clamp((24.0 - latest_age) / 8.0, -2.0, 3.0)
        event_score = _clamp(imp * 1.2 + hi_cnt * 1.4 + freshness_bonus, -6.0, EVENT_SCORE_CAP)
        event_bias = _clamp(float(m["event_bias_sum"] or 0.0) / max(1.0, cnt), -3.0, 3.0)
        m["direct_news_count"] = min(int(m["direct_news_count"] or 0), DIRECT_NEWS_COUNT_CAP)
        m["event_score"] = round(event_score, 4)
        m["event_bias"] = round(event_bias, 4)
        m["news_impact"] = round(float(m.get("news_impact") or 0.0), 4)
        m["event_tier"] = (
            "high" if event_score >= 5.0 else "medium" if event_score >= 3.0 else "low"
        )
    return metrics


def _market_news_importance(relation_level: int, analyzed: int) -> int:
    """把事件页 relation_level(0-10) 映射到 0-3 重要性。"""
    level = max(0, int(relation_level or 0))
    if int(analyzed or 0) <= 0:
        return 1 if level <= 0 else min(2, max(1, (level + 2) // 4))
    if level >= 7:
        return 3
    if level >= 4:
        return 2
    if level >= 1:
        return 1
    return 1


def _load_news_metrics(
    *,
    db,
    candidates: list[EntryCandidate],
    lookback_hours: int = 72,
    max_rows: int = 5000,
) -> dict[str, dict]:
    """按候选股票汇总新闻催化指标。

    主源：事件驱动 ``market_news``，**仅已分析且利多利空足够明确**（``analyzed=1``、``|bullish_level|>=MIN_SIGNAL_STRENGTH``）才计入机会催化；
    未分析或中性 / 弱信号新闻不参与加分/门禁。
    """
    if not candidates:
        return {}
    symbol_set = {
        (c.stock_symbol or "").strip().upper()
        for c in candidates
        if (c.stock_symbol or "").strip()
    }
    symbol_name_map = {
        (c.stock_symbol or "").strip().upper(): normalize_stock_name(c.stock_name)
        for c in candidates
        if (c.stock_symbol or "").strip()
    }
    name_symbol_pairs = [
        (name, sym)
        for sym, name in symbol_name_map.items()
        if name and len(name) >= 2
    ]
    # 正文点名匹配：原来对每条新闻逐只候选做子串判断（5000 条 × N 只），
    # 改成一次编译的长词优先正则 + finditer，复杂度从 O(N×M) 降到 O(文本长度)。
    name_symbol_map: dict[str, str] = {}
    for name, sym in sorted(name_symbol_pairs, key=lambda x: -len(x[0])):
        name_symbol_map.setdefault(name, sym)
    name_pattern = None
    if name_symbol_map:
        import re

        name_pattern = re.compile("|".join(re.escape(n) for n in name_symbol_map))
    if not symbol_set:
        return {}

    cutoff = utc_now() - timedelta(hours=max(1, int(lookback_hours)))
    now = utc_now()
    metrics: dict[str, dict] = {}
    row_cap = max(100, int(max_rows))

    market_rows = (
        db.query(MarketNews)
        .filter(
            MarketNews.news_time >= cutoff,
            MarketNews.analyzed == 1,
            func.abs(func.coalesce(MarketNews.bullish_level, 0)) >= MIN_SIGNAL_STRENGTH,
        )
        .order_by(MarketNews.news_time.desc())
        .limit(row_cap)
        .all()
    )
    seen_news: set[tuple[str, str]] = set()
    for n in market_rows:
        if int(getattr(n, "analyzed", 0) or 0) != 1:
            continue
        relation_codes: set[str] = set()
        linked: set[str] = set()
        for item in n.relations_stocks or []:
            if not isinstance(item, dict):
                continue
            code = str(item.get("code") or "").strip().upper()
            if not code:
                continue
            relation_codes.add(code)
            if code in symbol_set:
                linked.add(code)
        name_only = False
        digest = normalize_stock_name(n.digest)
        if not linked and digest and name_pattern is not None:
            hits = {
                name_symbol_map[m.group(0)]
                for m in name_pattern.finditer(digest)
                if m.group(0) in name_symbol_map
            }
            if hits:
                linked |= hits
                name_only = True
        if not linked:
            continue

        published_at = n.news_time or now
        if published_at.tzinfo is None:
            published_at = published_at.replace(tzinfo=now.tzinfo)
        age_hours = max(0.0, (now - published_at).total_seconds() / 3600.0)
        relation_level = int(n.relation_level or 0)
        importance = _market_news_importance(relation_level, 1)
        # 已分析新闻只用 LLM 涨跌偏向（-10~10 折到 ±2）；关键词会把「营收增长、净利下降」误判为利好
        bullish = float(n.bullish_level or 0.0)
        event_bias = _clamp(bullish / 5.0, -2.0, 2.0)
        # 仅标题点名、或一条新闻挂靠过多代码，都算综述，不记个股直接新闻
        fanout = len(relation_codes) if relation_codes else len(linked)
        is_direct = (
            (not name_only)
            and relation_level >= DIRECT_NEWS_RELATION_LEVEL
            and fanout <= GENERIC_NEWS_SYMBOL_CAP
        )
        linked = _fresh_news_symbols(linked, _news_fingerprint(n.digest), seen_news)
        if not linked:
            continue
        _accumulate_news_metric(
            metrics,
            symbols=linked,
            importance=importance,
            event_bias=event_bias,
            age_hours=age_hours,
            direct=is_direct,
            impact=_news_impact(
                bullish=bullish,
                relation_level=relation_level,
                age_hours=age_hours,
                name_only=name_only,
            ),
        )

    if not metrics:
        return {}
    return _finalize_news_metrics(metrics)


def _default_news_metric() -> dict:
    return {
        "news_count": 0,
        "high_importance_count": 0,
        "direct_news_count": 0,
        "importance_weighted": 0.0,
        "event_bias_sum": 0.0,
        "news_impact": 0.0,
        "latest_age_hours": None,
        "event_score": 0.0,
        "event_bias": 0.0,
        "event_tier": "low",
    }


def _normalize_news_metric(value: dict | None) -> dict:
    base = _default_news_metric()
    if isinstance(value, dict):
        for key in base.keys():
            if key in value and value.get(key) is not None:
                base[key] = value.get(key)
    return base


def _build_cross_section_features(candidates: list[EntryCandidate]) -> dict[int, dict]:
    by_market: dict[str, list[EntryCandidate]] = {}
    for c in candidates:
        market = (c.stock_market or "CN").strip().upper() or "CN"
        by_market.setdefault(market, []).append(c)

    out: dict[int, dict] = {}
    for market, rows in by_market.items():
        n = len(rows)
        if n <= 0:
            continue

        def _rank_map(values: dict[int, float], reverse: bool = True) -> dict[int, float]:
            sorted_items = sorted(values.items(), key=lambda x: x[1], reverse=reverse)
            rank: dict[int, float] = {}
            if not sorted_items:
                return rank
            for i, (rid, _val) in enumerate(sorted_items):
                pct = 100.0 * (1.0 - (i / max(1, len(sorted_items) - 1)))
                rank[rid] = round(_clamp(pct, 0.0, 100.0), 4)
            return rank

        score_values = {int(c.id): float(c.score or 0.0) for c in rows if c.id is not None}
        change_values = {
            int(c.id): float(_extract_candidate_quote_change_pct(c) or 0.0)
            for c in rows
            if c.id is not None
        }
        turnover_values = {
            int(c.id): float(_extract_candidate_turnover(c) or 0.0)
            for c in rows
            if c.id is not None
        }
        vol_values = {
            int(c.id): float(_extract_candidate_volume_ratio(c) or 0.0)
            for c in rows
            if c.id is not None
        }
        score_pct = _rank_map(score_values, reverse=True)
        change_pct = _rank_map(change_values, reverse=True)
        turnover_pct = _rank_map(turnover_values, reverse=True)
        vol_pct = _rank_map(vol_values, reverse=True)

        for c in rows:
            if c.id is None:
                continue
            cid = int(c.id)
            rs = (
                0.45 * float(score_pct.get(cid, 50.0))
                + 0.25 * float(change_pct.get(cid, 50.0))
                + 0.20 * float(turnover_pct.get(cid, 50.0))
                + 0.10 * float(vol_pct.get(cid, 50.0))
            )
            crowd = 0.0
            if rs >= 92:
                crowd += 2.5
            elif rs >= 85:
                crowd += 1.5
            if (turnover_pct.get(cid, 0.0) >= 95.0) and (change_pct.get(cid, 0.0) >= 92.0):
                crowd += 1.5

            out[cid] = {
                "market": market,
                "score_pct": float(score_pct.get(cid, 50.0)),
                "change_pct_rank": float(change_pct.get(cid, 50.0)),
                "turnover_pct_rank": float(turnover_pct.get(cid, 50.0)),
                "volume_pct_rank": float(vol_pct.get(cid, 50.0)),
                "relative_strength_pct": round(_clamp(rs, 0.0, 100.0), 4),
                "crowding_risk": round(_clamp(crowd, 0.0, 6.0), 4),
            }
    return out


def _demote_signal(row: StrategySignalRun, *, reason: str) -> None:
    row.status = "inactive"
    row.action = "watch"
    row.action_label = "观望"
    payload = row.payload if isinstance(row.payload, dict) else {}
    demoted_cap = (
        float(CAP_INACTIVE_SCORE) if bool(row.is_holding_snapshot) else float(CAP_WATCH_UNHELD)
    )
    row.rank_score = min(float(row.rank_score or 0.0), demoted_cap)
    if row.confidence is not None:
        row.confidence = min(float(row.confidence or 0.0), demoted_cap / 100.0)
    breakdown = payload.get("score_breakdown")
    if isinstance(breakdown, dict):
        breakdown["weighted_score"] = round(float(row.rank_score or 0.0), 4)
        payload["score_breakdown"] = breakdown
    reasons = payload.get("constraint_reasons")
    if not isinstance(reasons, list):
        reasons = []
    reasons = [str(x) for x in reasons if str(x).strip()]
    reasons.append(reason)
    payload["constraint_reasons"] = reasons[:6]
    payload["constrained"] = True
    if row.reason:
        if reason not in row.reason:
            row.reason = f"{row.reason}；{reason}"
    else:
        row.reason = reason
    row.payload = to_jsonable(payload)
    row.updated_at = utc_now()


# 单股新闻热度/直接条数封顶，避免工行这类综述堆分（热度仅用于展示与分档）
EVENT_SCORE_CAP = float(EVENT_SCORE_CAP_CFG)
DIRECT_NEWS_COUNT_CAP = float(DIRECT_NEWS_COUNT_CAP_CFG)
# 新闻催化：单条影响 = 利多利空强度 × 关联权重 × 点名系数 × 时效衰减，按股票累加后 tanh 平滑封顶。
# 校准：1 条新鲜、强关联的 +2 / +5 / +8 新闻约 +1.1 / +2.5 / +3.4；两条 +5 约 +3.8；上限 4.5。
# 具体数值统一在 scoring_config（PW_* 可覆盖），此处保留同名模块常量以便既有引用不变。
NEWS_CATALYST_CAP = float(NEWS_CATALYST_CAP_CFG)
NEWS_IMPACT_SCALE = float(NEWS_IMPACT_SCALE_CFG)
NEWS_IMPACT_HALF_LIFE_HOURS = float(NEWS_IMPACT_HALF_LIFE_HOURS_CFG)
# 利空比利多更要紧：同强度利空按 1.5 倍计。
NEWS_BEARISH_WEIGHT = float(NEWS_BEARISH_WEIGHT_CFG)
# 只在正文点名、未列入关联股票的新闻打五折。
NEWS_NAME_ONLY_WEIGHT = float(NEWS_NAME_ONLY_WEIGHT_CFG)


def _news_relevance_weight(relation_level: int) -> float:
    level = int(relation_level or 0)
    if level >= 7:
        return 1.0
    if level >= 4:
        return 0.7
    if level >= 1:
        return 0.4
    return 0.0


def _news_impact(*, bullish: float, relation_level: int, age_hours: float, name_only: bool) -> float:
    """单条新闻对某只股票的有向影响；时效只衰减不反号，旧的利多新闻不会变成扣分。"""
    strength = _clamp(float(bullish or 0.0) / 10.0, -1.0, 1.0)
    decay = 0.5 ** (max(0.0, float(age_hours)) / NEWS_IMPACT_HALF_LIFE_HOURS)
    weight = _news_relevance_weight(relation_level) * decay
    if name_only:
        weight *= NEWS_NAME_ONLY_WEIGHT
    impact = strength * weight
    return impact * NEWS_BEARISH_WEIGHT if impact < 0 else impact


def _news_catalyst(news_impact: float) -> float:
    """累计影响 → 催化分：方向强弱线性起作用，多条新闻边际递减，上下限 ±4.5。"""
    return NEWS_CATALYST_CAP * tanh(float(news_impact or 0.0) / NEWS_IMPACT_SCALE)


def _is_actionable(row: StrategySignalRun) -> bool:
    """现在能不能下单：与"信号强不强"(status) 分开判断。

    改造前用 ``rank_score >= 75`` 兼作可执行判据，但缺个股直接新闻的行会被扣分
    封顶到 74——于是 active 行里混进"可执行 74 分"，"可执行 ⇒ ≥75" 的不变量被打破。
    现在可执行只看结构性条件，rank_score 恢复成纯排序分。
    """
    if (row.status or "inactive") != "active":
        return False
    if (row.action or "watch") not in ("buy", "add"):
        return False
    if row.entry_low is None or row.entry_high is None:
        return False
    if int(getattr(row, "plan_quality", 0) or 0) < int(MIN_PLAN_QUALITY_FOR_ACTIVE_CFG):
        return False
    payload = getattr(row, "payload", None)
    payload = payload if isinstance(payload, dict) else {}
    if payload.get("news_gate") == "missing_direct_news":
        return False
    if bool(payload.get("preview")):
        # 盘前预演只是名单，开盘后要重新判定，不算可执行。
        return False
    return True


def _normalize_actionable_rank(*, rows: list[StrategySignalRun]) -> int:
    """可执行信号按同日同市场百分位重映射到 75~100（开区间），避免叠加分数集体封顶 100 后无法排序。
    按股票排名：同一只股票的各策略行取其最高 composite 决定百分位，因此同股各行共享
    同一个 ``rank_score``——排序比的是股票而不是同股的策略权重。``absolute_score``
    仍然是每行自己的合成分，不共享。

    百分位用中点口径 ``(idx + 0.5) / n``（等价于"偏离中位按 (n-1)/n 收缩"）：
    旧口径 ``idx / (n - 1)`` 在 n=1 时除零，退回 ``pct = 1.0``，即"当日只有 1 只可执行票
    ⇒ 它一定是 100 分"。实测当日可执行只有 600519（4 条策略行 → 1 只票），4 行全读 100，
    最高分来自"没有对照"而不是"最强"。中点口径下 n=1 → 87.5（中位），
    n 越大越贴近上下限，理论上界 100 - span/(2n)，不会再出现虚假登顶。
    """
    by_market: dict[str, list[tuple[StrategySignalRun, float]]] = {}
    for r in rows:
        if not _is_actionable(r):
            continue
        payload = r.payload if isinstance(r.payload, dict) else {}
        breakdown = payload.get("score_breakdown") if isinstance(payload.get("score_breakdown"), dict) else {}
        composite = _safe_float(breakdown.get("composite_score"))
        if composite is None:
            composite = float(r.rank_score or 0.0)
        market = (r.stock_market or "CN").strip().upper() or "CN"
        by_market.setdefault(market, []).append((r, composite))

    changed = 0
    span = ACTIONABLE_RANK_CEIL - ACTIONABLE_RANK_FLOOR
    for items in by_market.values():
        stock_best: dict[str, float] = {}
        for row, composite in items:
            sym = (row.stock_symbol or "").strip()
            stock_best[sym] = max(stock_best.get(sym, composite), composite)
        levels = sorted(set(stock_best.values()))
        n = len(levels)
        level_index = {value: idx for idx, value in enumerate(levels)}
        for row, row_composite in items:
            stock_score = stock_best[(row.stock_symbol or "").strip()]
            # 中点百分位 ∈ (0, 1)；n=1 时恰为 0.5，样本不足也不会被顶到上限。
            pct = (level_index.get(stock_score, 0) + 0.5) / n
            score = round(ACTIONABLE_RANK_FLOOR + span * pct, 4)
            # absolute_score 写这一行自己的合成分（未封顶，可超过 100），不是股票级最高值。
            # 股票级最高值只用来决定百分位——若把它写进每一行，600519 的四条策略会全部
            # 显示 145.78，而它们的实际合成分是 145.78 / 139.44 / 125.98 / 136.05，
            # 三条行报的是别人的分。
            absolute = round(float(row_composite), 4)
            payload = dict(row.payload) if isinstance(row.payload, dict) else {}
            breakdown = dict(payload.get("score_breakdown") or {})
            # 语义拆分：absolute_score 是未封顶的加权合成分（跨日可比，可 >100），
            # percentile_score 是当日同市场百分位（只用于排序/展示 1-10 分）。
            # weighted_score 保持旧语义（百分位后的分数），避免前端与既有快照读取错位。
            breakdown["absolute_score"] = absolute
            breakdown["percentile_score"] = score
            breakdown["weighted_score"] = score
            breakdown["rank_pct"] = round(pct * 100.0, 2)
            payload["score_breakdown"] = breakdown
            # 顶层与 breakdown 必须给出同一个数：旧版 payload 写每行 composite、
            # breakdown 写股票最高值，接口按 breakdown 优先读，换个入口就换个数
            # （实测 136.05 vs 145.78）。
            payload["absolute_score"] = absolute
            payload["percentile_score"] = score
            row.payload = to_jsonable(payload)
            row.rank_score = score
            changed += 1
    return changed


def _apply_direct_news_constraint(*, rows: list[StrategySignalRun]) -> dict:
    """新闻门槛：偏空硬降级；"没有直接新闻"改成降权 + 封顶的软约束。

    硬降级的问题：当日没有新闻（或新闻服务覆盖不足）时，全市场买入信号会被整片
    清空——"未知"被当成了"利空"。现在缺直接新闻只扣 NEWS_MISSING_PENALTY 并封顶到
    NEWS_MISSING_CAP（低于可执行门槛 75）：页面仍能看到，但进不了可执行集合；
    真正下单口（paper trading）对 missing_direct_news 硬拒；对 news_data_missing
    与策略一致 fail-open（见 signal_passes_entry_gate）。

    进一步区分两种"没有直接新闻"：
    - 该股一条新闻都没有（news_count=0）→ 数据覆盖缺失，只标记不封顶。
      否则新闻服务只要没采到某只票，它就永远可执行不了；实测全市场 active 一律
      封顶 74，可执行数恒为 0。
    - 有相关新闻但都不直接 → 这才是"消息面没支撑"，按原逻辑封顶。
    """
    missing = 0
    missing_data = 0
    bearish = 0
    for row in rows:
        if (row.status or "inactive") != "active":
            continue
        if (row.action or "watch") not in ("buy", "add"):
            continue
        payload = row.payload if isinstance(row.payload, dict) else {}
        news_metric = (
            payload.get("news_metric")
            if isinstance(payload.get("news_metric"), dict)
            else {}
        )
        if int(news_metric.get("direct_news_count") or 0) < 1:
            total_news = int(news_metric.get("news_count") or 0)
            if NEWS_MISSING_REQUIRES_DATA_CFG and total_news < 1:
                # 新闻侧完全没有这只票的数据：fail-open，只留痕。
                payload = dict(payload)
                payload["news_gate"] = "news_data_missing"
                row.payload = to_jsonable(payload)
                missing_data += 1
                continue
            penalty = float(NEWS_MISSING_PENALTY_CFG)
            capped = round(
                min(float(row.rank_score or 0.0) - penalty, float(NEWS_MISSING_CAP_CFG)),
                4,
            )
            row.rank_score = capped
            if row.confidence is not None:
                row.confidence = min(float(row.confidence or 0.0), capped / 100.0)
            payload = dict(payload)
            breakdown = dict(payload.get("score_breakdown") or {})
            breakdown["weighted_score"] = capped
            breakdown["news_penalty"] = round(penalty, 4)
            payload["score_breakdown"] = breakdown
            payload["news_gate"] = "missing_direct_news"
            payload["constrained"] = True
            reasons = payload.get("constraint_reasons")
            reasons = [str(x) for x in reasons if str(x).strip()] if isinstance(reasons, list) else []
            if "缺少个股直接新闻(降权)" not in reasons:
                reasons.append("缺少个股直接新闻(降权)")
            payload["constraint_reasons"] = reasons[:6]
            row.payload = to_jsonable(payload)
            note = "缺少个股直接新闻，仅观察"
            if note not in (row.reason or ""):
                row.reason = f"{row.reason}；{note}" if row.reason else note
            row.updated_at = utc_now()
            missing += 1
            continue
        event_bias = float(news_metric.get("event_bias") or 0.0)
        if event_bias < float(MIN_EVENT_BIAS_FOR_SIGNAL):
            _demote_signal(row, reason="新闻偏向偏空")
            bearish += 1
    by_reason: dict[str, int] = {}
    if missing:
        by_reason["missing_direct_news_penalized"] = missing
    if missing_data:
        by_reason["news_data_missing_fail_open"] = missing_data
    if bearish:
        by_reason["bearish_news"] = bearish
    return {
        "demoted": missing + bearish,
        "by_reason": by_reason,
        "news_data_missing": missing_data,
    }


def _constraint_sort_key(row: StrategySignalRun) -> tuple[int, float]:
    """组合约束排序键：优先保留具备个股直接新闻催化的标的，其次按未归一化合成分排序。"""
    payload = row.payload if isinstance(row.payload, dict) else {}
    nm = payload.get("news_metric") if isinstance(payload.get("news_metric"), dict) else {}
    has_direct = 1 if int(nm.get("direct_news_count") or 0) >= 1 else 0
    breakdown = payload.get("score_breakdown") if isinstance(payload.get("score_breakdown"), dict) else {}
    comp = _safe_float(breakdown.get("composite_score"))
    score = comp if comp is not None else float(row.rank_score or 0.0)
    return (has_direct, score)


def _eligible_for_portfolio_constraints(row: StrategySignalRun) -> bool:
    """仅真正具备可执行资格的未持仓买点参与组合名额/集中度计算。

    与 ``_is_actionable`` 对齐：盘前 preview、missing_direct_news、计划质量/入场区间
    不达标的行本就不可执行，不应占用未持仓名额，更不应在盘中快车道重算时挤掉真可执行票。
    """
    if (row.status or "inactive") != "active":
        return False
    if bool(row.is_holding_snapshot):
        return False
    if (row.action or "watch") not in ("buy", "add"):
        return False
    payload = getattr(row, "payload", None)
    payload = payload if isinstance(payload, dict) else {}
    if payload.get("news_gate") == "missing_direct_news":
        return False
    if bool(payload.get("preview")):
        return False
    if hasattr(row, "entry_low") and hasattr(row, "entry_high"):
        if row.entry_low is None or row.entry_high is None:
            return False
    if hasattr(row, "plan_quality") and row.plan_quality is not None:
        if int(row.plan_quality) < int(MIN_PLAN_QUALITY_FOR_ACTIVE_CFG):
            return False
    return True


def _apply_portfolio_constraints(*, rows: list[StrategySignalRun]) -> dict:
    by_market: dict[str, list[StrategySignalRun]] = {}
    for r in rows:
        m = (r.stock_market or "CN").strip().upper() or "CN"
        by_market.setdefault(m, []).append(r)

    demoted = 0
    by_reason: dict[str, int] = {}
    for market, market_rows in by_market.items():
        active_unheld = [
            x
            for x in market_rows
            if _eligible_for_portfolio_constraints(x)
        ]
        # 有个股直接新闻催化的标的优先占用未持仓名额，避免无新闻 fail-open 热榜票挤掉可入场标的
        active_unheld.sort(key=_constraint_sort_key, reverse=True)

        # 上限按股票只数计：同一只股票的多条策略信号只占一个名额
        max_unheld = int(MAX_UNHELD_ACTIVE_BY_MARKET.get(market, 20))
        kept_stocks: set[str] = set()
        remaining: list[StrategySignalRun] = []
        for row in active_unheld:
            sym = (row.stock_symbol or "").strip()
            if sym in kept_stocks or len(kept_stocks) < max_unheld:
                kept_stocks.add(sym)
                remaining.append(row)
                continue
            _demote_signal(row, reason=f"组合约束: {market} 未持仓机会超限({max_unheld})")
            demoted += 1
            by_reason["cap_unheld"] = by_reason.get("cap_unheld", 0) + 1
        if not remaining:
            continue

        high_rows = [x for x in remaining if (x.risk_level or "medium") == "high"]
        max_ratio = float(MAX_HIGH_RISK_RATIO_BY_MARKET.get(market, 0.32))
        allow_high = max(1, int(round(len(remaining) * max_ratio)))
        high_rows.sort(key=_constraint_sort_key, reverse=True)
        for idx, row in enumerate(high_rows):
            if idx < allow_high:
                continue
            _demote_signal(row, reason=f"组合约束: {market} 高风险占比超限({int(max_ratio*100)}%)")
            demoted += 1
            by_reason["cap_high_risk"] = by_reason.get("cap_high_risk", 0) + 1

        final_rows = [
            x for x in remaining if (x.status or "inactive") == "active"
        ]
        if not final_rows:
            continue
        # 少票日（独立股票不足 4 只）不强砍策略集中度，避免仅 2~3 只唯一好票被截断成 1 只
        unique_stocks = {(x.stock_symbol or "").strip() for x in final_rows}
        if len(unique_stocks) < 4:
            continue
        cap_per_strategy = max(2, int(round(len(unique_stocks) * MAX_SINGLE_STRATEGY_SHARE)))
        by_strategy: dict[str, list[StrategySignalRun]] = {}
        for x in final_rows:
            by_strategy.setdefault(x.strategy_code or "unknown", []).append(x)
        for code, srows in by_strategy.items():
            srows.sort(key=_constraint_sort_key, reverse=True)
            kept_code_stocks: set[str] = set()
            for row in srows:
                sym = (row.stock_symbol or "").strip()
                if sym in kept_code_stocks or len(kept_code_stocks) < cap_per_strategy:
                    kept_code_stocks.add(sym)
                    continue
                _demote_signal(row, reason=f"组合约束: {market} 策略{code}集中度过高")
                demoted += 1
                by_reason["cap_strategy_concentration"] = by_reason.get(
                    "cap_strategy_concentration", 0
                ) + 1

    return {"demoted": demoted, "by_reason": by_reason}


def _capped_display_score(
    composite_score: float,
    *,
    status: str | None,
    action: str,
    has_entry: bool,
    is_holding: bool,
) -> float:
    """合成分 → 0-100 展示分：非 active、只观察、没有买点都要降档。

    ``composite_score`` 是未封顶的绝对强度（可以超过 100），``rank_score`` 是
    用户看到的分数，必须和"现在能不能买"保持一致，所以这里按状态逐级封顶。

    抽成独立函数是因为历史评分也要走同一条路径
    （``scripts/repair_strategy_scores.py``）。两处各写一份的话，改了一处就会
    出现两套门槛——正是这轮要修的问题本身。
    """
    score = _clamp(composite_score, 0.0, 100.0)
    # Keep score semantics aligned with action/status: high scores should be actionable.
    if (status or "inactive") != "active":
        score = min(score, float(CAP_INACTIVE_SCORE))
    if action in ("hold", "watch"):
        score = min(
            score,
            float(CAP_WATCH_HOLDING) if is_holding else float(CAP_WATCH_UNHELD),
        )
    if action in ("buy", "add") and not has_entry:
        score = min(score, float(CAP_NO_ENTRY_PLAN))
    return score


def _compute_factor_breakdown(
    *,
    row: EntryCandidate,
    strategy_code: str,
    weight: float,
    risk_level: str,
    regime_info: dict | None,
    cross_feature: dict | None = None,
    news_metric: dict | None = None,
    factor_weights: dict | None = None,
) -> dict:
    base_score = float(row.score or 0.0)
    action = (row.action or "watch").strip().lower() or "watch"
    is_holding = bool(row.is_holding_snapshot)
    signal_text = f"{row.signal or ''} {row.reason or ''}".lower()
    plan_quality = int(row.plan_quality or 0)
    quote_change_pct = _extract_candidate_quote_change_pct(row)
    volume_ratio = _extract_candidate_volume_ratio(row)
    turnover = _extract_candidate_turnover(row)
    is_market_scan = (row.candidate_source or "").strip() in ("market_scan", "event_driven", "mixed")
    cf = cross_feature if isinstance(cross_feature, dict) else {}
    nm = news_metric if isinstance(news_metric, dict) else {}
    relative_strength_pct = _safe_float(cf.get("relative_strength_pct"))
    crowding_risk = _safe_float(cf.get("crowding_risk")) or 0.0
    event_score = float(_safe_float(nm.get("event_score")) or 0.0)
    event_bias = float(_safe_float(nm.get("event_bias")) or 0.0)
    event_count = int(nm.get("news_count") or 0)

    # alpha = 独立量价信息。改造前是 (base_score-50)*0.45 的线性映射，与 base 完全共线：
    # 所谓"因子拆解"里 alpha 与 base 是同一个量的两份拷贝，调 alpha 权重等价于调 base，
    # factor_ic 测出来的也是同一个信号的重复测量。这里把 base 降为弱锚（0.18），
    # 主体换成横截面相对强度 + 中期/短期动量 + 量价配合 + 均线偏离。
    alpha_score = _clamp((base_score - 50.0) * 0.18, -5.0, 7.0)
    change_5d = _extract_candidate_kline_value(row, "change_5d")
    change_20d = _extract_candidate_kline_value(row, "change_20d")
    ma20 = _extract_candidate_kline_value(row, "ma20")
    if relative_strength_pct is not None:
        alpha_score += _clamp((relative_strength_pct - 50.0) / 10.0, -3.5, 3.5)
    if change_20d is not None:
        alpha_score += _clamp(change_20d / 12.0, -3.0, 3.0)
    if change_5d is not None:
        alpha_score += _clamp(change_5d / 8.0, -2.0, 2.0)
    if volume_ratio is not None and quote_change_pct is not None:
        if quote_change_pct > 0 and volume_ratio >= 1.2:
            alpha_score += _clamp((volume_ratio - 1.0) * 1.2, 0.0, 2.5)
        elif quote_change_pct < 0 and volume_ratio >= 1.5:
            alpha_score -= 2.0
    if ma20 is not None and ma20 > 0:
        price_now = _safe_float(((row.meta or {}).get("quote") or {}).get("current_price")) if isinstance(row.meta, dict) else None
        if price_now:
            alpha_score += _clamp((price_now / ma20 - 1.0) * 15.0, -2.0, 2.0)
    alpha_score = _clamp(alpha_score, -12.0, 18.0)

    catalyst_score = 0.0
    if quote_change_pct is not None:
        if 1.0 <= quote_change_pct <= 7.0:
            catalyst_score += 4.0
        elif quote_change_pct > 9.0:
            catalyst_score += 1.5
        elif quote_change_pct < -4.0:
            catalyst_score -= 2.5
    if ("突破" in signal_text) or ("breakout" in signal_text):
        catalyst_score += 2.5
    if "回踩" in signal_text:
        catalyst_score += 1.5
    if "超跌" in signal_text:
        catalyst_score += 1.0
    news_impact = float(_safe_float(nm.get("news_impact")) or 0.0)
    news_catalyst = _news_catalyst(news_impact)
    catalyst_score += news_catalyst
    if relative_strength_pct is not None:
        catalyst_score += _clamp((relative_strength_pct - 60.0) / 12.0, -2.5, 4.5)

    quality_score = _clamp((plan_quality - 50.0) / 5.0, -8.0, 10.0)
    if min(event_count, 3) >= 3 and event_bias >= 0:
        quality_score += 0.8

    risk_penalty = 0.0
    if risk_level == "high":
        risk_penalty += 1.5
    if quote_change_pct is not None and abs(quote_change_pct) >= 8.0:
        risk_penalty += 2.0
    if (row.status or "inactive") != "active":
        risk_penalty += 2.5
    if plan_quality < 70:
        risk_penalty += 1.5
    if event_bias < -0.9:
        risk_penalty += 2.2

    crowd_penalty = 0.0
    if quote_change_pct is not None and quote_change_pct >= 9.0:
        crowd_penalty += 2.5
    if volume_ratio is not None and volume_ratio >= 3.0:
        crowd_penalty += 1.5
    if turnover is not None and turnover >= 8_000_000_000:
        crowd_penalty += 1.0
    crowd_penalty += _clamp(crowding_risk, 0.0, 6.0)

    source_bonus = 0.0
    # "来自市场扫描"只在来源项计一次。改造前 catalyst 里 +2.5、source_bonus 里再算一遍，
    # 同一个属性被奖励两次，等于给全市场票无条件加固定分。
    if is_market_scan:
        source_bonus += 1.2
    if (row.source_agent or "") in ("premarket_outlook", "intraday_monitor"):
        source_bonus += 1.0
    if strategy_code in ("trend_follow", "volume_breakout", "macd_golden"):
        source_bonus += 0.8
    if relative_strength_pct is not None and relative_strength_pct >= 80:
        source_bonus += 0.8

    regime = (regime_info or {}).get("regime") or "neutral"
    regime_confidence = float((regime_info or {}).get("confidence") or 0.0)
    regime_multiplier = 1.0
    if regime == "bullish":
        regime_multiplier = 1.06 if action in ("buy", "add") else 1.01
    elif regime == "bearish":
        regime_multiplier = 0.90 if action in ("buy", "add") else 0.97
    regime_multiplier += _clamp((regime_confidence - 0.5) * 0.06, -0.03, 0.03)
    regime_multiplier = _clamp(regime_multiplier, 0.85, 1.12)

    # 每因子外置权重(默认 1.0 → 行为 = 现状,零回归)。snapshot 仍存 raw 因子分,
    # 权重只作用于合成,确保 IC 测在原始因子上(见 factor_calibration 设计要点)。
    fw = factor_weights or {}
    raw_score = (
        base_score
        + fw.get("alpha_score", 1.0) * alpha_score
        + fw.get("catalyst_score", 1.0) * catalyst_score
        + fw.get("quality_score", 1.0) * quality_score
        + source_bonus  # v1: source_bonus 权重固定 1.0
    )
    raw_score -= fw.get("risk_penalty", 1.0) * risk_penalty
    raw_score -= fw.get("crowd_penalty", 1.0) * crowd_penalty
    has_entry = row.entry_low is not None or row.entry_high is not None
    if action in ("buy", "add") and not has_entry:
        # No entry window means this is not executable; force into watch semantics.
        raw_score -= 8.0
    if action in ("buy", "add") and plan_quality < 90:
        raw_score -= 6.0
    composite_score = raw_score * float(weight or 1.0) * regime_multiplier
    final_score = _capped_display_score(
        composite_score,
        status=row.status,
        action=action,
        has_entry=has_entry,
        is_holding=is_holding,
    )

    return {
        "base_score": round(base_score, 4),
        "alpha_score": round(alpha_score, 4),
        "catalyst_score": round(catalyst_score, 4),
        "quality_score": round(quality_score, 4),
        "risk_penalty": round(risk_penalty, 4),
        "crowd_penalty": round(crowd_penalty, 4),
        "source_bonus": round(source_bonus, 4),
        # absolute_score = 未做当日百分位归一前的绝对分（跨日可比），刻意不封顶：
        # base_score 可到 100，再叠加 alpha/catalyst/source_bonus 和策略权重（0.95~1.18），
        # 实测上限 145.78。它衡量的是绝对强度，封顶会让"强"和"极强"在顶部并成一片。
        # 需要 0-100 的展示分时用 percentile_score / weighted_score，别拿这个字段当百分制。
        "absolute_score": round(composite_score, 4),
        "regime": regime,
        "regime_label": _regime_label(regime),
        "regime_multiplier": round(regime_multiplier, 4),
        "raw_score": round(raw_score, 4),
        "composite_score": round(composite_score, 4),
        "weighted_score": round(final_score, 4),
        "weight": round(float(weight or 1.0), 4),
        "relative_strength_pct": round(float(relative_strength_pct or 0.0), 4)
        if relative_strength_pct is not None
        else None,
        "event_score": round(float(event_score), 4),
        "event_bias": round(float(event_bias), 4),
        "news_impact": round(float(news_impact), 4),
        "news_catalyst": round(float(news_catalyst), 4),
        "event_count": event_count,
        "crowding_risk": round(float(crowding_risk or 0.0), 4),
        "has_entry_plan": bool(has_entry),
    }


def _sync_factor_and_risk_snapshots(
    *,
    db,
    snapshot: str,
    signals: list[StrategySignalRun],
    markets: list[str] | None = None,
) -> None:
    run_ids = [int(s.id) for s in signals if s.id is not None]
    if not run_ids:
        return

    existing_factors = (
        db.query(StrategyFactorSnapshot)
        .filter(StrategyFactorSnapshot.snapshot_date == snapshot,
                StrategyFactorSnapshot.stock_market.in_(markets) if markets is not None else True)
        .all()
    )
    factor_map = {int(x.signal_run_id): x for x in existing_factors}
    touched_ids: set[int] = set()

    for s in signals:
        if s.id is None:
            continue
        sid = int(s.id)
        payload = s.payload if isinstance(s.payload, dict) else {}
        breakdown = payload.get("score_breakdown") if isinstance(payload.get("score_breakdown"), dict) else {}
        row = factor_map.get(sid)
        if not row:
            row = StrategyFactorSnapshot(
                signal_run_id=sid,
                snapshot_date=snapshot,
                stock_symbol=s.stock_symbol,
                stock_market=s.stock_market,
                strategy_code=s.strategy_code,
            )
            db.add(row)
            factor_map[sid] = row
        row.snapshot_date = snapshot
        row.stock_symbol = s.stock_symbol
        row.stock_market = s.stock_market
        row.strategy_code = s.strategy_code
        row.alpha_score = float(breakdown.get("alpha_score") or 0.0)
        row.catalyst_score = float(breakdown.get("catalyst_score") or 0.0)
        row.quality_score = float(breakdown.get("quality_score") or 0.0)
        row.risk_penalty = float(breakdown.get("risk_penalty") or 0.0)
        row.crowd_penalty = float(breakdown.get("crowd_penalty") or 0.0)
        row.source_bonus = float(breakdown.get("source_bonus") or 0.0)
        row.regime_multiplier = float(breakdown.get("regime_multiplier") or 1.0)
        row.final_score = float(breakdown.get("weighted_score") or s.rank_score or 0.0)
        row.factor_payload = to_jsonable(
            {
                "score_breakdown": breakdown,
                "source_pool": s.source_pool or "watchlist",
                "risk_level": s.risk_level or "medium",
                "cross_feature": payload.get("cross_feature")
                if isinstance(payload.get("cross_feature"), dict)
                else {},
                "news_metric": _normalize_news_metric(
                    payload.get("news_metric")
                    if isinstance(payload.get("news_metric"), dict)
                    else None
                ),
                "constrained": bool(payload.get("constrained")),
                "constraint_reasons": payload.get("constraint_reasons")
                if isinstance(payload.get("constraint_reasons"), list)
                else [],
            }
        )
        row.updated_at = utc_now()
        touched_ids.add(sid)

    stale_factor_ids = [
        int(x.id)
        for x in existing_factors
        if x.id is not None and int(x.signal_run_id or -1) not in touched_ids
    ]
    if stale_factor_ids:
        db.query(StrategyFactorSnapshot).filter(
            StrategyFactorSnapshot.id.in_(stale_factor_ids)
        ).delete(synchronize_session=False)

    # Risk snapshot by snapshot_date + market
    by_market: dict[str, list[StrategySignalRun]] = {}
    for s in signals:
        market = (s.stock_market or "CN").strip().upper() or "CN"
        by_market.setdefault(market, []).append(s)

    for market, rows in by_market.items():
        total = len(rows)
        active = sum(1 for x in rows if (x.status or "inactive") == "active")
        held = sum(1 for x in rows if bool(x.is_holding_snapshot))
        unheld = max(0, total - held)
        high_risk = sum(1 for x in rows if (x.risk_level or "medium") == "high")
        high_risk_ratio = (high_risk / total) if total else 0.0
        sorted_scores = sorted([float(x.rank_score or 0.0) for x in rows], reverse=True)
        score_sum = sum(sorted_scores)
        top5 = sum(sorted_scores[:5])
        concentration_top5 = (top5 / score_sum) if score_sum > 0 else 0.0
        avg_rank_score = (score_sum / total) if total else 0.0

        if high_risk_ratio >= 0.45 or concentration_top5 >= 0.65:
            risk_level = "high"
        elif high_risk_ratio >= 0.28 or concentration_top5 >= 0.48:
            risk_level = "medium"
        else:
            risk_level = "low"

        row = (
            db.query(PortfolioRiskSnapshot)
            .filter(
                PortfolioRiskSnapshot.snapshot_date == snapshot,
                PortfolioRiskSnapshot.market == market,
            )
            .first()
        )
        if not row:
            row = PortfolioRiskSnapshot(
                snapshot_date=snapshot,
                market=market,
            )
            db.add(row)
        row.total_signals = total
        row.active_signals = active
        row.held_signals = held
        row.unheld_signals = unheld
        row.high_risk_ratio = round(high_risk_ratio, 4)
        row.concentration_top5 = round(concentration_top5, 4)
        row.avg_rank_score = round(avg_rank_score, 4)
        row.risk_level = risk_level
        row.meta = to_jsonable(
            {
                "score_sum": round(score_sum, 4),
                "top5_score_sum": round(top5, 4),
            }
        )
        row.updated_at = utc_now()


def _format_signal(
    row: StrategySignalRun,
    *,
    include_payload: bool = True,
    factor_snapshot: StrategyFactorSnapshot | None = None,
    sibling_strategy_codes: list[str] | None = None,
) -> dict:
    payload_raw = row.payload if isinstance(row.payload, dict) else {}
    payload = _compact_signal_payload(payload_raw) if include_payload else {}

    if include_payload:
        score_breakdown = (
            payload.get("score_breakdown")
            if isinstance(payload.get("score_breakdown"), dict)
            else {}
        )
        market_regime = (
            payload.get("market_regime")
            if isinstance(payload.get("market_regime"), dict)
            else {}
        )
        cross_feature = (
            payload.get("cross_feature")
            if isinstance(payload.get("cross_feature"), dict)
            else {}
        )
        news_metric = _normalize_news_metric(
            payload.get("news_metric") if isinstance(payload.get("news_metric"), dict) else None
        )
        constraint_reasons = payload.get("constraint_reasons")
        if not isinstance(constraint_reasons, list):
            constraint_reasons = []
        constrained = bool(payload.get("constrained"))
    else:
        fp = (
            factor_snapshot.factor_payload
            if factor_snapshot is not None and isinstance(factor_snapshot.factor_payload, dict)
            else {}
        )
        market_regime = fp.get("market_regime") if isinstance(fp.get("market_regime"), dict) else {}
        cross_feature = fp.get("cross_feature") if isinstance(fp.get("cross_feature"), dict) else {}
        news_metric = _normalize_news_metric(
            fp.get("news_metric") if isinstance(fp.get("news_metric"), dict) else None
        )
        raw_reasons = fp.get("constraint_reasons")
        constraint_reasons = raw_reasons if isinstance(raw_reasons, list) else []
        constrained = bool(fp.get("constrained"))
        score_breakdown = {
            "alpha_score": round(float(getattr(factor_snapshot, "alpha_score", 0.0) or 0.0), 4),
            "catalyst_score": round(float(getattr(factor_snapshot, "catalyst_score", 0.0) or 0.0), 4),
            "quality_score": round(float(getattr(factor_snapshot, "quality_score", 0.0) or 0.0), 4),
            "risk_penalty": round(float(getattr(factor_snapshot, "risk_penalty", 0.0) or 0.0), 4),
            "crowd_penalty": round(float(getattr(factor_snapshot, "crowd_penalty", 0.0) or 0.0), 4),
            "source_bonus": round(float(getattr(factor_snapshot, "source_bonus", 0.0) or 0.0), 4),
            "regime_multiplier": round(
                float(getattr(factor_snapshot, "regime_multiplier", 1.0) or 1.0), 4
            ),
            "weighted_score": round(
                float(getattr(factor_snapshot, "final_score", row.rank_score) or row.rank_score or 0.0),
                4,
            ),
            "has_entry_plan": bool(row.entry_low is not None or row.entry_high is not None),
        }
    has_entry_plan = bool(
        row.entry_low is not None
        or row.entry_high is not None
        or (
            include_payload
            and
            isinstance(payload.get("source_meta"), dict)
            and isinstance(payload["source_meta"].get("plan"), dict)
            and (
                _safe_float(payload["source_meta"]["plan"].get("entry_low")) is not None
                or _safe_float(payload["source_meta"]["plan"].get("entry_high")) is not None
            )
        )
    )
    action, action_label, rank_score = _normalize_action_view(
        action=row.action or "watch",
        action_label=row.action_label or "",
        is_holding=bool(row.is_holding_snapshot),
        rank_score=float(row.rank_score or 0.0),
        has_entry_plan=has_entry_plan,
    )
    absolute_score = _safe_float((score_breakdown or {}).get("absolute_score"))
    if absolute_score is None:
        # factor_snapshot 表里没有 absolute_score（它是归一化前的合成值，只存在行内 payload），
        # include_payload=False 时上面的 score_breakdown 是重建出来的、不含该键。直接读原始
        # payload 兜底，否则列表接口永远返回 null，前端拿不到跨日可比的分数。
        raw_payload = row.payload if isinstance(row.payload, dict) else {}
        absolute_score = _safe_float(raw_payload.get("absolute_score"))
        if absolute_score is None:
            inner = raw_payload.get("score_breakdown")
            absolute_score = _safe_float(inner.get("absolute_score")) if isinstance(inner, dict) else None
    if absolute_score is not None and isinstance(score_breakdown, dict) and "absolute_score" in score_breakdown:
        # 顶层与 breakdown 不能给出两个数（旧版分别 136.05 / 145.78，来源是 payload 写每行
        # composite、breakdown 写股票级最高值，前端读哪个都可能错），以顶层读到的值为准。
        score_breakdown = {**score_breakdown, "absolute_score": round(absolute_score, 4)}
    percentile_score = _safe_float((score_breakdown or {}).get("percentile_score"))
    if percentile_score is None:
        # 与 absolute_score 同样的坑：这两个值只写在行内 payload，``include_payload=False``
        # 时 score_breakdown 是从 factor_snapshot 重建的，里面没有它们，列表接口会永远
        # 返回 null，前端只能拿 rank_score 猜。这里回读原始 payload 兜底。
        raw_payload = row.payload if isinstance(row.payload, dict) else {}
        percentile_score = _safe_float(raw_payload.get("percentile_score"))
        if percentile_score is None:
            inner = raw_payload.get("score_breakdown")
            percentile_score = _safe_float(inner.get("percentile_score")) if isinstance(inner, dict) else None
    actionable_flag = bool(getattr(row, "actionable", False))
    return {
        "id": row.id,
        "snapshot_date": row.snapshot_date,
        "stock_symbol": row.stock_symbol,
        "stock_market": row.stock_market,
        "stock_name": row.stock_name,
        "strategy_code": row.strategy_code,
        "strategy_codes": list(sibling_strategy_codes or ([row.strategy_code] if row.strategy_code else [])),
        "strategy_name": row.strategy_name,
        "strategy_version": row.strategy_version,
        "risk_level": row.risk_level,
        "risk_level_label": _risk_label(row.risk_level or "medium"),
        "source_pool": row.source_pool or "watchlist",
        "source_pool_label": _source_label(row.source_pool or "watchlist"),
        "score": round(float(row.score or 0), 2),
        "rank_score": round(float(rank_score or 0), 2),
        # rank_score 是"当日同市场百分位分"（75~100，跨日不可比）；absolute_score 是未封顶的
        # 绝对合成分（可 >100，跨日可比）。展示用 rank_score，做阈值/跨日对比看 absolute_score。
        "absolute_score": round(absolute_score, 2) if absolute_score is not None else None,
        "percentile_score": round(percentile_score, 2) if percentile_score is not None else None,
        # rank_score 只有可执行行才是"当日百分位"，其余行是封顶后的合成分。写死 "percentile"
        # 会让 65 分的观察行看起来像"相对排名 65%"，前端也因此分不清该拿哪个分做展示。
        "score_scope": "percentile" if actionable_flag else "absolute",
        "confidence": round(float(row.confidence or 0), 3) if row.confidence is not None else None,
        "status": row.status or "inactive",
        # 能不能现在下单。status 说"信号多强"，actionable 说"现在能不能买"，
        # 前端徽标与"可执行 N 只"计数都应读这个字段。
        "actionable": actionable_flag,
        "action": action,
        "action_label": action_label,
        "signal": row.signal or "",
        "reason": row.reason or "",
        "evidence": row.evidence or [],
        "holding_days": int(row.holding_days or 3),
        "entry_low": row.entry_low,
        "entry_high": row.entry_high,
        "stop_loss": row.stop_loss,
        "target_price": row.target_price,
        "invalidation": row.invalidation or "",
        "plan_quality": int(row.plan_quality or 0),
        "source_agent": row.source_agent or "",
        "source_suggestion_id": row.source_suggestion_id,
        "source_candidate_id": row.source_candidate_id,
        "trace_id": row.trace_id or "",
        "is_holding_snapshot": bool(row.is_holding_snapshot),
        "context_quality_score": row.context_quality_score,
        "score_breakdown": score_breakdown,
        "market_regime": market_regime,
        "cross_feature": cross_feature,
        "news_metric": news_metric,
        "constrained": constrained,
        "constraint_reasons": [str(x) for x in constraint_reasons if str(x).strip()],
        "payload": payload if include_payload else {},
        "created_at": _iso(row.created_at),
        "updated_at": _iso(row.updated_at),
    }


def _upsert_signal_rows_for_candidates(
    db,
    *,
    snapshot: str,
    candidates: list[EntryCandidate],
    profile_map: dict,
    regime_rows: dict[str, dict],
    cross_features: dict[int, dict],
    news_metrics: dict[str, dict],
    existing: dict[tuple[str, str, str], StrategySignalRun],
) -> tuple[set[tuple[str, str, str]], list[StrategySignalRun]]:
    """根据候选集合打分并 upsert StrategySignalRun（全量与事件快车道共用）。"""
    weight_cache: dict[str, dict[str, float]] = {}
    factor_weight_cache: dict[str, dict[str, float]] = {}
    touched_keys: set[tuple[str, str, str]] = set()
    touched_rows: list[StrategySignalRun] = []

    for c in candidates:
        market = (c.stock_market or "CN").strip().upper() or "CN"
        symbol = (c.stock_symbol or "").strip()
        if not symbol:
            continue
        weights = weight_cache.get(market)
        if weights is None:
            weights = get_effective_weight_map(market=market, regime="default")
            weight_cache[market] = weights
        factor_weights = factor_weight_cache.get(market)
        if factor_weights is None:
            factor_weights = get_factor_weights(market, db=db)
            factor_weight_cache[market] = factor_weights
        codes = _strategy_codes_for_candidate(c)
        for code in codes:
            profile = profile_map.get(code) or profile_map.get("watchlist_agent") or {}
            weight = float(weights.get(code, profile.get("default_weight", 1.0)))
            risk_level = (profile.get("risk_level") or "medium").strip() or "medium"
            strategy_name = profile.get("name") or code
            strategy_version = profile.get("version") or "v1"
            horizon_days = 3
            params = profile.get("params") or {}
            if isinstance(params, dict):
                horizon_days = max(1, int(params.get("horizon_days", 3) or 3))

            regime_info = regime_rows.get(market) or {
                "regime": "neutral",
                "confidence": 0.0,
            }
            symbol_key = symbol.upper()
            normalized_news_metric = _normalize_news_metric(news_metrics.get(symbol_key))
            score_breakdown = _compute_factor_breakdown(
                row=c,
                strategy_code=code,
                weight=weight,
                risk_level=risk_level,
                regime_info=regime_info,
                cross_feature=cross_features.get(int(c.id)) if c.id is not None else None,
                news_metric=normalized_news_metric,
                factor_weights=factor_weights,
            )
            rank_score = float(score_breakdown.get("weighted_score") or 0.0)
            confidence = c.confidence if c.confidence is not None else round(rank_score / 100.0, 3)
            cmeta = c.meta if isinstance(c.meta, dict) else {}
            source_meta = cmeta.get("source_meta") if isinstance(cmeta.get("source_meta"), dict) else {}
            context_quality_score = _safe_float(source_meta.get("context_quality_score"))
            compact_source_meta = _compact_source_meta(source_meta)
            action = (c.action or "watch").strip().lower() or "watch"
            action_label = (c.action_label or "观望").strip() or "观望"
            if bool(c.is_holding_snapshot):
                if action in ("buy", "add"):
                    action = "add"
                    action_label = "持有/加仓"
            else:
                if action == "add":
                    action = "buy"
                    action_label = "建仓"
                elif action == "hold":
                    action_label = "观望"
            payload = {
                "entry_candidate_id": c.id,
                "entry_candidate_snapshot": c.snapshot_date,
                "strategy_tags": c.strategy_tags or [],
                "strategy_weight": weight,
                "source_meta": compact_source_meta,
                "score_breakdown": score_breakdown,
                # 盘前轮次产出的"预演"信号：可展示，但不应被模拟盘直接下单。
                "preview": bool(cmeta.get("preview")) if isinstance(cmeta, dict) else False,
                "market_regime": {
                    "regime": regime_info.get("regime") or "neutral",
                    "regime_label": regime_info.get("regime_label")
                    or _regime_label(regime_info.get("regime") or "neutral"),
                    "confidence": regime_info.get("confidence") or 0.0,
                    "regime_score": regime_info.get("regime_score") or 0.0,
                },
                "cross_feature": cross_features.get(int(c.id)) if c.id is not None else {},
                "news_metric": normalized_news_metric,
            }
            key = (symbol, market, str(code))
            row = existing.get(key)
            if not row:
                row = StrategySignalRun(
                    snapshot_date=snapshot,
                    stock_symbol=symbol,
                    stock_market=market,
                    stock_name=c.stock_name or symbol,
                    strategy_code=code,
                    source_candidate_id=c.id,
                )
                db.add(row)
                existing[key] = row

            # 每次写入都强制对齐身份字段，防止候选 ID 复用后串票。
            row.stock_symbol = symbol
            row.stock_market = market
            row.stock_name = c.stock_name or symbol
            row.source_candidate_id = c.id
            row.strategy_name = strategy_name
            row.strategy_version = strategy_version
            row.risk_level = risk_level
            row.source_pool = c.candidate_source or "watchlist"
            row.score = float(c.score or 0)
            row.rank_score = float(rank_score)
            row.confidence = float(confidence or 0)
            row.status = c.status or "inactive"
            row.action = action
            row.action_label = action_label
            row.signal = c.signal or ""
            row.reason = c.reason or ""
            row.evidence = to_jsonable(c.evidence or [])
            row.holding_days = int(horizon_days)
            row.entry_low = c.entry_low
            row.entry_high = c.entry_high
            row.stop_loss = c.stop_loss
            row.target_price = c.target_price
            row.invalidation = c.invalidation or ""
            row.plan_quality = int(c.plan_quality or 0)
            row.source_agent = c.source_agent or ""
            row.source_suggestion_id = c.source_suggestion_id
            row.trace_id = c.source_trace_id or ""
            row.is_holding_snapshot = bool(c.is_holding_snapshot)
            row.context_quality_score = context_quality_score
            row.payload = to_jsonable(payload)
            row.updated_at = utc_now()
            touched_keys.add(key)
            touched_rows.append(row)

    return touched_keys, touched_rows


def _freeze_actionable_rows(
    *,
    snapshot: str,
    rows: list[StrategySignalRun],
    phases: dict[str, str],
) -> int:
    """更新行 actionable 并对盘中首个可执行信号执行 point-in-time 冻结。"""
    frozen_count = 0
    for row in rows:
        row.actionable = bool(_is_actionable(row))
        if isinstance(row.frozen, dict) and row.frozen:
            continue
        market = (row.stock_market or "CN").strip().upper() or "CN"
        if not phase_allows_freeze(phases.get(market, "unknown")):
            continue
        if not row.actionable:
            continue
        payload_raw = row.payload if isinstance(row.payload, dict) else {}
        breakdown = (
            payload_raw.get("score_breakdown")
            if isinstance(payload_raw.get("score_breakdown"), dict)
            else {}
        )
        row.frozen = to_jsonable(
            {
                "status": row.status,
                "action": row.action,
                "action_label": row.action_label,
                "actionable": True,
                "rank_score": round(float(row.rank_score or 0.0), 4),
                "absolute_score": _safe_float(breakdown.get("absolute_score")),
                "risk_level": row.risk_level,
                "strategy_code": row.strategy_code,
                "entry_low": row.entry_low,
                "entry_high": row.entry_high,
                "stop_loss": row.stop_loss,
                "target_price": row.target_price,
                "plan_quality": int(row.plan_quality or 0),
                "phase": phases.get(market, "unknown"),
                "snapshot_date": snapshot,
                "frozen_at": to_iso_with_tz(utc_now()),
            }
        )
        frozen_count += 1
    return frozen_count


def refresh_strategy_signals(
    *,
    snapshot_date: str = "",
    rebuild_candidates: bool = False,
    max_inputs: int = 500,
    market_scan_limit: int = 80,
    max_kline_symbols: int = 72,
    limit_candidates: int = 2000,
    markets: list[str] | None = None,
) -> dict:
    from src.modules.strategy.opportunity_markets import resolve_opportunity_markets

    markets = resolve_opportunity_markets(markets)
    if markets == []:
        return {"snapshot_date": snapshot_date, "count": 0, "items": []}
    ensure_strategy_catalog()
    if rebuild_candidates:
        refresh_entry_candidates(
            max_inputs=max_inputs,
            snapshot_date=snapshot_date or None,
            market_scan_limit=market_scan_limit,
            max_kline_symbols=max_kline_symbols,
            **({"markets": markets} if markets is not None else {}),
        )

    db = SessionLocal()
    try:
        snapshot = (snapshot_date or "").strip()
        if not snapshot:
            latest = (
                db.query(EntryCandidate.snapshot_date)
                .order_by(EntryCandidate.snapshot_date.desc())
                .first()
            )
            snapshot = latest[0] if latest else ""
        if not snapshot:
            return {"snapshot_date": "", "count": 0, "items": []}

        candidates = (
            db.query(EntryCandidate)
            .filter(EntryCandidate.snapshot_date == snapshot,
                    EntryCandidate.stock_market.in_(markets) if markets is not None else True)
            .order_by(EntryCandidate.score.desc(), EntryCandidate.updated_at.desc())
            .limit(max(20, int(limit_candidates)))
            .all()
        )
        if not candidates:
            return {"snapshot_date": snapshot, "count": 0, "items": []}

        profile_map = get_strategy_profile_map()
        regime_rows = _upsert_market_regime_snapshots(
            db=db,
            snapshot=snapshot,
            candidates=candidates,
        )
        cross_features = _build_cross_section_features(candidates)
        news_metrics = _load_news_metrics(
            db=db,
            candidates=candidates,
            lookback_hours=72,
            max_rows=5000,
        )
        existing_rows = (
            db.query(StrategySignalRun)
            .filter(StrategySignalRun.snapshot_date == snapshot,
                    StrategySignalRun.stock_market.in_(markets) if markets is not None else True)
            .all()
        )
        # 按 (symbol, market, strategy_code) 复用行，避免候选表删建后 ID 复用导致「票 A 挂票 B 计划」。
        existing: dict[tuple[str, str, str], StrategySignalRun] = {}
        dup_stale_ids: list[int] = []
        for row in existing_rows:
            sym = (row.stock_symbol or "").strip()
            mkt = (row.stock_market or "CN").strip().upper() or "CN"
            code = str(row.strategy_code or "")
            if not sym:
                if row.id is not None:
                    dup_stale_ids.append(int(row.id))
                continue
            key = (sym, mkt, code)
            prev = existing.get(key)
            if prev is None:
                existing[key] = row
                continue
            prev_ts = prev.updated_at.timestamp() if prev.updated_at else 0.0
            row_ts = row.updated_at.timestamp() if row.updated_at else 0.0
            if row_ts >= prev_ts:
                if prev.id is not None:
                    dup_stale_ids.append(int(prev.id))
                existing[key] = row
            elif row.id is not None:
                dup_stale_ids.append(int(row.id))

        # 先清同键重复行，避免后续刷新 source_candidate_id 撞唯一约束。
        if dup_stale_ids:
            db.query(StrategySignalRun).filter(
                StrategySignalRun.id.in_(sorted(set(dup_stale_ids)))
            ).delete(synchronize_session=False)
            db.flush()

        touched_keys, touched_rows = _upsert_signal_rows_for_candidates(
            db,
            snapshot=snapshot,
            candidates=candidates,
            profile_map=profile_map,
            regime_rows=regime_rows,
            cross_features=cross_features,
            news_metrics=news_metrics,
            existing=existing,
        )

        # 顺序很关键：
        # 1. 新闻门槛先落 payload.news_gate 并淘汰偏空信号；
        # 2. 组合约束在百分位归一化之前，基于未封顶合成分与直接新闻优先级完成淘汰；
        # 3. 最后只对真正留存下来的可执行集合做百分位重映射，避免被淘汰行残留虚假高百分位。
        news_stats = _apply_direct_news_constraint(rows=touched_rows)
        constraint_stats = _apply_portfolio_constraints(rows=touched_rows)
        _normalize_actionable_rank(rows=touched_rows)
        if news_stats.get("demoted", 0) > 0:
            logger.info(
                "[策略层] 直接新闻约束: snapshot=%s demoted=%s",
                snapshot,
                news_stats.get("demoted", 0),
            )
            constraint_stats = {
                "demoted": int(constraint_stats.get("demoted", 0))
                + int(news_stats.get("demoted", 0)),
                "by_reason": {
                    **(constraint_stats.get("by_reason") or {}),
                    **(news_stats.get("by_reason") or {}),
                },
            }
        if constraint_stats.get("demoted", 0) > 0:
            logger.info(
                "[策略层] 组合约束生效: snapshot=%s demoted=%s details=%s",
                snapshot,
                constraint_stats.get("demoted", 0),
                constraint_stats.get("by_reason", {}),
            )

        # point-in-time 冻结：只认当日首个"盘中轮次"的可执行状态；盘前（昨天的数据）
        # 和收盘后（已含当日结果）都不写。后验评估与调权只吃这一份，避免前视偏差。
        phases = {m: market_phase(m) for m in (markets or ["CN"])}
        frozen_count = _freeze_actionable_rows(
            snapshot=snapshot,
            rows=touched_rows,
            phases=phases,
        )
        if frozen_count:
            logger.info(
                "[策略层] point-in-time 冻结: snapshot=%s rows=%s", snapshot, frozen_count
            )

        # Remove stale strategy rows for same snapshot when strategy mapping changed.
        stale_ids = [
            int(row.id)
            for key, row in existing.items()
            if row.id is not None and key not in touched_keys
        ]
        if stale_ids:
            db.query(StrategySignalRun).filter(
                StrategySignalRun.id.in_(sorted(set(stale_ids)))
            ).delete(synchronize_session=False)

        db.commit()

        rows = (
            db.query(StrategySignalRun)
            .filter(StrategySignalRun.snapshot_date == snapshot,
                    StrategySignalRun.stock_market.in_(markets) if markets is not None else True)
            .order_by(StrategySignalRun.rank_score.desc(), StrategySignalRun.updated_at.desc())
            .all()
        )
        _sync_factor_and_risk_snapshots(
            db=db,
            snapshot=snapshot,
            signals=rows,
            markets=markets,
        )
        db.commit()
        factor_map: dict[int, StrategyFactorSnapshot] = {}
        run_ids = [int(x.id) for x in rows if x.id is not None]
        if run_ids:
            factors = (
                db.query(StrategyFactorSnapshot)
                .filter(
                    StrategyFactorSnapshot.snapshot_date == snapshot,
                    StrategyFactorSnapshot.signal_run_id.in_(run_ids),
                )
                .all()
            )
            factor_map = {int(f.signal_run_id): f for f in factors if f.signal_run_id is not None}
        items = [
            _format_signal(
                x,
                include_payload=False,
                factor_snapshot=factor_map.get(int(x.id)) if (x.id is not None) else None,
            )
            for x in rows[:3000]
        ]
        return {
            "snapshot_date": snapshot,
            "count": len(rows),
            "items": items,
            "constraints": constraint_stats,
        }
    finally:
        db.close()


def refresh_strategy_signals_for_symbols(
    symbols: list[str] | set[str] | tuple[str, ...],
    *,
    snapshot_date: str = "",
    rebuild_candidates: bool = True,
) -> dict:
    """盘中事件驱动「单票快车道」：仅增量刷新指定 1~N 只正向催化 A 股的候选与策略信号。

    相比全量 ``refresh_strategy_signals``（80~120 只热榜 + K 线，耗时 15-40s）：
    - 仅拉取目标标的实时行情与日 K（通常 1-2s）；
    - 复用当日已有 ``MarketRegimeSnapshot`` 与当日其他标的的 ``EntryCandidate`` 截面；
    - 局部 upsert 目标标的的 ``StrategySignalRun``，绝不删除当日其他标的；
    - 在内存对当日 CN 信号统一重算组合约束与百分位（<20ms），保持排序口径完全一致；
    - 返回本轮变为 ``actionable=True`` 的标的列表，便于调度层立即唤醒模拟盘建仓。
    """
    from src.modules.strategy import refresh_state
    from src.modules.strategy.opportunity_markets import resolve_opportunity_markets

    markets = resolve_opportunity_markets(["CN"])
    if markets == []:
        return {
            "snapshot_date": snapshot_date,
            "symbols": [],
            "touched_count": 0,
            "actionable_symbols": [],
        }

    norm_symbols = sorted(
        {str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()}
    )
    if not norm_symbols:
        return {
            "snapshot_date": snapshot_date,
            "symbols": [],
            "touched_count": 0,
            "actionable_symbols": [],
        }

    # 忙时快速失败（0.5s）：由调度层挂 pending，等 refresh finish 钩子补跑，
    # 避免每次空等满 15s 形成忙等环。注释「全量已覆盖」不可靠——刷新可能已过装载点。
    with refresh_state.fast_write_guard(name="refresh", timeout_sec=0.5) as acquired:
        if not acquired:
            logger.info(
                "[策略层] 全量机会刷新进行中，跳过本轮事件快车道 symbols=%s（交由 pending 补跑）",
                norm_symbols,
            )
            return {
                "snapshot_date": snapshot_date,
                "symbols": norm_symbols,
                "touched_count": 0,
                "actionable_symbols": [],
                "skipped": "refresh_busy",
            }
        return _refresh_strategy_signals_for_symbols_locked(
            norm_symbols,
            snapshot_date=snapshot_date,
            rebuild_candidates=rebuild_candidates,
        )


def _refresh_strategy_signals_for_symbols_locked(
    norm_symbols: list[str],
    *,
    snapshot_date: str = "",
    rebuild_candidates: bool = True,
) -> dict:
    ensure_strategy_catalog()
    snapshot = (snapshot_date or "").strip()
    if rebuild_candidates:
        cand_res = refresh_event_driven_candidates(
            norm_symbols,
            snapshot_date=snapshot or None,
        )
        if not snapshot:
            snapshot = str(cand_res.get("snapshot_date") or "").strip()

    db = SessionLocal()
    try:
        if not snapshot:
            latest = (
                db.query(EntryCandidate.snapshot_date)
                .order_by(EntryCandidate.snapshot_date.desc())
                .first()
            )
            snapshot = latest[0] if latest else ""
        if not snapshot:
            return {
                "snapshot_date": "",
                "symbols": norm_symbols,
                "touched_count": 0,
                "actionable_symbols": [],
            }

        target_candidates = (
            db.query(EntryCandidate)
            .filter(
                EntryCandidate.snapshot_date == snapshot,
                EntryCandidate.stock_market == "CN",
                EntryCandidate.stock_symbol.in_(norm_symbols),
            )
            .order_by(EntryCandidate.score.desc(), EntryCandidate.updated_at.desc())
            .all()
        )
        if not target_candidates:
            return {
                "snapshot_date": snapshot,
                "symbols": norm_symbols,
                "touched_count": 0,
                "actionable_symbols": [],
            }

        # 复用当日全市场候选算截面特征（纯 DB 读取 + 内存，无外部网络 IO）
        day_candidates = (
            db.query(EntryCandidate)
            .filter(
                EntryCandidate.snapshot_date == snapshot,
                EntryCandidate.stock_market == "CN",
            )
            .all()
        )
        cross_features = _build_cross_section_features(day_candidates or target_candidates)

        # 复用当日已有市场环境快照，避免用 1-3 只票覆盖全市场 regime
        existing_regime = (
            db.query(MarketRegimeSnapshot)
            .filter(
                MarketRegimeSnapshot.snapshot_date == snapshot,
                MarketRegimeSnapshot.market == "CN",
            )
            .first()
        )
        if existing_regime is not None:
            regime_rows = {
                "CN": {
                    "regime": existing_regime.regime or "neutral",
                    "regime_label": _regime_label(existing_regime.regime or "neutral"),
                    "confidence": float(existing_regime.confidence or 0.0),
                    "regime_score": float(existing_regime.regime_score or 0.0),
                }
            }
        else:
            regime_rows = _upsert_market_regime_snapshots(
                db=db,
                snapshot=snapshot,
                candidates=day_candidates or target_candidates,
            )

        profile_map = get_strategy_profile_map()
        news_metrics = _load_news_metrics(
            db=db,
            candidates=target_candidates,
            lookback_hours=72,
            max_rows=5000,
        )

        # 加载当日 CN 全部已有策略行：只更新目标标的，其余标的保留不动，用于统一重算组合约束和百分位
        all_existing_rows = (
            db.query(StrategySignalRun)
            .filter(
                StrategySignalRun.snapshot_date == snapshot,
                StrategySignalRun.stock_market == "CN",
            )
            .all()
        )
        existing: dict[tuple[str, str, str], StrategySignalRun] = {}
        dup_stale_ids: list[int] = []
        for row in all_existing_rows:
            sym = (row.stock_symbol or "").strip()
            mkt = (row.stock_market or "CN").strip().upper() or "CN"
            code = str(row.strategy_code or "")
            if not sym:
                if row.id is not None:
                    dup_stale_ids.append(int(row.id))
                continue
            key = (sym, mkt, code)
            prev = existing.get(key)
            if prev is None:
                existing[key] = row
                continue
            prev_ts = prev.updated_at.timestamp() if prev.updated_at else 0.0
            row_ts = row.updated_at.timestamp() if row.updated_at else 0.0
            if row_ts >= prev_ts:
                if prev.id is not None:
                    dup_stale_ids.append(int(prev.id))
                existing[key] = row
            elif row.id is not None:
                dup_stale_ids.append(int(row.id))

        if dup_stale_ids:
            db.query(StrategySignalRun).filter(
                StrategySignalRun.id.in_(sorted(set(dup_stale_ids)))
            ).delete(synchronize_session=False)
            db.flush()

        touched_keys, touched_rows = _upsert_signal_rows_for_candidates(
            db,
            snapshot=snapshot,
            candidates=target_candidates,
            profile_map=profile_map,
            regime_rows=regime_rows,
            cross_features=cross_features,
            news_metrics=news_metrics,
            existing=existing,
        )

        # 清理仅属于目标标的、但策略映射已变化的旧行（绝不删除其他标的）
        target_sym_set = {str(c.stock_symbol or "").strip() for c in target_candidates}
        stale_target_ids = [
            int(row.id)
            for key, row in existing.items()
            if row.id is not None and key[0] in target_sym_set and key not in touched_keys
        ]
        if stale_target_ids:
            db.query(StrategySignalRun).filter(
                StrategySignalRun.id.in_(sorted(set(stale_target_ids)))
            ).delete(synchronize_session=False)
            for key in list(existing.keys()):
                if key[0] in target_sym_set and key not in touched_keys:
                    existing.pop(key, None)

        _apply_direct_news_constraint(rows=touched_rows)
        all_rows = list(existing.values())
        _apply_portfolio_constraints(rows=all_rows)
        _normalize_actionable_rank(rows=all_rows)

        phases = {"CN": market_phase("CN")}
        _freeze_actionable_rows(
            snapshot=snapshot,
            rows=all_rows,
            phases=phases,
        )
        db.commit()

        # 同步因子与风险快照，让快车道新标的一落库就能在详情与风控面板完整展示
        _sync_factor_and_risk_snapshots(
            db=db,
            snapshot=snapshot,
            signals=all_rows,
            markets=["CN"],
        )
        db.commit()

        actionable_symbols = sorted(
            {
                str(r.stock_symbol or "").strip().upper()
                for r in touched_rows
                if bool(r.actionable) and str(r.stock_symbol or "").strip()
            }
        )
        logger.info(
            "[策略层] 事件快车道完成: snapshot=%s symbols=%s touched=%s actionable=%s",
            snapshot,
            norm_symbols,
            len(touched_rows),
            actionable_symbols,
        )
        return {
            "snapshot_date": snapshot,
            "symbols": norm_symbols,
            "touched_count": len(touched_rows),
            "actionable_symbols": actionable_symbols,
        }
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def _dedupe_signal_rows(rows: list[StrategySignalRun]) -> tuple[list[StrategySignalRun], dict[tuple[str, str], list[str]]]:
    """同一股票只留排名最高的一行，并记下折叠掉的策略代码。"""
    best: dict[tuple[str, str], StrategySignalRun] = {}
    codes: dict[tuple[str, str], list[str]] = {}
    for row in rows:
        key = (
            (row.stock_market or "CN").strip().upper() or "CN",
            (row.stock_symbol or "").strip(),
        )
        code = (row.strategy_code or "").strip()
        bucket = codes.setdefault(key, [])
        if code and code not in bucket:
            bucket.append(code)
        if key not in best:
            best[key] = row
    return list(best.values()), codes


def list_strategy_signals(
    *,
    market: str = "",
    status: str = "all",
    min_score: float = 0,
    limit: int = 50,
    snapshot_date: str = "",
    source_pool: str = "",
    holding: str = "",
    strategy_code: str = "",
    risk_level: str = "",
    include_payload: bool = False,
    dedupe_symbol: bool = True,
) -> dict:
    ensure_strategy_catalog()
    db = SessionLocal()
    try:
        snapshot = (snapshot_date or "").strip()
        if not snapshot:
            latest = (
                db.query(StrategySignalRun.snapshot_date)
                .order_by(StrategySignalRun.snapshot_date.desc())
                .first()
            )
            snapshot = latest[0] if latest else ""
        if not snapshot:
            return {"snapshot_date": "", "count": 0, "items": []}

        q = db.query(StrategySignalRun).filter(StrategySignalRun.snapshot_date == snapshot)
        from src.modules.strategy.opportunity_markets import resolve_opportunity_market_query

        allowed = resolve_opportunity_market_query(market)
        if allowed is None:
            return {"snapshot_date": snapshot, "count": 0, "items": []}
        q = q.filter(StrategySignalRun.stock_market.in_(allowed))
        st = (status or "").strip().lower()
        if st and st != "all":
            q = q.filter(StrategySignalRun.status == st)
        src = (source_pool or "").strip().lower()
        if src and src != "all":
            if src == "market_scan":
                q = q.filter(StrategySignalRun.source_pool.in_(("market_scan", "event_driven", "mixed")))
            elif src == "watchlist":
                q = q.filter(StrategySignalRun.source_pool == "watchlist")
            else:
                q = q.filter(StrategySignalRun.source_pool == src)
        h = (holding or "").strip().lower()
        if h == "held":
            q = q.filter(StrategySignalRun.is_holding_snapshot.is_(True))
        elif h == "unheld":
            q = q.filter(StrategySignalRun.is_holding_snapshot.is_(False))
        scode = (strategy_code or "").strip()
        if scode:
            q = q.filter(StrategySignalRun.strategy_code == scode)
        r = (risk_level or "").strip().lower()
        if r and r != "all":
            q = q.filter(StrategySignalRun.risk_level == r)

        q = q.filter(StrategySignalRun.rank_score >= float(min_score or 0))
        page_limit = max(1, int(limit))
        collapse = bool(dedupe_symbol) and not scode
        if collapse:
            # 折叠不能"先取 N*8 再在内存里去重"：热门票挂 5 个策略时 200 行能折成 40 条，
            # 请求 limit=200 却只回 40 条。改在 SQL 里按股票取排名最高的一行，
            # limit 作用在折叠之后，返回条数才与请求一致。
            ranked = (
                q.with_entities(
                    StrategySignalRun.id.label("sid"),
                    func.row_number()
                    .over(
                        partition_by=(
                            StrategySignalRun.stock_market,
                            StrategySignalRun.stock_symbol,
                        ),
                        order_by=(
                            StrategySignalRun.rank_score.desc(),
                            StrategySignalRun.updated_at.desc(),
                        ),
                    )
                    .label("rn"),
                )
                .subquery()
            )
            q = q.filter(StrategySignalRun.id.in_(select(ranked.c.sid).where(ranked.c.rn == 1)))
        rows = (
            q.order_by(
                case(
                    (StrategySignalRun.source_pool.in_(("market_scan", "event_driven")), 0),
                    (StrategySignalRun.source_pool == "mixed", 1),
                    else_=2,
                ),
                StrategySignalRun.rank_score.desc(),
                StrategySignalRun.updated_at.desc(),
            )
            .limit(page_limit)
            .all()
        )
        sibling_codes: dict[tuple[str, str], list[str]] = {}
        if collapse and rows:
            # 折叠后只剩主行，其他策略代码需要单独补一次（同一快照 + 同一批股票）。
            pair_markets = {((x.stock_market or "CN").strip().upper() or "CN") for x in rows}
            pair_symbols = {(x.stock_symbol or "").strip() for x in rows}
            extra = (
                db.query(
                    StrategySignalRun.stock_market,
                    StrategySignalRun.stock_symbol,
                    StrategySignalRun.strategy_code,
                )
                .filter(
                    StrategySignalRun.snapshot_date == snapshot,
                    StrategySignalRun.stock_market.in_(pair_markets),
                    StrategySignalRun.stock_symbol.in_(pair_symbols),
                )
                .all()
            )
            for mkt, sym, code in extra:
                key = ((mkt or "CN").strip().upper() or "CN", (sym or "").strip())
                label = (code or "").strip()
                if not label:
                    continue
                bucket = sibling_codes.setdefault(key, [])
                if label not in bucket:
                    bucket.append(label)
        factor_map: dict[int, StrategyFactorSnapshot] = {}
        if rows and not include_payload:
            ids = [int(x.id) for x in rows if x.id is not None]
            if ids:
                factors = (
                    db.query(StrategyFactorSnapshot)
                    .filter(
                        StrategyFactorSnapshot.snapshot_date == snapshot,
                        StrategyFactorSnapshot.signal_run_id.in_(ids),
                    )
                    .all()
                )
                factor_map = {int(f.signal_run_id): f for f in factors if f.signal_run_id is not None}
        items = [
            _format_signal(
                x,
                include_payload=include_payload,
                factor_snapshot=factor_map.get(int(x.id)) if (x.id is not None) else None,
                sibling_strategy_codes=sibling_codes.get(
                    (
                        (x.stock_market or "CN").strip().upper() or "CN",
                        (x.stock_symbol or "").strip(),
                    ),
                    [],
                ),
            )
            for x in rows
        ]
        return {"snapshot_date": snapshot, "count": len(items), "items": items}
    finally:
        db.close()


def _pending_due_horizons(
    *,
    signal_id: int,
    snapshot_day: date,
    today: date,
    horizons: tuple[int, ...] | list[int],
    existing: set[tuple[int, int]],
) -> tuple[list[int], int]:
    """筛出尚未落库且已经到期的 horizon，避免无意义加载 K 线。"""
    pending: list[int] = []
    skipped_not_due = 0
    for horizon in horizons:
        h = max(1, int(horizon))
        if (signal_id, h) in existing:
            continue
        if snapshot_day + timedelta(days=h) > today:
            skipped_not_due += 1
            continue
        pending.append(h)
    return pending, skipped_not_due


def evaluate_strategy_outcomes(
    *,
    horizons: tuple[int, ...] = (1, 3, 5, 10),
    snapshot_days: int = 60,
    limit: int = 800,
) -> dict:
    stats = {
        "total_signals": 0,
        "eligible": 0,
        "evaluated": 0,
        "skipped_not_due": 0,
        "skipped_no_price": 0,
        "skipped_no_base_price": 0,
        "skipped_not_filled": 0,
        "benchmarked": 0,
    }
    safe_horizons = sorted({max(1, int(h)) for h in horizons if int(h) > 0})
    if not safe_horizons:
        safe_horizons = [1, 3, 5]

    db = SessionLocal()
    try:
        cutoff = app_now().date() - timedelta(days=max(7, int(snapshot_days)))
        signals = (
            db.query(StrategySignalRun)
            .filter(
                StrategySignalRun.snapshot_date >= cutoff.strftime("%Y-%m-%d"),
                StrategySignalRun.status.in_(("active", "inactive")),
                StrategySignalRun.action.in_(("buy", "add", "hold", "watch")),
            )
            .order_by(StrategySignalRun.snapshot_date.desc(), StrategySignalRun.rank_score.desc())
            .limit(max(1, int(limit)))
            .all()
        )
        stats["total_signals"] = len(signals)
        if not signals:
            return stats

        existing_rows = (
            db.query(StrategyOutcome.signal_run_id, StrategyOutcome.horizon_days)
            .filter(StrategyOutcome.signal_run_id.in_([s.id for s in signals]))
            .all()
        )
        existing = {(int(x), int(y)) for x, y in existing_rows}

        today = app_now().date()
        # 先扫一遍收集 (symbol, market) 与所需回溯天数，并发预取。
        # 评估循环里按需串行拉 K 线时，limit=800 的场景要跑几分钟。
        kline_requests: dict[tuple[str, str], int] = {}
        # 同期基准收益的 (snapshot_date, horizon) 组合。这里按 safe_horizons 全集
        # 收集而不是只收"本轮 pending 的"，因为基准按 (日期, 持有期) 唯一，
        # 提前算好后续轮次直接命中缓存，不必再联网。
        benchmark_keys: set[tuple[str, int]] = set()
        for s in signals:
            snap_day = _parse_day(s.snapshot_date)
            if snap_day is None:
                continue
            if not (isinstance(s.frozen, dict) and s.frozen):
                if POINT_IN_TIME_START and (s.snapshot_date or "").strip() >= POINT_IN_TIME_START:
                    continue
            key = ((s.stock_symbol or "").strip(), (s.stock_market or "CN").strip().upper())
            lookback = max(120, (today - snap_day).days + 30)
            kline_requests[key] = max(kline_requests.get(key, 0), lookback)
            market = (s.stock_market or "CN").strip().upper()
            for h in safe_horizons:
                benchmark_keys.add(((s.snapshot_date or "").strip(), int(h)))
        kline_cache = prefetch_evaluation_klines(kline_requests)
        # 基准按市场分别取；当前机会链路只有 CN，但接口允许后续扩展。
        benchmarks: dict[tuple[str, str, int], dict] = {}
        for market in {m for _, m in kline_requests} or {"CN"}:
            for (day_str, horizon), payload in load_benchmark_returns(
                db, benchmark_keys, market=market
            ).items():
                benchmarks[(market, day_str, horizon)] = payload
        pending = 0  # 分批提交计数,缩短写事务窗口

        for s in signals:
            snap_day = _parse_day(s.snapshot_date)
            if snap_day is None:
                continue
            # point-in-time：优先用当日首个盘中轮次冻结下来的状态与计划，
            # 避免"当天后续刷新（尤其收盘后）覆盖同一 snapshot_date"造成的前视。
            frozen = s.frozen if isinstance(s.frozen, dict) else {}
            if frozen:
                eval_action = frozen.get("action") or s.action or ""
                eval_rank = _safe_float(frozen.get("rank_score"))
                eval_entry_low = _safe_float(frozen.get("entry_low"))
                eval_entry_high = _safe_float(frozen.get("entry_high"))
                eval_stop = _safe_float(frozen.get("stop_loss"))
                eval_target = _safe_float(frozen.get("target_price"))
                point_in_time = True
            else:
                # 没有 frozen 的当/近期快照 = 收盘后才被改判成 active 的行，
                # 用当前值评估就是把当日收盘结果泄漏进决策，直接跳过。
                if POINT_IN_TIME_START and (s.snapshot_date or "").strip() >= POINT_IN_TIME_START:
                    continue
                eval_action = s.action or ""
                eval_rank = _safe_float(s.rank_score)
                eval_entry_low = s.entry_low
                eval_entry_high = s.entry_high
                eval_stop = s.stop_loss
                eval_target = s.target_price
                point_in_time = False
            pending_horizons, skipped_not_due = _pending_due_horizons(
                signal_id=int(s.id),
                snapshot_day=snap_day,
                today=today,
                horizons=safe_horizons,
                existing=existing,
            )
            stats["skipped_not_due"] += skipped_not_due
            # 所有 horizon 都已评估或尚未到期时，不需要联网取该标的 K 线。
            if not pending_horizons:
                continue
            key = (
                (s.stock_symbol or "").strip(),
                (s.stock_market or "CN").strip().upper(),
            )
            klines = kline_cache.get(key, [])

            for horizon in pending_horizons:
                bars = forward_bars(klines, snap_day, horizon, s.stock_market)
                if bars is None:
                    stats["skipped_not_due"] += 1
                    continue
                stats["eligible"] += 1
                outcome = evaluate_plan_path(
                    bars,
                    entry_low=eval_entry_low,
                    entry_high=eval_entry_high,
                    stop_loss=eval_stop,
                    target_price=eval_target,
                )
                target_day = outcome["outcome_day"] or bars[-1]["date"]
                status = outcome["status"]
                ret = outcome["return_pct"]
                base_price = outcome["fill_price"]
                outcome_price = outcome["outcome_price"]
                filled = bool(outcome["filled"])
                hit_target = True if status == "hit_target" else (False if filled else None)
                hit_stop = True if status == "hit_stop" else (False if filled else None)
                if status == "not_filled":
                    stats["skipped_not_filled"] = int(stats.get("skipped_not_filled", 0)) + 1
                # 同期基准：没有它，outcome_return_pct 无法判断是选股还是大盘。
                # 取不到基准时两个字段留 None，绝不用 0 兜底——记 0 会让
                # 「超额」等于原始收益，等于凭空造出 alpha。
                bench = benchmarks.get(
                    (
                        (s.stock_market or "CN").strip().upper(),
                        (s.snapshot_date or "").strip(),
                        horizon,
                    )
                )
                bench_ret = bench["return_pct"] if bench else None
                excess_ret = compute_excess(ret, bench_ret)
                if bench_ret is not None:
                    stats["benchmarked"] = int(stats.get("benchmarked", 0)) + 1
                db.add(
                    StrategyOutcome(
                        signal_run_id=s.id,
                        strategy_code=s.strategy_code,
                        snapshot_date=s.snapshot_date,
                        stock_symbol=s.stock_symbol,
                        stock_market=s.stock_market,
                        source_pool=s.source_pool or "watchlist",
                        horizon_days=horizon,
                        target_date=target_day.strftime("%Y-%m-%d"),
                        base_price=base_price,
                        outcome_price=outcome_price,
                        outcome_return_pct=ret,
                        benchmark_return_pct=bench_ret,
                        excess_return_pct=excess_ret,
                        hit_target=hit_target,
                        hit_stop=hit_stop,
                        outcome_status=status,
                        meta=to_jsonable(
                            {
                                "horizon_unit": "trading_days",
                                "rank_score": float(eval_rank or 0),
                                "action": eval_action,
                                "action_label": (frozen.get("action_label") if frozen else "") or s.action_label or "",
                                "point_in_time": point_in_time,
                                "frozen_at": (frozen.get("frozen_at") if frozen else ""),
                                "frozen_phase": (frozen.get("phase") if frozen else ""),
                                "path_aware": True,
                                "filled": filled,
                                "benchmark_symbol": (bench or {}).get("symbol", ""),
                                "benchmark_caliber": "t1_open_to_horizon_close" if bench else "",
                                "fill_day": outcome_day_str(outcome["fill_day"]),
                                "first_hit": outcome["first_hit"] or "",
                                "exit_day": target_day.strftime("%Y-%m-%d"),
                            }
                        ),
                        evaluated_at=utc_now(),
                    )
                )
                stats["evaluated"] += 1
                existing.add((s.id, horizon))
                pending += 1

            # 分批提交:累计到阈值即落盘,缩短写事务,避免与 60s 调度器并发写长时间持锁
            if pending >= 50:
                db.commit()
                pending = 0

        db.commit()
        return stats
    except Exception as e:
        db.rollback()
        logger.warning(f"策略后验评估失败: {e}")
        return stats
    finally:
        db.close()


def _aggregate_recent_outcomes(*, db, days: int):
    # 窗口用 snapshot_date（信号日期）而不是 created_at（入库日期）。补跑历史评估时
    # created_at 全是今天，60 天前的信号会被整批挤进"最近 N 天"窗口去调策略权重。
    since_day = (app_now().date() - timedelta(days=max(1, int(days)))).strftime("%Y-%m-%d")
    rows = (
        db.query(
            StrategyOutcome.strategy_code,
            StrategyOutcome.stock_market,
            func.count(StrategyOutcome.id).label("total"),
            func.sum(case((StrategyOutcome.outcome_return_pct > 0, 1), else_=0)).label("wins"),
            func.avg(StrategyOutcome.outcome_return_pct).label("avg_ret"),
        )
        .filter(
            StrategyOutcome.snapshot_date >= since_day,
            StrategyOutcome.outcome_status.in_(("evaluated", "hit_target", "hit_stop")),
        )
        .group_by(StrategyOutcome.strategy_code, StrategyOutcome.stock_market)
        .all()
    )
    by_pair: dict[tuple[str, str], dict] = {}
    by_strategy_all: dict[str, dict] = {}
    for code, market, total, wins, avg_ret in rows:
        c = (code or "").strip()
        m = (market or "ALL").strip().upper() or "ALL"
        t = int(total or 0)
        w = int(wins or 0)
        a = float(avg_ret or 0.0)
        by_pair[(c, m)] = {"sample_size": t, "wins": w, "avg_return_pct": a}
        x = by_strategy_all.setdefault(c, {"sample_size": 0, "wins": 0, "ret_sum": 0.0})
        x["sample_size"] += t
        x["wins"] += w
        x["ret_sum"] += a * t
    for c, x in by_strategy_all.items():
        x["avg_return_pct"] = (x["ret_sum"] / x["sample_size"]) if x["sample_size"] > 0 else 0.0
    return by_pair, by_strategy_all


def rebalance_strategy_weights(
    *,
    window_days: int = 45,
    min_samples: int = 8,
    alpha: float = 0.35,
    regime: str = "default",
) -> dict:
    ensure_strategy_catalog()
    reg = (regime or "default").strip() or "default"
    alpha = _clamp(float(alpha or 0.35), 0.05, 0.95)
    window_days = max(7, min(int(window_days or 45), 365))
    min_samples = max(3, min(int(min_samples or 8), 200))

    db = SessionLocal()
    try:
        catalogs = list_strategy_catalog(enabled_only=True)
        by_pair, by_all = _aggregate_recent_outcomes(db=db, days=window_days)

        changed = 0
        checked = 0
        skipped_low_sample = 0
        rows_changed: list[dict] = []

        targets: list[tuple[str, str, dict]] = []
        for c in catalogs:
            code = c["code"]
            default_weight = float(c.get("default_weight", 1.0))
            all_metrics = by_all.get(code, {"sample_size": 0, "wins": 0, "avg_return_pct": 0.0})
            targets.append((code, "ALL", {"default_weight": default_weight, **all_metrics}))
            for market in ("CN",):
                metrics = by_pair.get((code, market), {"sample_size": 0, "wins": 0, "avg_return_pct": 0.0})
                targets.append((code, market, {"default_weight": default_weight, **metrics}))

        for code, market, metrics in targets:
            checked += 1
            sample_size = int(metrics.get("sample_size", 0))
            wins = int(metrics.get("wins", 0))
            avg_ret = float(metrics.get("avg_return_pct", 0.0))
            default_weight = float(metrics.get("default_weight", 1.0))

            row = (
                db.query(StrategyWeight)
                .filter(
                    StrategyWeight.strategy_code == code,
                    StrategyWeight.market == market,
                    StrategyWeight.regime == reg,
                )
                .first()
            )
            old_weight = float(row.weight if row else default_weight)
            if sample_size < min_samples:
                skipped_low_sample += 1
                continue

            win_rate = (wins / sample_size * 100.0) if sample_size > 0 else 0.0
            win_term = _clamp((win_rate - 50.0) / 50.0, -1.0, 1.0)
            ret_term = _clamp(avg_ret / 8.0, -1.0, 1.0)
            target = default_weight * (1.0 + 0.45 * win_term + 0.35 * ret_term)
            target = _clamp(target, 0.45, 1.90)
            new_weight = old_weight * (1.0 - alpha) + target * alpha
            new_weight = float(round(_clamp(new_weight, 0.45, 1.90), 4))

            if abs(new_weight - old_weight) < 0.01:
                continue

            reason = (
                f"auto_rebalance(win_rate={win_rate:.1f}%, avg_ret={avg_ret:.2f}%, "
                f"samples={sample_size}, alpha={alpha:.2f})"
            )
            if not row:
                row = StrategyWeight(
                    strategy_code=code,
                    market=market,
                    regime=reg,
                    weight=new_weight,
                    reason=reason,
                    meta={"window_days": window_days, "sample_size": sample_size},
                    effective_from=utc_now(),
                )
                db.add(row)
            else:
                row.weight = new_weight
                row.reason = reason
                row.meta = {"window_days": window_days, "sample_size": sample_size}
                row.effective_from = utc_now()
                row.updated_at = utc_now()

            db.add(
                StrategyWeightHistory(
                    strategy_code=code,
                    market=market,
                    regime=reg,
                    old_weight=float(old_weight),
                    new_weight=float(new_weight),
                    reason=reason,
                    window_days=window_days,
                    sample_size=sample_size,
                    meta={
                        "wins": wins,
                        "win_rate": round(win_rate, 3),
                        "avg_return_pct": round(avg_ret, 4),
                        "target": round(target, 4),
                    },
                )
            )
            changed += 1
            rows_changed.append(
                {
                    "strategy_code": code,
                    "market": market,
                    "old_weight": round(old_weight, 4),
                    "new_weight": round(new_weight, 4),
                    "sample_size": sample_size,
                }
            )

        db.commit()
        return {
            "window_days": window_days,
            "min_samples": min_samples,
            "alpha": alpha,
            "checked": checked,
            "changed": changed,
            "skipped_low_sample": skipped_low_sample,
            "changes": rows_changed,
        }
    except Exception as e:
        db.rollback()
        logger.warning(f"策略调权失败: {e}")
        return {
            "window_days": window_days,
            "min_samples": min_samples,
            "alpha": alpha,
            "checked": 0,
            "changed": 0,
            "skipped_low_sample": 0,
            "changes": [],
            "error": str(e),
        }
    finally:
        db.close()


def _mean(values: list[float]) -> float | None:
    return (sum(values) / len(values)) if values else None


def _t_stat(values: list[float]) -> float | None:
    """单样本 t 统计量（均值是否显著不为 0）。样本 < 2 或方差为 0 返回 None。"""
    n = len(values)
    if n < 2:
        return None
    avg = sum(values) / n
    var = sum((v - avg) ** 2 for v in values) / (n - 1)
    sd = sqrt(var)
    if sd <= 0:
        return None
    return avg / (sd / sqrt(n))


# rank_score 分档边界。上界取 101 是为了让 100 分落进最后一档。
_RANK_BUCKETS: tuple[tuple[float, float, str], ...] = (
    (0.0, 60.0, "0-60"),
    (60.0, 70.0, "60-70"),
    (70.0, 80.0, "70-80"),
    (80.0, 90.0, "80-90"),
    (90.0, 101.0, "90+"),
)


def get_strategy_validation(
    *, days: int = 180, horizon: int = 5, min_samples: int = 30
) -> dict:
    """回答一个问题：这套打分到底有没有选股能力。

    与 ``get_strategy_stats`` 的区别：那个报"胜率 / 平均收益"，这个报**相对同期
    基准的超额**和**分档区分度**。只看绝对收益会把"大盘涨了"当成"选股准"：
    大盘涨 3% 时一条 +2% 的信号其实是跑输的。

    结论分四档，样本不足时明确说"没有证据"，不给数字装样子：
    - ``insufficient_samples``：收益样本不够，任何结论都是噪音
    - ``no_benchmark``：有收益但同期基准缺失，无法算超额
    - ``has_edge`` / ``negative_edge``：超额显著为正/为负（|t| >= 2）
    - ``no_evidence``：样本够但超额与 0 无法区分

    分档表回答第二个问题：高 rank 的票是否真的比低 rank 的赚得多。
    若各档收益无差异，说明排序分只是在排队，没有区分能力。
    """
    db = SessionLocal()
    try:
        since_day = (app_now().date() - timedelta(days=max(1, int(days)))).strftime("%Y-%m-%d")
        rows = (
            db.query(StrategyOutcome)
            .filter(
                StrategyOutcome.snapshot_date >= since_day,
                StrategyOutcome.horizon_days == int(horizon),
            )
            .all()
        )

        filled: list[dict] = []
        not_filled = 0
        for row in rows:
            status = (row.outcome_status or "").strip()
            if status == "not_filled":
                not_filled += 1
                continue
            if status not in ("evaluated", "hit_target", "hit_stop"):
                continue
            if row.outcome_return_pct is None:
                continue
            meta = row.meta if isinstance(row.meta, dict) else {}
            filled.append(
                {
                    "snapshot_date": (row.snapshot_date or "").strip(),
                    "symbol": (row.stock_symbol or "").strip(),
                    "rank": _safe_float(meta.get("rank_score")),
                    "ret": float(row.outcome_return_pct),
                    "bench": row.benchmark_return_pct,
                    "excess": row.excess_return_pct,
                    "hit_target": row.hit_target,
                    "hit_stop": row.hit_stop,
                    "strategy_code": (row.strategy_code or "").strip(),
                }
            )

        rets = [r["ret"] for r in filled]
        excess = [float(r["excess"]) for r in filled if r["excess"] is not None]
        benchs = [float(r["bench"]) for r in filled if r["bench"] is not None]
        dates = sorted({r["snapshot_date"] for r in filled if r["snapshot_date"]})

        # 分档统计。没有 rank 的行（早期快照）单独归入 unknown，不混进分档。
        buckets: list[dict] = []
        for lo, hi, label in _RANK_BUCKETS:
            items = [r for r in filled if r["rank"] is not None and lo <= r["rank"] < hi]
            if not items:
                buckets.append(
                    {"label": label, "count": 0, "avg_return_pct": None,
                     "avg_excess_pct": None, "hit_target_rate": None, "hit_stop_rate": None}
                )
                continue
            b_excess = [float(r["excess"]) for r in items if r["excess"] is not None]
            decided = [r for r in items if r["hit_target"] is not None]
            buckets.append(
                {
                    "label": label,
                    "count": len(items),
                    "avg_return_pct": round(_mean([r["ret"] for r in items]) or 0.0, 4),
                    "avg_excess_pct": round(_mean(b_excess), 4) if b_excess else None,
                    "hit_target_rate": round(
                        sum(1 for r in decided if r["hit_target"]) / len(decided) * 100.0, 2
                    ) if decided else None,
                    "hit_stop_rate": round(
                        sum(1 for r in decided if r["hit_stop"]) / len(decided) * 100.0, 2
                    ) if decided else None,
                }
            )

        # 区分度：最高有效档 - 最低有效档的超额差。分档样本太少时不做判断。
        usable = [b for b in buckets if b["count"] >= 5 and b["avg_excess_pct"] is not None]
        spread = None
        if len(usable) >= 2:
            spread = round(usable[-1]["avg_excess_pct"] - usable[0]["avg_excess_pct"], 4)

        avg_excess = _mean(excess)
        t_excess = _t_stat(excess)
        if len(filled) < min_samples:
            verdict = "insufficient_samples"
        elif len(excess) < min_samples:
            verdict = "no_benchmark"
        elif t_excess is not None and t_excess >= 2.0 and (avg_excess or 0) > 0:
            verdict = "has_edge"
        elif t_excess is not None and t_excess <= -2.0:
            verdict = "negative_edge"
        else:
            verdict = "no_evidence"

        sample = {
            "outcomes": len(rows),
            "evaluated": len(filled),
            "not_filled": not_filled,
            "with_benchmark": len(excess),
            "distinct_dates": len(dates),
            "first_date": dates[0] if dates else "",
            "last_date": dates[-1] if dates else "",
            "horizon_days": int(horizon),
            "min_samples_required": int(min_samples),
            "sufficient": len(filled) >= int(min_samples) and len(excess) >= int(min_samples),
        }
        alpha = {
            "avg_return_pct": round(_mean(rets), 4) if rets else None,
            "avg_benchmark_pct": round(_mean(benchs), 4) if benchs else None,
            "avg_excess_pct": round(avg_excess, 4) if avg_excess is not None else None,
            "t_stat": round(t_excess, 3) if t_excess is not None else None,
            "beat_benchmark_rate": round(
                sum(1 for v in excess if v > 0) / len(excess) * 100.0, 2
            ) if excess else None,
            "caliber": "excess = 信号收益 - 基准收益(510300, T+1开盘→第N日收盘)",
        }

        return {
            "verdict": verdict,
            "sample": sample,
            "alpha": alpha,
            "discrimination": {"buckets": buckets, "spread_pct": spread},
            "calibration": _validation_calibration_block(db),
            "note": _verdict_note(verdict, sample),
        }
    except Exception as e:
        logger.warning(f"策略验证口径统计失败: {e}")
        return {"verdict": "error", "error": str(e), "sample": {}, "alpha": {}}
    finally:
        db.close()


def _verdict_note(verdict: str, sample: dict) -> str:
    if verdict == "insufficient_samples":
        need = int(sample.get("min_samples_required") or 30)
        have = int(sample.get("evaluated") or 0)
        return f"已评估 {have} 条，低于 {need} 条门槛，任何胜率/超额都是噪音，不作为结论。"
    if verdict == "no_benchmark":
        return "有收益样本但同期基准缺失，无法区分选股能力与大盘涨跌。"
    if verdict == "has_edge":
        return "超额收益显著为正（|t|>=2）：当前打分有可观测的选股能力。"
    if verdict == "negative_edge":
        return "超额收益显著为负（|t|<=-2）：当前打分在跑输基准，权重需要重审。"
    return "样本够但超额与 0 无法区分：现有证据不足以支持「打分有效」。"


def _validation_calibration_block(db) -> dict:
    """因子校准状态摘要：有多少因子真的用样本校准过。"""
    try:
        from src.modules.strategy.factor_weights import get_all_factor_weights

        rows = [r for r in get_all_factor_weights(db=db) if r.get("in_opportunity_scope")]
        statuses: dict[str, int] = {}
        for r in rows:
            statuses[r["calibration_status"]] = statuses.get(r["calibration_status"], 0) + 1
        calibrated = int(statuses.get("calibrated", 0))
        return {
            "factors": rows,
            "calibrated_count": calibrated,
            "total": len(rows),
            "statuses": statuses,
            "status": "calibrated" if calibrated else "never_calibrated",
        }
    except Exception as e:  # pragma: no cover - 防御性
        logger.warning(f"读取因子校准状态失败: {e}")
        return {"factors": [], "calibrated_count": 0, "total": 0, "statuses": {}, "status": "unknown"}


def get_strategy_stats(*, days: int = 45) -> dict:
    ensure_strategy_catalog()
    days = max(1, min(int(days or 45), 365))
    # 后验统计按 snapshot_date（信号日期）切片，与调权窗口口径一致；
    # 权重变更审计是事件记录，仍按 created_at。
    since_day = (app_now().date() - timedelta(days=days)).strftime("%Y-%m-%d")
    since_ts = utc_now() - timedelta(days=days)
    db = SessionLocal()
    try:
        latest_snapshot_row = (
            db.query(StrategySignalRun.snapshot_date)
            .order_by(StrategySignalRun.snapshot_date.desc())
            .first()
        )
        snapshot = latest_snapshot_row[0] if latest_snapshot_row else ""
        coverage = {
            "snapshot_date": snapshot,
            "total_signals": 0,
            "active_signals": 0,
            "watchlist_signals": 0,
            "market_scan_signals": 0,
            "event_driven_signals": 0,
            "mixed_signals": 0,
        }
        if snapshot:
            # 统计口径统一到"票"：一只票会挂多条策略行（trend_follow / macd_golden …），
            # 页面列表折叠到股票展示，若这里按行计数就会出现"可执行 120 只"但列表只有
            # 40 条的对不上账。一次拉回当日行，在内存里按 (market, symbol) 去重聚合。
            stat_rows = (
                db.query(
                    StrategySignalRun.stock_market,
                    StrategySignalRun.stock_symbol,
                    StrategySignalRun.actionable,
                    StrategySignalRun.source_pool,
                )
                .filter(StrategySignalRun.snapshot_date == snapshot)
                .all()
            )
            stocks: dict[str, dict] = {}
            for mkt, sym, actionable, pool in stat_rows:
                key = f"{(mkt or 'CN').strip().upper()}:{(sym or '').strip()}"
                slot = stocks.setdefault(
                    key,
                    {
                        "actionable": False,
                        "market_scan": False,
                        "event_driven": False,
                        "mixed": False,
                    },
                )
                slot["actionable"] = slot["actionable"] or bool(actionable)
                pool_norm = (pool or "").strip()
                if pool_norm == "mixed":
                    slot["mixed"] = True
                    slot["market_scan"] = True
                elif pool_norm == "market_scan":
                    slot["market_scan"] = True
                elif pool_norm == "event_driven":
                    slot["event_driven"] = True
                    slot["market_scan"] = True
            total_signals = len(stocks)
            active_signals = sum(1 for s in stocks.values() if s["actionable"])
            market_scan = sum(1 for s in stocks.values() if s["market_scan"])
            event_driven = sum(1 for s in stocks.values() if s["event_driven"])
            mixed = sum(1 for s in stocks.values() if s["mixed"])
            watchlist = max(0, int(total_signals) - int(market_scan))
            coverage = {
                "snapshot_date": snapshot,
                "unit": "stocks",
                "total_signals": int(total_signals),
                # active_signals 现在是"可执行票数"（actionable），与页面列表口径一致。
                "active_signals": int(active_signals),
                "watchlist_signals": int(watchlist),
                "market_scan_signals": int(market_scan),
                "event_driven_signals": int(event_driven),
                "mixed_signals": int(mixed),
                "market_scan_share_pct": round((market_scan / total_signals * 100.0), 2)
                if total_signals
                else 0.0,
            }

        outcome_rows = (
            db.query(
                StrategyOutcome.strategy_code,
                StrategyOutcome.stock_market,
                StrategyOutcome.horizon_days,
                func.count(StrategyOutcome.id).label("total"),
                func.sum(case((StrategyOutcome.outcome_return_pct > 0, 1), else_=0)).label("wins"),
                func.avg(StrategyOutcome.outcome_return_pct).label("avg_ret"),
            )
            .filter(
                StrategyOutcome.snapshot_date >= since_day,
                StrategyOutcome.outcome_status.in_(("evaluated", "hit_target", "hit_stop")),
            )
            .group_by(
                StrategyOutcome.strategy_code,
                StrategyOutcome.stock_market,
                StrategyOutcome.horizon_days,
            )
            .all()
        )
        profiles = get_strategy_profile_map()
        weights = (
            db.query(StrategyWeight)
            .filter(StrategyWeight.regime == "default")
            .all()
        )
        weight_map = {
            (w.strategy_code, (w.market or "ALL").upper()): float(w.weight or 1.0)
            for w in weights
        }

        by_strategy: list[dict] = []
        for code, market, horizon, total, wins, avg_ret in outcome_rows:
            c = (code or "").strip()
            m = (market or "ALL").strip().upper()
            t = int(total or 0)
            w = int(wins or 0)
            win_rate = (w / t * 100.0) if t else 0.0
            prof = profiles.get(c) or {}
            default_weight = float(prof.get("default_weight", 1.0))
            current_weight = weight_map.get((c, m), weight_map.get((c, "ALL"), default_weight))
            by_strategy.append(
                {
                    "strategy_code": c,
                    "strategy_name": prof.get("name") or c,
                    "strategy_version": prof.get("version") or "v1",
                    "market": m,
                    "risk_level": prof.get("risk_level") or "medium",
                    "risk_level_label": _risk_label(prof.get("risk_level") or "medium"),
                    "horizon_days": int(horizon or 0),
                    "sample_size": t,
                    "wins": w,
                    "win_rate": round(win_rate, 2),
                    "avg_return_pct": round(float(avg_ret or 0.0), 4),
                    "default_weight": round(default_weight, 4),
                    "current_weight": round(float(current_weight), 4),
                }
            )
        by_strategy.sort(key=lambda x: (x["sample_size"], x["win_rate"], x["avg_return_pct"]), reverse=True)

        by_market_rows = (
            db.query(
                StrategyOutcome.stock_market,
                func.count(StrategyOutcome.id).label("total"),
                func.sum(case((StrategyOutcome.outcome_return_pct > 0, 1), else_=0)).label("wins"),
                func.avg(StrategyOutcome.outcome_return_pct).label("avg_ret"),
            )
            .filter(
                StrategyOutcome.snapshot_date >= since_day,
                StrategyOutcome.outcome_status.in_(("evaluated", "hit_target", "hit_stop")),
            )
            .group_by(StrategyOutcome.stock_market)
            .all()
        )
        by_market = []
        for market, total, wins, avg_ret in by_market_rows:
            t = int(total or 0)
            w = int(wins or 0)
            by_market.append(
                {
                    "market": (market or "CN").strip().upper(),
                    "total": t,
                    "wins": w,
                    "win_rate": round((w / t * 100.0), 2) if t else 0.0,
                    "avg_return_pct": round(float(avg_ret or 0.0), 4),
                }
            )

        updates = (
            db.query(func.count(StrategyWeightHistory.id))
            .filter(StrategyWeightHistory.created_at >= since_ts)
            .scalar()
        ) or 0

        top_signals = []
        regime_items: list[dict] = []
        risk_items: list[dict] = []
        factor_stats = {
            "avg_alpha_score": 0.0,
            "avg_catalyst_score": 0.0,
            "avg_quality_score": 0.0,
            "avg_risk_penalty": 0.0,
            "avg_crowd_penalty": 0.0,
            "sample_size": 0,
        }
        constrained_count = 0
        if snapshot:
            rows = (
                db.query(StrategySignalRun)
                .filter(StrategySignalRun.snapshot_date == snapshot)
                .order_by(StrategySignalRun.rank_score.desc(), StrategySignalRun.updated_at.desc())
                .limit(20)
                .all()
            )
            top_signals = [_format_signal(x) for x in rows]
            constrained_count = sum(
                1
                for x in rows
                if isinstance(x.payload, dict) and bool(x.payload.get("constrained"))
            )
            factor_rows = (
                db.query(
                    func.avg(StrategyFactorSnapshot.alpha_score).label("alpha"),
                    func.avg(StrategyFactorSnapshot.catalyst_score).label("catalyst"),
                    func.avg(StrategyFactorSnapshot.quality_score).label("quality"),
                    func.avg(StrategyFactorSnapshot.risk_penalty).label("risk"),
                    func.avg(StrategyFactorSnapshot.crowd_penalty).label("crowd"),
                    func.count(StrategyFactorSnapshot.id).label("cnt"),
                )
                .filter(StrategyFactorSnapshot.snapshot_date == snapshot)
                .first()
            )
            if factor_rows:
                factor_stats = {
                    "avg_alpha_score": round(float(factor_rows.alpha or 0.0), 4),
                    "avg_catalyst_score": round(float(factor_rows.catalyst or 0.0), 4),
                    "avg_quality_score": round(float(factor_rows.quality or 0.0), 4),
                    "avg_risk_penalty": round(float(factor_rows.risk or 0.0), 4),
                    "avg_crowd_penalty": round(float(factor_rows.crowd or 0.0), 4),
                    "sample_size": int(factor_rows.cnt or 0),
                }
            regimes = (
                db.query(MarketRegimeSnapshot)
                .filter(MarketRegimeSnapshot.snapshot_date == snapshot)
                .order_by(MarketRegimeSnapshot.market.asc())
                .all()
            )
            for r in regimes:
                regime_items.append(
                    {
                        "snapshot_date": r.snapshot_date,
                        "market": r.market,
                        "regime": r.regime,
                        "regime_label": _regime_label(r.regime or "neutral"),
                        "regime_score": round(float(r.regime_score or 0.0), 4),
                        "confidence": round(float(r.confidence or 0.0), 4),
                        "breadth_up_pct": r.breadth_up_pct,
                        "avg_change_pct": r.avg_change_pct,
                        "volatility_pct": r.volatility_pct,
                        "active_ratio": r.active_ratio,
                        "sample_size": int(r.sample_size or 0),
                        "meta": r.meta or {},
                    }
                )
            risks = (
                db.query(PortfolioRiskSnapshot)
                .filter(PortfolioRiskSnapshot.snapshot_date == snapshot)
                .order_by(PortfolioRiskSnapshot.market.asc())
                .all()
            )
            for r in risks:
                risk_items.append(
                    {
                        "snapshot_date": r.snapshot_date,
                        "market": r.market,
                        "total_signals": int(r.total_signals or 0),
                        "active_signals": int(r.active_signals or 0),
                        "held_signals": int(r.held_signals or 0),
                        "unheld_signals": int(r.unheld_signals or 0),
                        "high_risk_ratio": r.high_risk_ratio,
                        "concentration_top5": r.concentration_top5,
                        "avg_rank_score": r.avg_rank_score,
                        "risk_level": r.risk_level or "medium",
                        "meta": r.meta or {},
                    }
                )

        return {
            "window_days": days,
            "coverage": coverage,
            "constraints": {
                "constrained_top20": int(constrained_count),
            },
            "factor_stats": factor_stats,
            "regimes": regime_items,
            "portfolio_risk": risk_items,
            "by_strategy": by_strategy[:300],
            "by_market": by_market,
            "weight_updates": {
                "window_days": days,
                "changed": int(updates),
            },
            "top_signals": top_signals,
        }
    finally:
        db.close()


def list_market_regime_snapshots(
    *,
    snapshot_date: str = "",
    market: str = "",
    limit: int = 100,
) -> dict:
    db = SessionLocal()
    try:
        q = db.query(MarketRegimeSnapshot)
        snap = (snapshot_date or "").strip()
        if snap:
            q = q.filter(MarketRegimeSnapshot.snapshot_date == snap)
        from src.modules.strategy.opportunity_markets import resolve_opportunity_market_query

        allowed = resolve_opportunity_market_query(market)
        if allowed is None:
            return {"count": 0, "items": []}
        q = q.filter(MarketRegimeSnapshot.market.in_(allowed))
        rows = (
            q.order_by(
                MarketRegimeSnapshot.snapshot_date.desc(),
                MarketRegimeSnapshot.market.asc(),
            )
            .limit(max(1, min(int(limit), 1000)))
            .all()
        )
        items = []
        for r in rows:
            items.append(
                {
                    "id": r.id,
                    "snapshot_date": r.snapshot_date,
                    "market": r.market,
                    "regime": r.regime or "neutral",
                    "regime_label": _regime_label(r.regime or "neutral"),
                    "regime_score": round(float(r.regime_score or 0.0), 4),
                    "confidence": round(float(r.confidence or 0.0), 4),
                    "breadth_up_pct": r.breadth_up_pct,
                    "avg_change_pct": r.avg_change_pct,
                    "volatility_pct": r.volatility_pct,
                    "active_ratio": r.active_ratio,
                    "sample_size": int(r.sample_size or 0),
                    "meta": r.meta or {},
                    "created_at": _iso(r.created_at),
                    "updated_at": _iso(r.updated_at),
                }
            )
        return {"count": len(items), "items": items}
    finally:
        db.close()


def list_portfolio_risk_snapshots(
    *,
    snapshot_date: str = "",
    market: str = "",
    limit: int = 100,
) -> dict:
    db = SessionLocal()
    try:
        q = db.query(PortfolioRiskSnapshot)
        snap = (snapshot_date or "").strip()
        if snap:
            q = q.filter(PortfolioRiskSnapshot.snapshot_date == snap)
        from src.modules.strategy.opportunity_markets import resolve_opportunity_market_query

        allowed = resolve_opportunity_market_query(market)
        if allowed is None:
            return {"count": 0, "items": []}
        q = q.filter(PortfolioRiskSnapshot.market.in_(allowed))
        rows = (
            q.order_by(
                PortfolioRiskSnapshot.snapshot_date.desc(),
                PortfolioRiskSnapshot.market.asc(),
            )
            .limit(max(1, min(int(limit), 1000)))
            .all()
        )
        items = []
        for r in rows:
            items.append(
                {
                    "id": r.id,
                    "snapshot_date": r.snapshot_date,
                    "market": r.market,
                    "total_signals": int(r.total_signals or 0),
                    "active_signals": int(r.active_signals or 0),
                    "held_signals": int(r.held_signals or 0),
                    "unheld_signals": int(r.unheld_signals or 0),
                    "high_risk_ratio": r.high_risk_ratio,
                    "concentration_top5": r.concentration_top5,
                    "avg_rank_score": r.avg_rank_score,
                    "risk_level": r.risk_level or "medium",
                    "meta": r.meta or {},
                    "created_at": _iso(r.created_at),
                    "updated_at": _iso(r.updated_at),
                }
            )
        return {"count": len(items), "items": items}
    finally:
        db.close()


def get_strategy_factor_snapshot(signal_run_id: int) -> dict:
    db = SessionLocal()
    try:
        row = (
            db.query(StrategyFactorSnapshot)
            .filter(StrategyFactorSnapshot.signal_run_id == int(signal_run_id))
            .first()
        )
        if not row:
            return {}
        return {
            "id": row.id,
            "signal_run_id": int(row.signal_run_id),
            "snapshot_date": row.snapshot_date,
            "stock_symbol": row.stock_symbol,
            "stock_market": row.stock_market,
            "strategy_code": row.strategy_code,
            "alpha_score": float(row.alpha_score or 0.0),
            "catalyst_score": float(row.catalyst_score or 0.0),
            "quality_score": float(row.quality_score or 0.0),
            "risk_penalty": float(row.risk_penalty or 0.0),
            "crowd_penalty": float(row.crowd_penalty or 0.0),
            "source_bonus": float(row.source_bonus or 0.0),
            "regime_multiplier": float(row.regime_multiplier or 1.0),
            "final_score": float(row.final_score or 0.0),
            "factor_payload": row.factor_payload or {},
            "created_at": _iso(row.created_at),
            "updated_at": _iso(row.updated_at),
        }
    finally:
        db.close()


def list_strategy_weight_history(
    *,
    strategy_code: str = "",
    market: str = "",
    limit: int = 200,
) -> dict:
    db = SessionLocal()
    try:
        q = db.query(StrategyWeightHistory)
        code = (strategy_code or "").strip()
        if code:
            q = q.filter(StrategyWeightHistory.strategy_code == code)
        mkt = (market or "").strip().upper()
        if mkt:
            q = q.filter(StrategyWeightHistory.market == mkt)
        rows = (
            q.order_by(StrategyWeightHistory.created_at.desc())
            .limit(max(1, min(int(limit), 2000)))
            .all()
        )
        items = []
        for r in rows:
            items.append(
                {
                    "id": r.id,
                    "strategy_code": r.strategy_code,
                    "market": r.market,
                    "regime": r.regime,
                    "old_weight": float(r.old_weight or 1.0),
                    "new_weight": float(r.new_weight or 1.0),
                    "reason": r.reason or "",
                    "window_days": int(r.window_days or 0),
                    "sample_size": int(r.sample_size or 0),
                    "meta": r.meta or {},
                    "created_at": _iso(r.created_at),
                }
            )
        return {"count": len(items), "items": items}
    finally:
        db.close()
