from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

from src.platform.marketdata.collectors.kline_collector import KlineCollector
from src.platform.marketdata.collectors.news_collector import NewsCollector, NewsItem
from src.platform.marketdata.marketdata_client import md_stock_data
from src.platform.marketdata.models import MarketCode
from src.platform.marketdata.models import StockData


logger = logging.getLogger(__name__)

_SUPPORTED_QUOTE_PROVIDERS = frozenset({"tencent", "eastmoney", "ths"})
_SUPPORTED_KLINE_PROVIDERS = frozenset({"ths", "baidu", "tencent", "eastmoney"})
_SUPPORTED_CAPITAL_FLOW_PROVIDERS = frozenset({"sina", "eastmoney"})
_SIGNAL_PACK_CONCURRENCY = 4

# DataSource 优先级策略短缓存：盘中单只监测一轮 9 股 × 4 源避免 36 次重复建连查库；
# 数据源 CRUD 接口修改后主动调用 invalidate_source_policy_cache() 即刻生效。
_SOURCE_POLICY_TTL_SEC = 30.0
_SOURCE_POLICY_LOCK = threading.Lock()
_SOURCE_POLICY_CACHE: dict[str, tuple[float, list[tuple[str, dict]], bool]] = {}

# 进程级短 TTL 缓存：盘中每 5 分钟一轮都会重建 builder，实例缓存起不到跨轮作用，
# 新闻/公告/技术指标会被全量重抓。价格保持每轮实时，这里只缓存慢变数据。
# 各 TTL 可用环境变量覆盖（秒，<=0 关闭该域缓存）；盘中节奏默认值已按轮询周期调优。
def _ttl_from_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        return max(0.0, float(raw))
    except ValueError:
        return default


_RUN_CACHE_TTL_SEC = {
    "technical": _ttl_from_env("SIGNAL_PACK_TECHNICAL_TTL_SEC", 300.0),
    "news": _ttl_from_env("SIGNAL_PACK_NEWS_TTL_SEC", 180.0),
    "events": _ttl_from_env("SIGNAL_PACK_EVENTS_TTL_SEC", 600.0),
    "capital_flow": _ttl_from_env("SIGNAL_PACK_FLOW_TTL_SEC", 180.0),
}
_RUN_CACHE_LOCK = threading.Lock()
_RUN_CACHE: dict[tuple[str, tuple], tuple[float, object]] = {}


def _cache_get(kind: str, key: tuple):
    with _RUN_CACHE_LOCK:
        entry = _RUN_CACHE.get((kind, key))
        if entry is None:
            return False, None
        if entry[0] <= time.monotonic():
            _RUN_CACHE.pop((kind, key), None)
            return False, None
        return True, entry[1]


def _cache_set(kind: str, key: tuple, value: object) -> None:
    ttl = _RUN_CACHE_TTL_SEC.get(kind, 0.0)
    if ttl <= 0:
        return
    with _RUN_CACHE_LOCK:
        _RUN_CACHE[(kind, key)] = (time.monotonic() + ttl, value)


def invalidate_signal_pack_caches() -> None:
    """清空跨轮共享缓存（数据源配置变化或测试隔离时调用）。"""
    with _RUN_CACHE_LOCK:
        _RUN_CACHE.clear()


def invalidate_source_policy_cache() -> None:
    """清空 SignalPack 数据源策略缓存。"""
    with _SOURCE_POLICY_LOCK:
        _SOURCE_POLICY_CACHE.clear()
    invalidate_signal_pack_caches()


@dataclass(frozen=True)
class PositionSnapshot:
    has_position: bool
    accounts: list[dict] = field(default_factory=list)
    aggregated: dict | None = None


@dataclass(frozen=True)
class NewsSnapshot:
    hours: int
    items: list[dict] = field(default_factory=list)


@dataclass(frozen=True)
class EventsSnapshot:
    days: int
    items: list[dict] = field(default_factory=list)


@dataclass(frozen=True)
class SignalPack:
    symbol: str
    name: str
    market: MarketCode
    computed_at: str
    quote: StockData | None = None
    technical: dict | None = None  # kline_summary
    position: PositionSnapshot | None = None
    news: NewsSnapshot | None = None
    capital_flow: dict | None = None
    events: EventsSnapshot | None = None
    sources: dict[str, str] = field(default_factory=dict)
    missing: list[str] = field(default_factory=list)


class SignalPackBuilder:
    """Build structured inputs for agents.

    This is an in-memory per-run cache to reduce repeated network calls.
    """

    def __init__(self):
        self._quote_cache: dict[tuple[MarketCode, str], StockData | None] = {}
        self._quote_source_cache: dict[tuple[MarketCode, str], str] = {}
        self._tech_cache: dict[tuple[MarketCode, str], dict] = {}
        self._tech_source_cache: dict[tuple[MarketCode, str], str] = {}
        self._news_cache: dict[tuple[str, int], list[NewsItem]] = {}
        self._flow_cache: dict[tuple[MarketCode, str], dict] = {}
        self._flow_source_cache: dict[tuple[MarketCode, str], str] = {}
        self._events_cache: dict[tuple[str, int], list[dict]] = {}
        self._events_source_cache: dict[tuple[str, int], str] = {}

    @staticmethod
    def _source_policy(
        source_type: str, *, default_providers: list[str]
    ) -> tuple[list[tuple[str, dict]], bool]:
        """Return (providers, disabled).

        - If DB has no sources of this type: use defaults.
        - If DB has sources but all are disabled: disabled=True.
        - If some enabled: return them ordered by priority.
        """
        now = time.monotonic()
        with _SOURCE_POLICY_LOCK:
            cached = _SOURCE_POLICY_CACHE.get(source_type)
            if cached is not None and cached[0] > now:
                return [(p, dict(cfg)) for p, cfg in cached[1]], cached[2]

        try:
            from src.platform.persistence.database import SessionLocal
            from src.platform.persistence.models import DataSource

            db = SessionLocal()
            try:
                total = (
                    db.query(DataSource.id)
                    .filter(DataSource.type == source_type)
                    .count()
                )
                if total == 0:
                    result = ([(p, {}) for p in default_providers], False)
                else:
                    enabled = (
                        db.query(DataSource)
                        .filter(DataSource.type == source_type, DataSource.enabled == True)
                        .order_by(DataSource.priority)
                        .all()
                    )
                    if not enabled:
                        result = ([], True)
                    else:
                        result = (
                            [
                                ((r.provider or "").strip(), dict(r.config or {}))
                                for r in enabled
                                if (r.provider or "").strip()
                            ],
                            False,
                        )
            finally:
                db.close()
        except Exception:
            return [(p, {}) for p in default_providers], False

        with _SOURCE_POLICY_LOCK:
            _SOURCE_POLICY_CACHE[source_type] = (
                time.monotonic() + _SOURCE_POLICY_TTL_SEC,
                [(p, dict(cfg)) for p, cfg in result[0]],
                result[1],
            )
        return result

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    async def build_for_symbols(
        self,
        *,
        symbols: list[tuple[str, MarketCode, str]],
        include_news: bool,
        news_hours: int,
        portfolio,
        include_technical: bool = True,
        include_capital_flow: bool = False,
        include_events: bool = False,
        events_days: int = 7,
    ) -> dict[str, SignalPack]:
        """Build packs for multiple symbols.

        Args:
            symbols: list of (symbol, market, name)
            include_news: whether to include news snapshot
            news_hours: window for news
            portfolio: AgentContext.portfolio
            include_capital_flow: whether to include CN capital flow snapshot
            include_events: whether to include event snapshot
            events_days: lookback window in days
        """

        computed_at = self._now_iso()
        symbol_set = {s for s, _, _ in symbols}

        quote_providers, quote_disabled = self._source_policy(
            "quote", default_providers=["tencent"]
        )
        kline_providers, kline_disabled = self._source_policy(
            "kline", default_providers=["tencent"]
        )
        flow_providers, flow_disabled = self._source_policy(
            "capital_flow", default_providers=["eastmoney"]
        )

        events_providers, events_disabled = self._source_policy(
            "events", default_providers=["eastmoney"]
        )

        # 1) Quotes (batch per market)
        by_market: dict[MarketCode, list[tuple[str, str]]] = {}
        for sym, market, name in symbols:
            by_market.setdefault(market, []).append((sym, name))

        quote_map: dict[str, StockData | None] = {}
        for market, items in by_market.items():
            missing = [s for s, _ in items if (market, s) not in self._quote_cache]
            if missing:
                if quote_disabled:
                    for sym in missing:
                        self._quote_cache[(market, sym)] = None
                        self._quote_source_cache[(market, sym)] = "disabled"
                else:
                    supported = [
                        p for p, _ in quote_providers if p in _SUPPORTED_QUOTE_PROVIDERS
                    ]
                    remaining = set(missing)
                    if supported:
                        try:
                            stocks = await asyncio.to_thread(
                                md_stock_data, sorted(remaining), market.value
                            )
                            got = {s.symbol: s for s in stocks}
                            for sym in list(remaining):
                                sd = got.get(sym)
                                if not sd:
                                    continue
                                self._quote_cache[(market, sym)] = sd
                                self._quote_source_cache[(market, sym)] = (
                                    getattr(sd, "source", "") or supported[0]
                                )
                                remaining.discard(sym)
                        except Exception as e:
                            logger.warning(
                                f"SignalPack quotes 采集失败({market.value}): {e}"
                            )
                    else:
                        logger.info(
                            "SignalPack quote 无可用支持 provider（配置=%s），跳过",
                            [p for p, _ in quote_providers],
                        )

                    for sym in remaining:
                        self._quote_cache[(market, sym)] = None
                        self._quote_source_cache.setdefault(
                            (market, sym), "unavailable"
                        )

            for sym, _ in items:
                quote_map[sym] = self._quote_cache.get((market, sym))
                if (
                    quote_map[sym] is not None
                    and (market, sym) not in self._quote_source_cache
                ):
                    self._quote_source_cache[(market, sym)] = "cache"

        # 2) Technical（多只股票并发拉取，底层 KlineCollector 自动按 DB 优先级多源故障转移）
        tech_map: dict[str, dict | None] = {}
        if include_technical:
            supported_kline = [
                p for p, _ in kline_providers if p in _SUPPORTED_KLINE_PROVIDERS
            ]
            to_fetch_tech: list[tuple[str, MarketCode]] = []
            for sym, market, _ in symbols:
                key = (market, sym)
                if key not in self._tech_cache:
                    hit, cached = _cache_get("technical", key)
                    if hit:
                        self._tech_cache[key] = dict(cached[0]) if isinstance(cached[0], dict) else cached[0]
                        self._tech_source_cache[key] = cached[1]
                if key not in self._tech_cache:
                    if kline_disabled:
                        self._tech_cache[key] = {"error": "K线数据源已禁用"}
                        self._tech_source_cache[key] = "disabled"
                    elif not supported_kline:
                        self._tech_cache[key] = {"error": "无可用K线数据源"}
                        self._tech_source_cache[key] = "unavailable"
                    else:
                        to_fetch_tech.append((sym, market))

            if to_fetch_tech:
                sem = asyncio.Semaphore(_SIGNAL_PACK_CONCURRENCY)

                async def _fetch_one_tech(sym: str, market: MarketCode) -> None:
                    key = (market, sym)
                    async with sem:
                        try:
                            collector = KlineCollector(market)
                            self._tech_cache[key] = await asyncio.to_thread(
                                collector.get_kline_summary, sym
                            )
                            self._tech_source_cache[key] = supported_kline[0]
                            _cache_set("technical", key, (dict(self._tech_cache[key]), supported_kline[0]))
                        except Exception as e:
                            self._tech_cache[key] = {"error": str(e) or "获取K线失败"}
                            self._tech_source_cache.setdefault(key, "unavailable")

                await asyncio.gather(
                    *(_fetch_one_tech(sym, market) for sym, market in to_fetch_tech)
                )

            for sym, market, _ in symbols:
                key = (market, sym)
                tech_map[sym] = self._tech_cache[key]
                if key in self._tech_cache and key not in self._tech_source_cache:
                    self._tech_source_cache[key] = "cache"

        # 3) News
        news_by_symbol: dict[str, list[dict]] = {}
        if include_news:
            key = (
                ",".join(sorted(symbol_set)),
                int(news_hours),
            )
            if key not in self._news_cache:
                hit, cached = _cache_get("news", key)
                if hit:
                    self._news_cache[key] = cached
                else:
                    try:
                        collector = NewsCollector.from_database()
                        all_news = await collector.fetch_all(
                            symbols=sorted(symbol_set),
                            since_hours=news_hours,
                        )
                        self._news_cache[key] = all_news
                        _cache_set("news", key, all_news)
                    except Exception as e:
                        logger.warning(f"SignalPack news 采集失败: {e}")
                        self._news_cache[key] = []

            for it in self._news_cache[key]:
                # attach to each symbol
                for sym in it.symbols or []:
                    if sym not in symbol_set:
                        continue
                    news_by_symbol.setdefault(sym, []).append(
                        {
                            "source": it.source,
                            "external_id": it.external_id,
                            "title": it.title,
                            "time": it.publish_time.strftime("%Y-%m-%d %H:%M"),
                            "importance": it.importance,
                            "url": it.url,
                        }
                    )

        # 4) Capital flow (CN only)
        flow_map: dict[str, dict] = {}
        if include_capital_flow:
            cn_symbols = [sym for sym, market, _ in symbols if market == MarketCode.CN]
            if cn_symbols:
                if flow_disabled:
                    for sym in cn_symbols:
                        key = (MarketCode.CN, sym)
                        self._flow_cache[key] = {"error": "资金流向数据源已禁用"}
                        self._flow_source_cache[key] = "disabled"
                        flow_map[sym] = self._flow_cache[key]
                else:
                    supported_flow = [
                        p for p, _ in flow_providers if p in _SUPPORTED_CAPITAL_FLOW_PROVIDERS
                    ]
                    try:
                        from src.platform.marketdata.collectors.capital_flow_collector import (
                            CapitalFlowCollector,
                        )

                        collector = CapitalFlowCollector(MarketCode.CN)
                        to_fetch_flow: list[str] = []
                        for sym in cn_symbols:
                            key = (MarketCode.CN, sym)
                            if key not in self._flow_cache:
                                hit, cached = _cache_get("capital_flow", key)
                                if hit:
                                    self._flow_cache[key] = cached[0]
                                    self._flow_source_cache[key] = cached[1]
                            if key not in self._flow_cache:
                                if not supported_flow:
                                    self._flow_cache[key] = {"error": "无可用资金流向数据源"}
                                    self._flow_source_cache[key] = "unavailable"
                                else:
                                    to_fetch_flow.append(sym)

                        if to_fetch_flow:
                            sem = asyncio.Semaphore(_SIGNAL_PACK_CONCURRENCY)

                            async def _fetch_one_flow(sym: str) -> None:
                                key = (MarketCode.CN, sym)
                                async with sem:
                                    try:
                                        self._flow_cache[key] = await asyncio.to_thread(
                                            collector.get_capital_flow_summary, sym
                                        )
                                        self._flow_source_cache[key] = supported_flow[0]
                                        _cache_set("capital_flow", key, (self._flow_cache[key], supported_flow[0]))
                                    except Exception as e:
                                        self._flow_cache[key] = {
                                            "error": str(e) or "获取资金流向失败"
                                        }
                                        self._flow_source_cache.setdefault(
                                            key, "unavailable"
                                        )

                            await asyncio.gather(
                                *(_fetch_one_flow(sym) for sym in to_fetch_flow)
                            )

                        for sym in cn_symbols:
                            key = (MarketCode.CN, sym)
                            flow_map[sym] = self._flow_cache[key]
                            if key not in self._flow_source_cache:
                                self._flow_source_cache[key] = "cache"
                    except Exception as e:
                        logger.warning(f"SignalPack capital_flow 采集失败: {e}")

        # 5) Events
        events_by_symbol: dict[str, list[dict]] = {}
        events_key = (",".join(sorted(symbol_set)), int(events_days))
        if include_events:
            if events_key not in self._events_cache:
                hit, cached = _cache_get("events", events_key)
                if hit:
                    self._events_cache[events_key] = cached[0]
                    self._events_source_cache[events_key] = cached[1]
            if events_key not in self._events_cache:
                if events_disabled:
                    self._events_cache[events_key] = []
                    self._events_source_cache[events_key] = "disabled"
                else:
                    last_err = None
                    used_provider = ""
                    for provider, cfg in events_providers:
                        if provider != "eastmoney":
                            logger.info(
                                f"SignalPack events 未支持 provider={provider}，跳过"
                            )
                            continue
                        try:
                            from src.platform.marketdata.collectors.events_collector import EventsCollector

                            collector = EventsCollector.from_database()
                            items = await collector.fetch_all(
                                symbols=sorted(symbol_set),
                                since_days=int(events_days),
                            )

                            packed: list[dict] = []
                            for it in items:
                                packed.append(
                                    {
                                        "source": it.source,
                                        "external_id": it.external_id,
                                        "event_type": it.event_type,
                                        "title": it.title,
                                        "time": it.publish_time.strftime(
                                            "%Y-%m-%d %H:%M"
                                        ),
                                        "importance": it.importance,
                                        "url": it.url,
                                        "symbols": it.symbols,
                                    }
                                )

                            self._events_cache[events_key] = packed
                            used_provider = provider
                            self._events_source_cache[events_key] = used_provider
                            last_err = None
                            break
                        except Exception as e:
                            last_err = e
                            continue

                    if events_key not in self._events_cache:
                        logger.warning(f"SignalPack events 采集失败: {last_err}")
                        self._events_cache[events_key] = []
                        self._events_source_cache[events_key] = "unavailable"

                if self._events_source_cache.get(events_key) != "unavailable":
                    _cache_set(
                        "events",
                        events_key,
                        (self._events_cache[events_key], self._events_source_cache.get(events_key, "unavailable")),
                    )

            for it in self._events_cache.get(events_key, []):
                for sym in it.get("symbols") or []:
                    if sym not in symbol_set:
                        continue
                    events_by_symbol.setdefault(sym, []).append(it)

        # 6) Position
        packs: dict[str, SignalPack] = {}
        for sym, market, name in symbols:
            pos_list = []
            try:
                pos_list = portfolio.get_positions_for_stock(sym)
            except Exception:
                pos_list = []

            accounts = []
            for p in pos_list:
                try:
                    accounts.append(
                        {
                            "account_name": getattr(p, "account_name", ""),
                            "cost_price": getattr(p, "cost_price", None),
                            "quantity": getattr(p, "quantity", None),
                            "trading_style": getattr(p, "trading_style", ""),
                        }
                    )
                except Exception:
                    continue

            aggregated = None
            try:
                aggregated = portfolio.get_aggregated_position(sym)
            except Exception:
                aggregated = None

            missing: list[str] = []
            if quote_map.get(sym) is None:
                missing.append("quote")
            if include_technical:
                tech = tech_map.get(sym) or {}
                if not tech or tech.get("error"):
                    missing.append("kline")
            if include_news:
                if not news_by_symbol.get(sym):
                    missing.append("news")
            if include_events:
                if not events_by_symbol.get(sym):
                    missing.append("events")
            if include_capital_flow and market == MarketCode.CN:
                flow = flow_map.get(sym) or {}
                if not flow or flow.get("error"):
                    missing.append("capital_flow")

            packs[sym] = SignalPack(
                symbol=sym,
                name=name,
                market=market,
                computed_at=computed_at,
                quote=quote_map.get(sym),
                technical=tech_map.get(sym) if include_technical else None,
                position=PositionSnapshot(
                    has_position=bool(pos_list),
                    accounts=accounts,
                    aggregated=aggregated,
                ),
                news=NewsSnapshot(
                    hours=news_hours, items=news_by_symbol.get(sym, [])[:5]
                )
                if include_news
                else None,
                capital_flow=flow_map.get(sym)
                if (include_capital_flow and market == MarketCode.CN)
                else None,
                events=EventsSnapshot(
                    days=int(events_days), items=events_by_symbol.get(sym, [])[:5]
                )
                if include_events
                else None,
                sources={
                    "quote": self._quote_source_cache.get((market, sym), "unknown"),
                    "kline": self._tech_source_cache.get((market, sym), "unknown")
                    if include_technical
                    else "skipped",
                    "news": "db" if include_news else "skipped",
                    "capital_flow": self._flow_source_cache.get(
                        (MarketCode.CN, sym), "unknown"
                    )
                    if (include_capital_flow and market == MarketCode.CN)
                    else "skipped",
                    "events": self._events_source_cache.get(events_key, "unknown")
                    if include_events
                    else "skipped",
                },
                missing=missing,
            )

        return packs
