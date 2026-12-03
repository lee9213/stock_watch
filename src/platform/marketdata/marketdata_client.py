"""PanWatch ↔ marketdata 接线:DB 配置端口 + 单例 + flag 门控的报价兼容层。

- DbConfigProvider:把 DataSource 表映射成 marketdata 的 SourceConfig(实现 ConfigProvider 端口)。
- get_market_data():进程级单例(无状态 vendor + 现查 DB 的配置端口)。
- md_quote_rows():新包 MarketData.quotes 转 dict,返回 list[dict](与旧 orchestrator 输出同形)。
- md_news()/md_news_by_keyword():新包 MarketData.news/news_by_keyword 转 host NewsItem。
"""

from __future__ import annotations

import logging
import threading
import time

from marketdata import MarketData, Quote, SourceConfig

logger = logging.getLogger(__name__)


class DbConfigProvider:
    """ConfigProvider 端口实现:从 DataSource 表按 priority 读某类型的启用源。"""

    def _query_rows(self, datatype: str) -> list:
        from src.platform.persistence.database import SessionLocal
        from src.platform.persistence.models import DataSource

        db = SessionLocal()
        try:
            return (
                db.query(DataSource)
                .filter(DataSource.type == datatype, DataSource.enabled == True)  # noqa: E712
                .order_by(DataSource.priority)
                .all()
            )
        finally:
            db.close()

    def sources_for(self, datatype: str, market: str | None) -> list[SourceConfig]:
        rows = self._query_rows(datatype)
        sources = []
        for row in rows:
            # 保留配置的主备链；单个环境的供应商故障应由 Engine 回退，不能永久排除。
            sources.append(
                SourceConfig(
                    vendor=row.provider,
                    priority=row.priority,
                    enabled=True,
                    config=row.config or {},
                    supports_batch=bool(row.supports_batch),
                )
            )
        return sources


_md: MarketData | None = None
_QUOTE_SF_LOCK = threading.Lock()
_QUOTE_INFLIGHT: dict[tuple[str, tuple[str, ...]], threading.Event] = {}
_QUOTE_SHORT_CACHE: dict[tuple[str, str], tuple[float, Quote]] = {}
_QUOTE_SHORT_TTL_S = 3.0


def get_market_data() -> MarketData:
    """进程级单例。vendor 无状态、配置现查 DB,故无需失效钩子。"""
    global _md
    if _md is None:
        _md = MarketData(config=DbConfigProvider())
    return _md


def reset_market_data() -> None:
    """测试或热重载时重置单例并清空行情短缓存。"""
    global _md
    _md = None
    with _QUOTE_SF_LOCK:
        _QUOTE_SHORT_CACHE.clear()


def _fetch_quotes_coalesced(symbols: list[str], market: str) -> list[Quote]:
    """批量报价单飞合并 + 3 秒微缓存，消除首页多接口并发冷启动对同一批标的的重复拉取。"""
    uniq_syms = list(dict.fromkeys(s for s in symbols if s))
    if not uniq_syms:
        return []
    now = time.monotonic()
    hit_map: dict[str, Quote] = {}
    missing: list[str] = []
    with _QUOTE_SF_LOCK:
        for sym in uniq_syms:
            cached = _QUOTE_SHORT_CACHE.get((market, sym))
            if cached and now - cached[0] < _QUOTE_SHORT_TTL_S:
                hit_map[sym] = cached[1]
            else:
                missing.append(sym)
    if not missing:
        return [hit_map[s] for s in uniq_syms if s in hit_map]

    req_key = (market, tuple(sorted(missing)))
    wait_event: threading.Event | None = None
    owner_event: threading.Event | None = None
    with _QUOTE_SF_LOCK:
        wait_event = _QUOTE_INFLIGHT.get(req_key)
        if wait_event is None:
            owner_event = threading.Event()
            _QUOTE_INFLIGHT[req_key] = owner_event

    if wait_event is not None:
        wait_event.wait(timeout=15.0)
        now2 = time.monotonic()
        with _QUOTE_SF_LOCK:
            for sym in missing:
                cached = _QUOTE_SHORT_CACHE.get((market, sym))
                if cached and now2 - cached[0] < _QUOTE_SHORT_TTL_S + 2.0:
                    hit_map[sym] = cached[1]
        still_missing = [s for s in missing if s not in hit_map]
        if not still_missing:
            return [hit_map[s] for s in uniq_syms if s in hit_map]
        fetched = get_market_data().quotes(still_missing, market=market)
        for q in fetched:
            hit_map[q.symbol] = q
        return [hit_map[s] for s in uniq_syms if s in hit_map]

    try:
        fetched = get_market_data().quotes(missing, market=market)
        ts = time.monotonic()
        with _QUOTE_SF_LOCK:
            if len(_QUOTE_SHORT_CACHE) > 2048:
                _QUOTE_SHORT_CACHE.clear()
            for q in fetched:
                _QUOTE_SHORT_CACHE[(market, q.symbol)] = (ts, q)
                hit_map[q.symbol] = q
    finally:
        with _QUOTE_SF_LOCK:
            _QUOTE_INFLIGHT.pop(req_key, None)
        if owner_event is not None:
            owner_event.set()
    return [hit_map[s] for s in uniq_syms if s in hit_map]


def _quote_to_row(q: Quote) -> dict:
    """marketdata.Quote → 旧 orchestrator 同形 dict。"""
    return {
        "symbol": q.symbol,
        "name": q.name,
        "market": q.market,
        "current_price": q.current_price,
        "change_pct": q.change_pct,
        "change_amount": q.change_amount,
        "prev_close": q.prev_close,
        "open_price": q.open_price,
        "high_price": q.high_price,
        "low_price": q.low_price,
        "volume": q.volume,
        "turnover": q.turnover,
        "turnover_rate": q.turnover_rate,
        "volume_ratio": q.volume_ratio,
        "pe_ratio": q.pe_ratio,
        "circulating_market_value": q.circulating_market_value,
        "total_market_value": q.total_market_value,
        "quote_date": q.quote_date.isoformat() if q.quote_date else None,
        "source_timestamp": q.source_timestamp.isoformat() if q.source_timestamp else None,
        "observed_at": q.timestamp.isoformat(),
        "source": q.source,
    }


def md_quote_rows(symbols: list[str], market: str) -> list[dict]:
    """批量报价,返回 list[dict](与旧 orchestrator 输出同形)。

    同步函数;async 调用方用 `await asyncio.to_thread(md_quote_rows, ...)`。
    """
    syms = list(symbols)
    if not syms:
        return []
    quotes = _fetch_quotes_coalesced(syms, market)
    return [_quote_to_row(q) for q in quotes]


def _article_to_newsitem(a):
    """marketdata.NewsArticle → host NewsItem(同名字段直拷)。

    lazy import 避免与 news_collector 的模块级循环引用(news_collector 会
    在模块级 import 本模块的 md_news)。
    """
    from src.platform.marketdata.collectors.news_collector import NewsItem

    return NewsItem(
        source=a.source,
        external_id=a.external_id,
        title=a.title,
        content=a.content,
        publish_time=a.publish_time,
        symbols=a.symbols,
        importance=a.importance,
        url=a.url,
    )


def md_news(
    symbols: list[str], since_hours: int = 2, names: dict[str, str] | None = None
) -> list:
    """聚合新闻(个股新闻 + 公告),返回 list[NewsItem](与旧 NewsCollector.fetch_all 同形)。

    host 侧可以用 datetime.now() 做 since 过滤(包内不允许偷偷调 datetime.now(),
    必须由调用方显式传 now)。

    同步函数;async 调用方用 `await asyncio.to_thread(md_news, ...)`。
    """
    from datetime import datetime, timezone

    # 包内 news vendor 的 publish_time 是 aware(UTC);这里的 now 也必须 aware,
    # 否则 since 过滤会 "can't compare offset-naive and offset-aware datetimes"。
    arts = get_market_data().news(
        list(symbols or []), since_hours=since_hours, names=names,
        now=datetime.now(timezone.utc),
    )
    return [_article_to_newsitem(a) for a in arts]


def md_news_by_keyword(keyword: str) -> list:
    """按关键词(行业/主题词)搜中文新闻,返回 list[NewsItem]。同步。"""
    arts = get_market_data().news_by_keyword(keyword)
    return [_article_to_newsitem(a) for a in arts]


def md_stock_data(symbols: list[str], market: str) -> list:
    """返回 list[StockData](旧 AkshareCollector.get_stock_data 同形)。同步。"""
    from src.platform.marketdata.models import MarketCode, StockData

    syms = list(symbols)
    if not syms:
        return []
    quotes = _fetch_quotes_coalesced(syms, market)
    return [StockData(
        symbol=q.symbol, name=q.name or "", market=MarketCode(q.market),
        current_price=q.current_price or 0.0, change_pct=q.change_pct or 0.0,
        change_amount=q.change_amount or 0.0, volume=q.volume or 0.0,
        turnover=q.turnover or 0.0, open_price=q.open_price or 0.0,
        high_price=q.high_price or 0.0, low_price=q.low_price or 0.0,
        prev_close=q.prev_close or 0.0) for q in quotes]
