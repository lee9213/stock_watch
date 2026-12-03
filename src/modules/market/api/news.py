"""新闻 API - 基于数据源配置"""
import logging
import time

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy.orm import Session

from src.modules.market import news_flow
from src.modules.market.news_digest_job import (
    acquire_refresh_lock,
    build_news_digest,
    digest_payload,
    release_refresh_lock,
)
from src.modules.market.news_store import recent_digests
from src.platform.marketdata.collectors.market_http import TTLCache
from src.platform.marketdata.collectors.news_collector import NewsCollector, NewsItem
from src.platform.persistence.database import get_db
from src.platform.persistence.models import Stock
from src.web.datetime import as_utc

router = APIRouter()
logger = logging.getLogger(__name__)
_NEWS_LIST_CACHE = TTLCache(default_ttl_sec=90.0, max_size=64)

# 来源显示名称
SOURCE_LABELS = {
    "xueqiu": "雪球",
    "eastmoney_news": "东财资讯",
    "eastmoney": "东财公告",
}


class NewsItemResponse(BaseModel):
    source: str
    source_label: str
    external_id: str
    title: str
    content: str
    publish_time: str
    symbols: list[str]
    importance: int
    url: str = ""


@router.get("", response_model=list[NewsItemResponse])
async def get_news(
    symbols: str = Query(default="", description="股票代码，逗号分隔"),
    names: str = Query(default="", description="股票名称，逗号分隔（优先使用，比 symbols 更稳定）"),
    hours: int = Query(default=168, ge=1, le=720, description="时间范围（小时，默认7天）"),
    limit: int = Query(default=50, ge=1, le=200, description="返回数量"),
    filter_related: bool = Query(default=True, description="只显示相关新闻"),
    source: str = Query(default="", description="来源过滤，逗号分隔：xueqiu/eastmoney_news/eastmoney"),
    db: Session = Depends(get_db),
):
    """
    获取新闻列表（基于数据源配置）

    - symbols: 股票代码过滤，逗号分隔，空则获取所有自选股相关新闻
    - names: 股票名称过滤，逗号分隔（前端直接传递名称，更稳定）
    - hours: 时间范围
    - limit: 返回数量限制
    - filter_related: 是否只显示与自选股相关的新闻
    """
    # 获取所有自选股（用于匹配）
    all_stocks = db.query(Stock).all()
    stock_map = {s.symbol: s.name for s in all_stocks}
    name_to_symbol = {s.name: s.symbol for s in all_stocks}

    # 解析股票 - 优先使用 names 参数
    if names:
        # 前端直接传递股票名称
        name_list = [n.strip() for n in names.split(",") if n.strip()]
        # 转换为 symbol 列表（用于匹配和返回）
        symbol_list = [name_to_symbol.get(n) for n in name_list if name_to_symbol.get(n)]
        # 直接使用传入的名称构建 symbol_names
        passed_symbol_names = {name_to_symbol.get(n, ""): n for n in name_list if name_to_symbol.get(n)}
    elif symbols:
        symbol_list = [s.strip() for s in symbols.split(",") if s.strip()]
        passed_symbol_names = {s: stock_map.get(s, s) for s in symbol_list}
    else:
        symbol_list = list(stock_map.keys())
        passed_symbol_names = stock_map

    if not symbol_list:
        return []

    source_filters = {s.strip() for s in source.split(",") if s.strip()} if source else set()

    cache_key = "|".join(
        [
            ",".join(sorted(set(symbol_list))),
            str(hours),
            str(limit),
            "1" if filter_related else "0",
            ",".join(sorted(source_filters)),
        ]
    )
    cached_items = _NEWS_LIST_CACHE.get(cache_key)
    if cached_items is not None:
        return cached_items

    # 构建匹配关键词（股票代码 + 股票名称）
    keywords = set(symbol_list)
    for sym in symbol_list:
        if sym in stock_map:
            keywords.add(stock_map[sym])

    # 基于数据源配置构建采集器，直接传递股票名称映射避免重复查库
    collector = NewsCollector.from_database()
    news_items = await collector.fetch_all(
        symbols=symbol_list,
        since_hours=hours,
        symbol_names=passed_symbol_names,  # 直接传递已有的股票名称映射
    )

    symbol_set = set(symbol_list)
    target_stocks = [(sym, stock_map[sym]) for sym in symbol_set if sym in stock_map]

    def is_related(item: NewsItem) -> bool:
        """判断新闻是否与自选股相关"""
        # 公告类天然与股票相关
        if item.source == "eastmoney":
            return True
        # 已标记相关股票
        if item.symbols and any(s in symbol_set for s in item.symbols):
            return True
        # 标题或内容包含关键词
        text = item.title + (item.content or "")
        return any(kw in text for kw in keywords)

    result = []
    for item in news_items:
        if source_filters and item.source not in source_filters:
            continue
        # 过滤不相关的新闻
        if filter_related and not is_related(item):
            continue

        # 标记匹配的股票
        text = item.title + (item.content or "")
        matched_symbols = [
            sym for sym, name in target_stocks
            if sym in text or name in text
        ]

        result.append(NewsItemResponse(
            source=item.source,
            source_label=SOURCE_LABELS.get(item.source, item.source),
            external_id=item.external_id,
            title=item.title,
            content=item.content,
            publish_time=as_utc(item.publish_time).isoformat(),
            symbols=matched_symbols or item.symbols,
            importance=item.importance,
            url=item.url,
        ))

        if len(result) >= limit:
            break

    if result:
        _NEWS_LIST_CACHE.set(cache_key, result)
    return result


@router.get("/sources")
def get_news_sources(db: Session = Depends(get_db)):
    """事件驱动新闻源及其开关/顺序（与数据源管理页同一份配置）。

    顺序即入库顺序：priority 越小越先入库，同一事件被多源报到时先入库的留下。
    """
    from src.modules.market.news_sources import source_summary

    return source_summary(db)


@router.get("/flow/topics")
def get_news_flow_topics(db: Session = Depends(get_db)):
    """事件驱动页左侧话题：固定列表 + 近 24 小时高频标签。"""
    return {"items": news_flow.topic_items(db)}


@router.get("/flow/digest")
def get_news_flow_digest(db: Session = Depends(get_db)):
    """事件驱动页顶部速览：读库中最新一条小时级 LLM 快照。"""
    return digest_payload(db)


@router.get("/flow/digest/history")
def get_news_flow_digest_history(
    limit: int = Query(24, ge=1, le=200),
    db: Session = Depends(get_db),
):
    return recent_digests(db, limit=limit)


@router.post("/flow/digest/refresh")
async def refresh_news_flow_digest(db: Session = Depends(get_db)):
    """手动立即生成一条速览（消耗默认模型额度，2 分钟冷却）。"""
    waiting = acquire_refresh_lock()
    if waiting is not None:
        raise HTTPException(
            status_code=429,
            detail=f"刷新过于频繁，请 {waiting} 秒后再试",
            headers={"Retry-After": str(waiting)},
        )
    started = time.monotonic()
    logger.info("事件驱动速览开始手动刷新")
    try:
        saved = await build_news_digest(trigger_type="manual", force=True)
    except Exception:
        release_refresh_lock()
        logger.exception("事件驱动速览刷新异常")
        raise HTTPException(status_code=500, detail="生成失败，请查看服务日志")
    if not saved:
        release_refresh_lock()
        logger.warning("事件驱动速览刷新未产出结果，耗时 %.1fs", time.monotonic() - started)
        raise HTTPException(status_code=503, detail="暂时没有足够的新新闻可供总结，请稍后再试")
    logger.info("事件驱动速览刷新完成，耗时 %.1fs", time.monotonic() - started)
    payload = digest_payload(db)
    payload["digest"] = saved
    return payload


@router.post("/flow/ingest")
async def ingest_news_flow_now():
    """手动立即采集三源快讯，新入库条目直接送分析队列（60 秒冷却）。"""
    from src.modules.market.news_flow_scheduler import get_active_scheduler

    sched = get_active_scheduler()
    if sched is None:
        raise HTTPException(status_code=503, detail="事件驱动调度器未启动")
    result = await sched.ingest_now()
    status = result.get("status")
    if status == "cooldown":
        waiting = int(result.get("retry_after") or 1)
        raise HTTPException(
            status_code=429,
            detail=f"采集过于频繁，请 {waiting} 秒后再试",
            headers={"Retry-After": str(waiting)},
        )
    if status == "busy":
        raise HTTPException(status_code=409, detail="正在采集中，请稍后刷新")
    if status == "failed":
        raise HTTPException(status_code=502, detail="采集失败，请查看服务日志")
    return result


@router.get("/flow/status")
def get_news_flow_status():
    """事件驱动运行状态：队列积压 / 待分析存量 / worker 数。"""
    from src.modules.market.news_flow_scheduler import get_active_scheduler

    sched = get_active_scheduler()
    if sched is None:
        return {"running": False}
    return {"running": True, **sched.stats()}


@router.get("/flow")
def get_news_flow(
    keyword: str = Query("", description="在摘要中匹配话题词；空或「全部新闻」不过滤"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db),
):
    """市场新闻分页，供事件驱动页使用。"""
    return news_flow.search_news_flow(keyword=keyword, page=page, page_size=page_size, db=db)
