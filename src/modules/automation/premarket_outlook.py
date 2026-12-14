"""Session collection for the mandatory investment-research graph."""
import logging
import time
from datetime import datetime

from src.modules.automation.base import AgentContext
from src.modules.automation.session_research import SessionResearchAgent, collect_batch_context
from src.modules.research.orchestration.reporting import LOW_QUALITY_SCORE_THRESHOLD
from src.platform.observability.log_context import get_log_context

logger = logging.getLogger(__name__)


class PremarketOutlookAgent(SessionResearchAgent):
    name = "premarket_outlook"
    display_name = "盘前分析"
    description = "开盘前结合行情、技术状态和隔夜资讯，独立生成今日交易展望"

    async def collect(self, context: AgentContext) -> dict:
        """采集盘前数据"""
        trace_id = (
            get_log_context().get("trace_id")
            or datetime.now().strftime("%m%d%H%M%S%f")[-10:]
        )
        start_ts = time.monotonic()
        symbols = [s.symbol for s in context.watchlist]
        logger.info(
            "[%s] 盘前分析采集开始: watchlist=%s symbols=%s",
            trace_id,
            len(symbols),
            ",".join(symbols[:12]),
        )

        # 2. 隔夜指数：按自选股涉及的市场取大盘快照（当前仅 A 股有数据源）
        indices = []
        seen_markets = set()
        from src.modules.automation.daily_report import DailyReportAgent

        for s in context.watchlist:
            if s.market in seen_markets:
                continue
            seen_markets.add(s.market)
            try:
                indices.extend(
                    await DailyReportAgent()._fetch_index_for_market(s.market) or []
                )
            except Exception as e:
                logger.warning("[%s] 指数快照获取失败 %s: %s", trace_id, s.market, e)

        # 3/4. SignalPack + 上下文（与盘后复盘共用同一装配）
        packs, context_pack = await collect_batch_context(
            self, context, realtime_hours=18, extended_hours=72, history_days=30, kline_days=120,
        )
        quote_ok = 0
        technical_ok = 0
        news_total = 0
        event_total = 0
        for sym in symbols:
            pack = packs.get(sym)
            if pack and pack.quote:
                quote_ok += 1
            tech = (pack.technical if pack else None) or {}
            if tech and not tech.get("error"):
                technical_ok += 1
            news_total += len((pack.news.items if (pack and pack.news) else []) or [])
            event_total += len((pack.events.items if (pack and pack.events) else []) or [])
        logger.info(
            "[%s] SignalPack完成: total=%s quote_ok=%s technical_ok=%s news_items=%s events=%s",
            trace_id,
            len(symbols),
            quote_ok,
            technical_ok,
            news_total,
            event_total,
        )

        symbol_contexts = context_pack.get("symbols", {}) or {}
        quality_overview = context_pack.get("quality_overview", {}) or {}
        low_quality = []
        for sym, item in symbol_contexts.items():
            score = ((item.get("data_quality") or {}).get("score") or 0)
            if int(score) < LOW_QUALITY_SCORE_THRESHOLD:
                low_quality.append(f"{sym}:{score}")
        logger.info(
            "[%s] 上下文构建完成: symbol_ctx=%s avg=%s min=%s max=%s low_quality=%s",
            trace_id,
            len(symbol_contexts),
            quality_overview.get("avg_score", 0),
            quality_overview.get("min_score", 0),
            quality_overview.get("max_score", 0),
            ",".join(low_quality[:8]) if low_quality else "-",
        )

        # Flatten news for headline section：实时/扩展/历史记忆合并去重，按重要性取头部
        news_items = []
        try:
            merged = []
            seen = set()
            for sym in [s.symbol for s in context.watchlist]:
                ctx = symbol_contexts.get(sym) or {}
                layered = (ctx.get("news") or {})
                candidates = [
                    *(layered.get("realtime") or []),
                    *(layered.get("extended") or []),
                    *(layered.get("history") or []),
                ]
                for it in candidates:
                    key = (it.get("source"), it.get("external_id"), it.get("title"))
                    if key in seen:
                        continue
                    seen.add(key)
                    merged.append(
                        {
                            "source": it.get("source"),
                            "title": it.get("title"),
                            "content": it.get("content") or "",
                            "time": str(it.get("time") or it.get("publish_time") or ""),
                            "symbols": it.get("symbols") or [sym],
                            "importance": it.get("importance") or 0,
                            "url": it.get("url"),
                        }
                    )
            merged.sort(key=lambda it: int(it.get("importance") or 0), reverse=True)
            news_items = merged[:10]
        except Exception as e:
            logger.warning("[%s] 头条新闻组装失败: %s", trace_id, e)
            news_items = []
        logger.info("[%s] 头条新闻组装完成: count=%s", trace_id, len(news_items))
        logger.info(
            "[%s] 盘前分析采集完成: elapsed_ms=%s",
            trace_id,
            int((time.monotonic() - start_ts) * 1000),
        )

        return {
            "indices": indices,
            "signal_packs": packs,
            "symbol_contexts": symbol_contexts,
            "quality_overview": quality_overview,
            "news": news_items,
            "timestamp": datetime.now().isoformat(),
            "run_trace_id": trace_id,
        }
