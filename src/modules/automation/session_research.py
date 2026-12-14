"""One mandatory graph entry for the three session collectors."""
from src.modules.automation.base import BaseAgent


class SessionResearchAgent(BaseAgent):
    def __init__(self, research_graph=None):
        self.research_graph = research_graph

    async def run(self, context):
        from src.modules.research.orchestration.entry import run_research
        return await run_research(self, context)


async def collect_batch_context(agent, context, *, realtime_hours, extended_hours=72,
                                history_days=30, kline_days=120):
    """SignalPack + context assembly shared by the two batch sessions (盘前/盘后).

    两条批量路径此前各自复制同一段装配代码（含相同的 SignalPack 参数），
    收敛到这里后参数口径只有一份，避免一边改了另一边漏改。
    """
    from src.modules.research.context_builder import ContextBuilder
    from src.modules.research.signals import SignalPackBuilder
    builder = SignalPackBuilder()
    sym_list = [(s.symbol, s.market, s.name) for s in context.watchlist]
    packs = await builder.build_for_symbols(
        symbols=sym_list,
        include_news=True,
        news_hours=72,
        portfolio=context.portfolio,
        include_technical=True,
        include_capital_flow=True,
        include_events=True,
        events_days=7,
    )
    context_pack = await ContextBuilder().build_symbol_contexts(
        agent_name=agent.name,
        context=context,
        packs=packs,
        realtime_hours=realtime_hours,
        extended_hours=extended_hours,
        history_days=history_days,
        kline_days=kline_days,
        # 批量会话每天各跑一次：快照必须落库。_research_collect 只是证据编排层
        # 打的「本轮走新管线」标记，不代表跳过持久化。
        persist_snapshot=True,
    )
    return packs, context_pack
