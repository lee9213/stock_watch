"""采集预过滤：明显非市快讯直接不入库，避免无效 LLM。"""

from __future__ import annotations

import re

from src.modules.market.news_store import merge_stocks
from src.modules.market.stock_names import mentions_listed_company

# ---- 基础交易信号 ----
_TRADING_TOKENS = (
    "股票", "股价", "持股", "个股", "股市", "概念股",
    "公告", "财报", "季报", "年报", "业绩预告", "业绩快报",
    "回购", "增持", "减持", "增减持计划",
    "板块", "板块异动",
    "上市", "退市", "ipo", "次新股",
    "研报", "中标", "订单", "合同", "签约",
    "业绩", "净利", "净利润", "营收", "扣非", "盈利", "亏损",
    "分红", "派息", "配股", "可转债", "定增",
    "北向", "北上", "资金流向", "成交额", "成交量",
    "涨停", "跌停", "炸板", "天地板",
    "etf", "场内基金",
)

# ---- 金融市场 ----
_FINANCIAL_TOKENS = (
    "央行", "证监会", "银保监", "金融监管",
    "降息", "加息", "降准", "货币政策", "mlf", "lpr",
    "期货", "期权", "债券", "国债", "汇率",
    "原油", "黄金", "有色", "铜", "铝", "锂", "钴",
    "券商", "基金", "险资", "信托",
    "外储", "外汇", "资本市场", "互换便利", "vix", "恐慌指数",
)

# ---- 产业主题（与 FIXED_TOPICS / POLICY_FOCUS_HINTS 对齐）----
_SECTOR_TOKENS = (
    # 科技硬件
    "半导体", "芯片", "存储芯片", "gpu", "ai芯片", "晶圆", "光刻", "封测",
    "pcb", "覆铜板", "cpo", "光电共封装", "光模块",
    "存储", "nand", "dram", "hbm", "面板", "消费电子", "服务器", "数据中心",
    # 机器人 / AI
    "机器人", "人形机器人", "具身智能", "工业机器人",
    "人工智能", "大模型", "算力", "智算中心",
    # 创新药
    "创新药", "新药", "临床试验", "glp-1", "生物制药",
    "医药", "医疗器械", "疫苗", "集采", "医保", "中药", "制药",
    # 新兴产业
    "商业航天", "航天", "卫星发射", "卫星互联网",
    "低空经济", "6g", "卫星通信",
    "氢能", "核聚变", "脑机接口", "生物制造",
    # 高端制造
    "工业母机", "高端仪器", "基础软件",
    # 消费 / 传媒
    "白酒", "零售", "免税", "旅游", "餐饮", "医美",
    "传媒", "游戏", "影视", "教育",
    # 汽车 / 机械
    "汽车", "整车", "零部件", "轮胎", "新能源车", "工程机械", "重卡",
)

# ---- 大宗 / 周期 / 能源 ----
# 这一组补的是「宏观措辞里不带'股票/股价'字样，但产业链直接对应 A 股板块」的
# 关键词。实测财联社「山西煤炭有序复产增产保供」「核安全局颁发核能项目建造
# 许可证」这类纯产业政策原文一个市场词都不命中，被 market_only 闸门整条丢掉，
# 属于**漏采**而非降噪（见 2026-11-03 的源侧抽样：cls 丢 44%、sina 30%、
# 东财 24%，其中约三成是这类产业政策）。
_COMMODITY_TOKENS = (
    # 能源
    "煤炭", "煤价", "煤矿", "动力煤", "焦煤", "电力", "电价", "电网", "特高压",
    "核电", "核能", "核电站", "光伏", "风电", "储能", "锂电", "新能源",
    "天然气", "石油", "油气", "油价", "油轮", "炼化", "燃气",
    # 金属 / 材料
    # 单字金属名（锡/锌/镍/磷）极易被地名与化学品误命中（「无锡」含「锡」），
    # 一律用带语境的二字词，避免闸门被无关文本穿透。
    "稀土", "钨", "锑", "沪锡", "锡价", "沪镍", "镍价", "沪锌", "锌价",
    "磷矿", "磷肥", "磷化工", "硅料", "硅片",
    "钢铁", "钢材", "水泥", "玻璃", "化工", "化纤", "农药", "化肥", "造纸",
    # 农产品
    "农业", "农产品", "大豆", "玉米", "小麦", "白糖", "原糖", "食糖",
    "生猪", "猪价", "猪肉", "养殖", "种业",
    # 金融 / 地产
    "银行", "保险", "地产", "房地产", "楼市", "房贷",
    # 交运 / 军工
    "军工", "国防", "船舶", "航运", "港口", "航空", "机场", "物流", "快递",
)

# ---- 海外映射：海外龙头与关键技术词 ----
# 这些主体/技术没有 A 股代码，但对 A 股板块有明确传导（光模块、存储、算力、
# 果链、特斯拉链）。此前「英特尔美股盘前涨超 3%」「NAND 供需紧张」全被丢弃。
_OVERSEAS_TOKENS = (
    "英伟达", "苹果", "特斯拉", "台积电", "海力士", "美光", "英特尔",
    "高通", "博通", "三星", "微软", "亚马逊",
    "美联储", "美债", "美元指数", "关税", "制裁", "出口管制", "贸易战", "地缘",
)

# ---- 政策信号 ----
# 不收裸「规划」：城市轨道/国土空间/村庄「建设规划」这类市政文本全是噪声，
# 只有五年规划、产业/发展规划才对应可交易方向。
_POLICY_TOKENS = (
    "十五五", "十四五", "五年规划", "产业规划", "发展规划", "补贴", "专项", "试点",
    "发改委", "工信部", "财政部",
    "政策研究室",
)

MARKET_TOKENS = (
    _TRADING_TOKENS
    + _FINANCIAL_TOKENS
    + _SECTOR_TOKENS
    + _COMMODITY_TOKENS
    + _OVERSEAS_TOKENS
    + _POLICY_TOKENS
)

# 仅在没有市场信号时才丢弃。
NOISE_TOKENS = (
    "足球", "篮球", "世界杯", "欧冠", "nba",
    "联赛", "英超", "西甲", "意甲",
    "进球", "传球", "射门",
    "教练", "球员",
    "演唱会", "综艺", "综艺节目", "选秀",
    "影帝", "影后", "绯闻", "出轨",
    "天气预报", "暴雨预警", "台风路径",
    "故意杀人", "交通事故", "火灾现场",
    # 党建 / 政治宣讲：措辞固定，基本没有可交易映射。地缘、事故类会影响原油黄金军工，不在此列。
    "从严治党", "党的建设", "党建", "党性", "党校",
    "反腐败", "纪检监察", "纪委",
    "组织部", "宣传部", "政策研究室",
)


def _build_token_regex(tokens: tuple[str, ...]) -> re.Pattern:
    """预编译 token 列表的正则：所有 token 按长度降序拼成 alternation。"""
    # 按长度降序，避免短词先匹配吞掉长词（如"股"先于"股票"）
    escaped = sorted((re.escape(t) for t in tokens), key=len, reverse=True)
    return re.compile("|".join(escaped), re.IGNORECASE)


_MARKET_RE = _build_token_regex(MARKET_TOKENS)
_NOISE_RE = _build_token_regex(NOISE_TOKENS)


def _item_text(item: dict) -> str:
    parts = [str(item.get("digest") or ""), str(item.get("title") or "")]
    for tag in item.get("tags") or []:
        parts.append(str(tag))
    return " ".join(parts)


def has_market_signal(item: dict | None) -> bool:
    """True=落得到 A 股：来源已挂股票，或正文命中市场词。

    比 ``should_ingest_news`` 严格一档：后者对「既不噪音也不含市场词」的宏观快讯
    是默认放行的（老源数量少，放行的代价可控）；快讯源一轮几十条，宏观占比过半，
    默认放行会让 LLM 分析量翻数倍且绝大多数结果被判无用丢弃。所以快讯源用这个
    更严的口径做闸门（见 ``news_sources.NewsSourceSpec.collect`` 的 market_only）。
    """
    if not isinstance(item, dict):
        return False
    if merge_stocks(item.get("relations_stocks")):
        return True
    text = _item_text(item)
    if _MARKET_RE.search(text):
        return True
    # 公司名兜底：市场词表永远追不上新题材（固态电池设备、股东户数），
    # 但正文点名了清单内上市公司本身就是最强信号。
    return mentions_listed_company(text)


def should_ingest_news(item: dict | None) -> bool:
    """True=入库。来源已挂股票或含市场词则留；仅噪音且无市场信号则丢。不确定则留。"""
    if not isinstance(item, dict):
        return False
    if str(item.get("news_type") or "") == "report":
        return True
    if merge_stocks(item.get("relations_stocks")):
        return True
    text = _item_text(item)
    if not text.strip():
        return False
    if _MARKET_RE.search(text):
        return True
    if _NOISE_RE.search(text):
        return False
    return True
