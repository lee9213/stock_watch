"""组合诊断(Phase 4):只读分析持仓的集中度 / 分布 / 行业 / 资产类型 / 异常成本 / 风险分级。

对标 PortfolioPilot 的「只读不下单」诊断 —— 纯读取持仓,**绝不下单**,只产出诊断与提示。
纯函数 diagnose_positions 可单测;diagnose_paper_portfolio 读 DB。
"""

from __future__ import annotations

import logging

from src.platform.persistence.database import SessionLocal
from src.platform.persistence.models import PaperTradingPosition

logger = logging.getLogger(__name__)

# 风险阈值(可后续配置化)
MAX_SINGLE_WEIGHT = 0.40   # 单仓占比上限
HIGH_HHI = 0.50            # HHI 集中度高线
MAX_MARKET_WEIGHT = 0.70   # 单市场占比上限
MAX_SECTOR_WEIGHT = 0.70   # 单行业占比上限（>=2 只持仓时生效）
MIN_POSITIONS = 3          # 最少分散持仓数

# A 股常见细分行业关键字（本地零网络归类）
_SECTOR_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("白酒", ("茅台", "五粮液", "汾酒", "洋河", "泸州", "古井", "今世缘", "水井坊", "舍得", "酒鬼", "口子窖")),
    ("银行", ("银行",)),
    ("证券", ("证券", "券商", "东方财富", "同花顺", "指南针")),
    ("保险", ("保险", "人寿", "人保", "平安", "太保", "新华")),
    ("医药", ("药业", "医药", "生物", "制药", "医疗", "药明", "恒瑞", "迈瑞", "片仔癀", "爱尔")),
    ("通信", ("通信", "光电", "光纤", "光模块", "中际", "天孚", "新易盛", "中兴", "亨通", "长飞")),
    ("半导体", ("芯片", "半导体", "硅", "存储", "中芯", "寒武", "海光", "澜起", "长鑫", "兆易", "韦尔", "北方华创", "石英")),
    ("工控机器人", ("机器人", "谐波", "伺服", "宇树", "汇川", "埃斯顿", "拓普", "三花")),
    ("传媒", ("传媒", "数科", "网络", "影视", "游戏", "出版", "光线", "昆仑")),
    ("新能源", ("新能源", "光伏", "锂电", "锂业", "电池", "储能", "风电", "隆基", "宁德", "阳光电源", "通威", "亿纬")),
    ("电力", ("电力", "电网", "能源", "核电", "水电", "火电", "特高压", "国电", "华能", "长江电力")),
    ("煤炭", ("煤业", "煤炭", "煤电", "神华", "陕煤", "兖矿", "潞安")),
    ("油气", ("石油", "石化", "油气", "油服", "海油", "燃气")),
    ("有色金属", ("黄金", "矿业", "铜业", "铝业", "稀土", "有色", "钨业", "紫金", "洛阳钼", "北方稀土")),
    ("军工航天", ("军工", "航发", "航天", "航空", "防务", "兵器", "船舶", "成飞", "沈飞", "中航")),
    ("汽车", ("汽车", "整车", "汽配", "轮胎", "比亚迪", "赛力斯", "长安", "长城", "江淮", "宇通", "万向")),
    ("消费电子", ("电子", "声学", "立讯", "歌尔", "蓝思", "工业富联", "鹏鼎", "东山精密", "沪电")),
    ("算力软件", ("软件", "算力", "数据", "云", "智算", "科大讯飞", "金山", "用友", "浪潮", "曙光")),
    ("化工", ("化工", "化学", "新材", "聚氨酯", "万华", "荣盛", "恒力", "氟", "磷")),
    ("建材钢铁", ("水泥", "玻璃", "巨石", "钢铁", "钢构", "建材", "海螺", "宝钢", "东方雨虹")),
    ("交运物流", ("航运", "港口", "机场", "物流", "快递", "高速", "铁路", "顺丰", "中远")),
    ("地产基建", ("地产", "置业", "建工", "建筑", "中铁", "中建", "交建", "万科", "保利")),
)


def classify_asset_type(symbol: str, asset_type: str | None = None, name: str | None = None) -> str:
    """识别资产类型：etf / stock。优先显式字段，再按 A 股 ETF/LOF 代码前缀与名称兜底。"""
    at = (asset_type or "").strip().lower()
    if at in ("etf", "fund", "lof"):
        return "etf"
    code = (symbol or "").strip()
    text = (name or "").upper()
    if "ETF" in text or "LOF" in text or "基金" in text:
        return "etf"
    if len(code) == 6 and code.isdigit() and code.startswith(("51", "56", "58", "15", "16")):
        return "etf"
    return "stock"


def classify_sector(symbol: str, name: str | None = None, asset_type: str | None = None) -> str:
    """按名称细分行业/主题归类；未命中时按板块或 ETF 宽基兜底。"""
    text = (name or "").replace(" ", "").replace("\u3000", "")
    is_etf = classify_asset_type(symbol, asset_type, name) == "etf"
    for bucket, keywords in _SECTOR_RULES:
        if any(key in text for key in keywords):
            return bucket
    if is_etf:
        if any(k in text for k in ("红利", "高股息")):
            return "红利低波"
        if any(k in text for k in ("恒生", "港股", "纳指", "标普", "日经", "跨境")):
            return "跨境指数"
        if any(k in text for k in ("300", "500", "1000", "50", "A50", "宽基", "创业板", "科创")):
            return "宽基指数"
        return "ETF"
    code = (symbol or "").strip()
    if code.startswith("688"):
        return "科创板"
    if code.startswith(("300", "301")):
        return "创业板"
    if code.startswith(("8", "4")) or code.startswith("92"):
        return "北交所"
    return "其他行业"


def herfindahl(values: list[float]) -> float:
    """HHI 集中度 = Σ(w_i)²(w 为归一化权重)。范围 [1/n, 1],越大越集中。"""
    total = sum(values)
    if total <= 0:
        return 0.0
    return sum((v / total) ** 2 for v in values)


def diagnose_positions(
    positions: list[dict],
    *,
    check_market_concentration: bool = True,
    equity_ratio: float | None = None,
) -> dict:
    """纯函数诊断。

    positions: [{symbol, name?, market, asset_type?, strategy_code, market_value, unrealized_pnl, cost_price?, current_price?}]
    equity_ratio: 启用账户权益市值 / 总资产（可选，用于联动健康分：轻仓时折减集中度扣分）。
    """
    if not positions:
        return {
            "position_count": 0,
            "total_market_value": 0.0,
            "hhi": 0.0,
            "max_weight": 0.0,
            "health_score": 100,
            "score_breakdown": [],
            "equity_ratio": round(equity_ratio, 4) if equity_ratio is not None else None,
            "by_market": {},
            "by_strategy": {},
            "by_asset_type": {},
            "by_sector": {},
            "position_weights": [],
            "total_unrealized_pnl": 0.0,
            "alerts": [],
            "alert_details": [],
        }

    values = [max(0.0, float(p.get("market_value") or 0.0)) for p in positions]
    total = sum(values)
    hhi = herfindahl(values)
    max_w = (max(values) / total) if total > 0 else 0.0

    by_market: dict[str, float] = {}
    by_strategy: dict[str, float] = {}
    by_asset_type: dict[str, float] = {}
    by_sector: dict[str, float] = {}
    position_weights: list[dict] = []
    cost_anomalies: list[dict] = []
    diluted_stubs: list[dict] = []
    for p, v in zip(positions, values):
        m = p.get("market") or "?"
        s = p.get("strategy_code") or "?"
        sym = str(p.get("symbol") or "").strip()
        name = str(p.get("name") or sym).strip()
        atype = classify_asset_type(sym, p.get("asset_type"), name)
        sector = classify_sector(sym, name, atype)

        by_market[m] = by_market.get(m, 0.0) + v
        by_strategy[s] = by_strategy.get(s, 0.0) + v
        by_asset_type[atype] = by_asset_type.get(atype, 0.0) + v
        by_sector[sector] = by_sector.get(sector, 0.0) + v

        upnl_i = float(p.get("unrealized_pnl") or 0.0)
        cost_basis = v - upnl_i
        pnl_pct = round(upnl_i / cost_basis * 100, 2) if cost_basis > 0 else None
        if sym or name:
            position_weights.append(
                {
                    "symbol": sym,
                    "name": name,
                    "market": m,
                    "asset_type": atype,
                    "sector": sector,
                    "weight": round(v / total, 4) if total > 0 else 0.0,
                    "market_value": round(v, 2),
                    "unrealized_pnl": round(upnl_i, 2),
                    "pnl_pct": pnl_pct,
                }
            )

        # 异常成本价检查：区分「小额观察底仓摊薄成本」与「大仓疑似录入错误」
        # A股券商在大幅减仓/清仓仅留少量底仓（如100股）时，会把历史已实现盈亏摊入剩余股数，
        # 导致成本价远高于现价甚至为负；此类小额底仓（市值<1000且占比<2%）属正常券商摊薄口径。
        cp = p.get("cost_price")
        cur = p.get("current_price")
        try:
            cp_f = float(cp) if cp is not None else 0.0
            cur_f = float(cur) if cur is not None else 0.0
        except (TypeError, ValueError):
            cp_f, cur_f = 0.0, 0.0
        if cur_f > 0 and cp is not None:
            weight_i = (v / total) if total > 0 else 1.0
            is_tiny_stub = v < 1000.0 and total > 0 and weight_i < 0.02
            if cp_f <= 0:
                if is_tiny_stub:
                    diluted_stubs.append(
                        {
                            "symbol": sym,
                            "name": name or sym,
                            "market": m,
                            "cost_price": round(cp_f, 3),
                            "current_price": round(cur_f, 3),
                            "market_value": round(v, 2),
                        }
                    )
            else:
                ratio = cp_f / cur_f
                if ratio >= 5.0 or ratio <= 0.2:
                    rec = {
                        "symbol": sym,
                        "name": name or sym,
                        "market": m,
                        "cost_price": round(cp_f, 3),
                        "current_price": round(cur_f, 3),
                        "market_value": round(v, 2),
                    }
                    if is_tiny_stub:
                        diluted_stubs.append(rec)
                    else:
                        cost_anomalies.append(rec)

    position_weights.sort(key=lambda x: x["weight"], reverse=True)
    upnl = sum(float(p.get("unrealized_pnl") or 0.0) for p in positions)

    # 仓位敞口系数：轻仓（<=30%）时集中度对总资产的实际风险较可控，集中度扣分适度折减；满仓/未知按 1.0 计算
    exposure_factor = 1.0
    if equity_ratio is not None and equity_ratio >= 0:
        if equity_ratio <= 0.15:
            exposure_factor = 0.35
        elif equity_ratio <= 0.35:
            exposure_factor = 0.6
        elif equity_ratio <= 0.60:
            exposure_factor = 0.85

    alerts: list[str] = []
    alert_details: list[dict] = []
    score_breakdown: list[dict] = []
    score = 100.0

    for item in cost_anomalies[:2]:
        alerts.append(
            f"{item['name']} 成本价({item['cost_price']})与现价({item['current_price']})偏差过大，疑似录入有误"
        )
        alert_details.append({"code": "cost_anomaly", "severity": "error", **item})
        score -= 10
        score_breakdown.append({"code": "cost_anomaly", "delta": -10, "name": item["name"]})

    for item in diluted_stubs[:2]:
        alerts.append(
            f"{item['name']} 为小额底仓(当前市值 {item['market_value']:.0f} 元)，成本价({item['cost_price']})属历史减仓/清仓盈亏摊薄，不计入异常扣分"
        )
        alert_details.append({"code": "diluted_cost_stub", "severity": "info", **item})

    if max_w >= MAX_SINGLE_WEIGHT:
        top = position_weights[0] if position_weights else {}
        top_name = top.get("name", "")
        alerts.append(
            f"单仓集中度过高:最大持仓{('(' + top_name + ')') if top_name else ''}占 {max_w * 100:.0f}%"
        )
        alert_details.append(
            {
                "code": "single_concentration",
                "severity": "error" if max_w >= 0.55 and exposure_factor >= 0.85 else "warn",
                "weight": round(max_w * 100),
                "name": top_name,
                "symbol": top.get("symbol", ""),
                "market": top.get("market", "CN"),
            }
        )
        pen = min(30, int((max_w - MAX_SINGLE_WEIGHT) * 100) + 12) * exposure_factor
        score -= pen
        score_breakdown.append(
            {
                "code": "single_concentration",
                "delta": -round(pen, 1),
                "exposure_factor": exposure_factor,
                "weight": round(max_w * 100),
            }
        )

    if hhi >= HIGH_HHI:
        alerts.append(f"组合高度集中(HHI={hhi:.2f})")
        alert_details.append({"code": "hhi_concentration", "severity": "warn", "hhi": round(hhi, 2)})
        pen = min(25, int((hhi - HIGH_HHI) * 60) + 10) * exposure_factor
        score -= pen
        score_breakdown.append(
            {
                "code": "hhi_concentration",
                "delta": -round(pen, 1),
                "exposure_factor": exposure_factor,
                "hhi": round(hhi, 2),
            }
        )
    elif hhi >= 0.35:
        pen = 8 * exposure_factor
        score -= pen
        score_breakdown.append(
            {
                "code": "hhi_moderate",
                "delta": -round(pen, 1),
                "exposure_factor": exposure_factor,
                "hhi": round(hhi, 2),
            }
        )

    if len(positions) < MIN_POSITIONS and total > 0:
        alerts.append(f"持仓数过少({len(positions)}),分散不足")
        alert_details.append({"code": "too_few_positions", "severity": "warn", "count": len(positions)})
        pen = (MIN_POSITIONS - len(positions)) * 10 * exposure_factor
        score -= pen
        score_breakdown.append(
            {
                "code": "too_few_positions",
                "delta": -round(pen, 1),
                "exposure_factor": exposure_factor,
                "count": len(positions),
            }
        )

    # 行业集中度检查（仅当持仓 >= 2 只、且同一细分行业下有 >= 2 只持仓共同占到 >= 70% 时提醒，避免与单仓告警重复）
    if len(positions) >= 2 and total > 0:
        sector_counts: dict[str, int] = {}
        for pw in position_weights:
            sec = pw.get("sector") or ""
            if sec and sec not in ("其他行业", "主板", "创业板", "科创板", "北交所", "ETF", "宽基指数"):
                sector_counts[sec] = sector_counts.get(sec, 0) + 1
        top_sector = max(by_sector.items(), key=lambda kv: kv[1])
        sec_name, sec_val = top_sector
        sec_w = sec_val / total
        if sec_w >= MAX_SECTOR_WEIGHT and sector_counts.get(sec_name, 0) >= 2:
            alerts.append(f"行业暴露过于集中：{sec_name} 占比 {sec_w * 100:.0f}%")
            alert_details.append(
                {
                    "code": "sector_concentration",
                    "severity": "warn",
                    "sector": sec_name,
                    "weight": round(sec_w * 100),
                }
            )
            pen = 8 * exposure_factor
            score -= pen
            score_breakdown.append(
                {
                    "code": "sector_concentration",
                    "delta": -round(pen, 1),
                    "exposure_factor": exposure_factor,
                    "sector": sec_name,
                    "weight": round(sec_w * 100),
                }
            )

    if check_market_concentration and total > 0:
        for m, v in by_market.items():
            if v / total >= MAX_MARKET_WEIGHT:
                alerts.append(f"{m} 市场占比过高({v / total * 100:.0f}%)")
                alert_details.append(
                    {
                        "code": "market_concentration",
                        "severity": "warn",
                        "market": m,
                        "weight": round(v / total * 100),
                    }
                )

    health_score = max(10, min(100, int(round(score))))
    return {
        "position_count": len(positions),
        "total_market_value": round(total, 2),
        "hhi": round(hhi, 4),
        "max_weight": round(max_w, 4),
        "health_score": health_score,
        "score_breakdown": score_breakdown,
        "equity_ratio": round(equity_ratio, 4) if equity_ratio is not None else None,
        "by_market": {k: round(v, 2) for k, v in by_market.items()},
        "by_strategy": {k: round(v, 2) for k, v in by_strategy.items()},
        "by_asset_type": {k: round(v, 2) for k, v in by_asset_type.items()},
        "by_sector": {k: round(v, 2) for k, v in sorted(by_sector.items(), key=lambda kv: kv[1], reverse=True)},
        "position_weights": position_weights,
        "total_unrealized_pnl": round(upnl, 2),
        "alerts": alerts,
        "alert_details": alert_details,
    }


def diagnose_paper_portfolio() -> dict:
    """读模拟盘 open 持仓 → 组合诊断(只读)。"""
    db = SessionLocal()
    try:
        rows = (
            db.query(PaperTradingPosition)
            .filter(PaperTradingPosition.status == "open")
            .all()
        )
        positions: list[dict] = []
        for p in rows:
            price = p.current_price or p.entry_price or 0.0
            market_value = float(price) * int(p.quantity or 0)
            positions.append(
                {
                    "symbol": p.stock_symbol,
                    "name": p.stock_name or p.stock_symbol,
                    "market": p.stock_market,
                    "strategy_code": p.strategy_code or "",
                    "market_value": market_value,
                    "unrealized_pnl": float(p.unrealized_pnl or 0.0),
                    "cost_price": p.entry_price,
                    "current_price": p.current_price,
                }
            )
        return diagnose_positions(positions, check_market_concentration=False)
    finally:
        db.close()
