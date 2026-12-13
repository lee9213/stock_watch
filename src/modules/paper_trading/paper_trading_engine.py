"""模拟盘引擎：自动按策略信号建仓/平仓，跟踪虚拟账户收益。"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from functools import wraps
from threading import RLock
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import String, cast, func, or_
from sqlalchemy.orm import Session

from src.platform.marketdata.marketdata_client import md_quote_rows
from src.platform.marketdata.models import MarketCode
from src.platform.marketdata.quote_display import quote_date_is_current
from src.platform.persistence.database import SessionLocal
from src.platform.persistence.models import (
    MarketNews,
    MarketRegimeSnapshot,
    PaperTradingAccount,
    PaperTradingPosition,
    PaperTradingSettlement,
    PaperTradingTrade,
    StrategySignalRun,
)
from src.modules.strategy.backtest.cost_model import CostModel
from src.modules.paper_trading.paper_settlement import (
    buying_power, consume_cn_proceeds, record_sale, settle_due, settlement_date,
)

logger = logging.getLogger(__name__)


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return default


# 入场门禁：够格才自动开仓（可用环境变量覆盖）
MIN_RANK_SCORE_FOR_ENTRY = _env_float("PAPER_MIN_RANK_SCORE", 75.0)
REQUIRE_NEWS_CATALYST = _env_bool("PAPER_REQUIRE_NEWS", True)
# 新闻偏向下限：低于此值视为利空，不算催化
MIN_EVENT_BIAS_FOR_ENTRY = _env_float("PAPER_MIN_EVENT_BIAS", 0.0)
# 新闻事件分下限（news_metric.event_score，≥3 为 medium、≥5 为 high）；0 = 不校验
MIN_EVENT_SCORE_FOR_ENTRY = _env_float("PAPER_MIN_EVENT_SCORE", 0.0)
MAX_ENTRIES_PER_SCAN = max(1, _env_int("PAPER_MAX_ENTRIES_PER_SCAN", 2))
# 同时持仓只数上限
MAX_OPEN_POSITIONS = max(1, _env_int("PAPER_MAX_OPEN_POSITIONS", 6))
# 持仓成本合计占初始资金的上限
MAX_TOTAL_EXPOSURE = _env_float("PAPER_MAX_TOTAL_EXPOSURE", 0.50)
# 同板块（细分行业）最多持仓只数；未命中细分行业的宽泛上市板桶（主板/创业板/科创板/北交所）上限更宽
MAX_POSITIONS_PER_SECTOR = max(1, _env_int("PAPER_MAX_POSITIONS_PER_SECTOR", 2))
MAX_POSITIONS_PER_BROAD_BOARD = max(
    MAX_POSITIONS_PER_SECTOR,
    _env_int("PAPER_MAX_POSITIONS_PER_BROAD_BOARD", 4),
)
_BROAD_BOARD_BUCKETS = frozenset({"主板", "创业板", "科创板", "北交所"})
# 20cm/30cm 高弹性板块（科创板/创业板/北交所）移动止损放宽倍数（默认 1.5x：4.5%启动/6%回撤）
TRAILING_HIGH_VOL_MULT = max(1.0, min(2.5, _env_float("PAPER_TRAILING_HIGH_VOL_MULT", 1.5)))
# 时间止损是否豁免已激活移动止损的盈利趋势仓（1=交给移动止损自然跟踪，不误杀主升浪）
TIME_STOP_PROTECT_TRAILING = _env_bool("PAPER_TIME_STOP_PROTECT_TRAILING", True)
# 平仓后多少个交易日内不再买同一只（0=不限制）
REENTRY_COOLDOWN_SESSIONS = max(0, _env_int("PAPER_REENTRY_COOLDOWN_SESSIONS", 2))
# 收盘前多少分钟起不再新开仓
ENTRY_CUTOFF_MINUTES = max(0, _env_int("PAPER_ENTRY_CUTOFF_MINUTES", 15))
# 当日首个交易时段开盘后多少分钟内不新开仓（10cm 主板默认 15；高弹性板可更长）
ENTRY_OPEN_DELAY_MINUTES = max(0, _env_int("PAPER_ENTRY_OPEN_DELAY_MINUTES", 15))
# 创业板/科创板/北交所开盘缓冲（默认 30，覆盖更剧烈的早盘脉冲）
ENTRY_OPEN_DELAY_HIGH_VOL_MINUTES = max(
    ENTRY_OPEN_DELAY_MINUTES,
    _env_int("PAPER_ENTRY_OPEN_DELAY_HIGH_VOL_MINUTES", 30),
)
# 止盈至少为止损距离的倍数
MIN_RR_RATIO = _env_float("PAPER_MIN_RR_RATIO", 1.5)
# 现价相对入场中轴最大偏离（串票/脏计划防护，默认 3 倍）
MAX_ENTRY_PLAN_PRICE_RATIO = _env_float("PAPER_MAX_ENTRY_PLAN_RATIO", 3.0)
# 入场区间基础相对容差（默认 ±2%；高波动票再按计划带宽非对称放大）
ENTRY_BAND_TOLERANCE = _env_float("PAPER_ENTRY_BAND_TOLERANCE", 0.02)
# 由入场带宽反推波动后，上沿/下沿分别放大的倍数（上沿更大，避免趋势票刚突破就踏空）
ENTRY_BAND_VOL_UPSIDE_MULT = max(
    0.0, _env_float("PAPER_ENTRY_BAND_VOL_UPSIDE_MULT", 1.25)
)
ENTRY_BAND_VOL_DOWNSIDE_MULT = max(
    0.0, _env_float("PAPER_ENTRY_BAND_VOL_DOWNSIDE_MULT", 0.6)
)
# 自适应容差上限（默认 8%，防止脏计划把区间拉成无边）
ENTRY_BAND_TOL_MAX = max(
    ENTRY_BAND_TOLERANCE, _env_float("PAPER_ENTRY_BAND_TOL_MAX", 0.08)
)
# 信号快照最多允许落后几个交易日（0=仅当日，1=当日+上一交易日）
MAX_SIGNAL_AGE_SESSIONS = max(0, _env_int("PAPER_MAX_SIGNAL_AGE_SESSIONS", 1))
# 持仓后突发个股直接重大利空自动平仓（与事件驱动强信号阈值对齐）
NEWS_BEARISH_EXIT_ENABLED = _env_bool("PAPER_NEWS_BEARISH_EXIT", True)
NEWS_BEARISH_EXIT_RELATION = max(1, _env_int("PAPER_BEARISH_EXIT_RELATION", 7))
NEWS_BEARISH_EXIT_BULLISH = _env_int("PAPER_BEARISH_EXIT_BULLISH", -6)
NEWS_BEARISH_EXIT_MAX_FANOUT = 3
NEWS_BEARISH_EXIT_LOOKBACK_HOURS = 72
# 大盘环境自适应仓位缩放系数（读 MarketRegimeSnapshot；1.0 表示不缩放）
BEAR_REGIME_SIZE_MULT = max(0.0, min(1.0, _env_float("PAPER_BEAR_REGIME_SIZE_MULT", 0.60)))
BULL_REGIME_SIZE_MULT = max(0.5, min(1.5, _env_float("PAPER_BULL_REGIME_SIZE_MULT", 1.00)))
# 账户级日内熔断保护（0=关闭）：当日已实现亏损达初始资金 N% 或连续止损 N 笔时当日停开新仓
DAILY_LOSS_CIRCUIT_PCT = max(0.0, _env_float("PAPER_DAILY_LOSS_CIRCUIT_PCT", 2.0))
DAILY_CONSECUTIVE_STOP_LIMIT = max(0, _env_int("PAPER_DAILY_STOP_LOSS_LIMIT", 2))
DAILY_STOP_EXIT_REASONS = ("stop_loss", "news_bearish")
# A 股最低成交额（元）。缺报价不拦。
MIN_TURNOVER_CN = _env_float("PAPER_MIN_TURNOVER_CN", 80_000_000.0)
# 止损距买入价的允许区间（比例）；无效止损用默认值
STOP_MIN_PCT = _env_float("PAPER_STOP_MIN_PCT", 0.03)
STOP_MAX_PCT = _env_float("PAPER_STOP_MAX_PCT", 0.10)
STOP_DEFAULT_PCT = _env_float("PAPER_STOP_DEFAULT_PCT", 0.08)
# 止盈距买入价的允许区间（比例）；无效止盈用默认值
TARGET_MIN_PCT = _env_float("PAPER_TARGET_MIN_PCT", 0.05)
TARGET_MAX_PCT = _env_float("PAPER_TARGET_MAX_PCT", 0.30)
TARGET_DEFAULT_PCT = _env_float("PAPER_TARGET_DEFAULT_PCT", 0.15)

# The scheduler and manual requests share one cash account in the server process.
# Serialize reads and writes together so concurrent scans cannot spend one balance twice.
ACCOUNT_LOCK = RLock()


def _account_mutation(method):
    @wraps(method)
    def guarded(*args, **kwargs):
        with ACCOUNT_LOCK:
            return method(*args, **kwargs)
    return guarded

# 模拟盘交易成本(A股口径,Phase 1)。与回测共用同一成本模型。
COST_MODEL = CostModel()

# 建仓股数下限(A股一手)
FIXED_QUANTITY = 100

# 移动止损:浮盈超过 MIN_PROFIT_FOR_TRAILING 后启用,从持仓最高价回撤超 TRAILING_STOP_PCT 即离场,
# 且离场线不低于买入价(保本)。机会盘更早启动、回撤更紧。
MIN_PROFIT_FOR_TRAILING = _env_float("PAPER_TRAILING_MIN_PROFIT", 0.03)
TRAILING_STOP_PCT = _env_float("PAPER_TRAILING_STOP_PCT", 0.04)
# 时间止损:默认最多持有交易日，并与信号 holding_days 取较小值
DEFAULT_TIME_STOP_DAYS = max(1, _env_int("PAPER_TIME_STOP_DAYS", 5))
# 最新信号变成这些动作时按反转离场(看空信号一律 inactive,故不按状态过滤)
REVERSAL_ACTIONS = ("avoid", "sell", "reduce")
# 仍可持有的动作；降级为 watch/inactive 且带结构性否决时按 signal_invalidated 离场
KEEP_HOLD_ACTIONS = ("buy", "add", "hold")
# 临时盘口否决：不因「盘中未确认/行情过期」单独平仓，避免抖动误杀
TEMPORARY_INVALIDATION_MARKERS = ("盘中未确认", "行情过期")
# 结构性否决 / 失效：过热、大跌、流动性、补位等 → 主动离场
STRUCTURAL_INVALIDATION_MARKERS = ("过热", "大跌", "流动性", "补位", "失效", "否决")


def _is_signal_invalidated(
    status: str | None,
    action: str | None,
    action_label: str | None,
) -> bool:
    """建仓策略最新快照是否已结构性失效（不含临时盘口否决、不含反转动作）。"""
    st = (status or "").strip().lower()
    act = (action or "").strip().lower()
    label = (action_label or "").strip()
    if st == "invalidated":
        return True
    if act in REVERSAL_ACTIONS:
        return False
    if act in KEEP_HOLD_ACTIONS and st == "active":
        return False
    if any(m in label for m in TEMPORARY_INVALIDATION_MARKERS):
        return False
    if act == "watch" and st in ("inactive", "invalidated", ""):
        if any(m in label for m in STRUCTURAL_INVALIDATION_MARKERS):
            return True
        # 无标签的 watch+inactive：分数/质量掉出可执行，视为失效
        if not label:
            return True
        # 其它 watch 标签（如分数不够观望）也视为失效
        return True
    # buy/add/hold 但已 inactive：计划不再可执行
    if act in KEEP_HOLD_ACTIONS and st == "inactive":
        return True
    return False


def market_regime_multiplier(
    db: Session,
    market: str,
    snapshot_date: str | None = None,
) -> tuple[float, str]:
    """根据大盘环境快照返回仓位缩放系数与环境标签（无记录或中性返回 (1.0, 'neutral')）。"""
    mkt = (market or "CN").strip().upper() or "CN"
    row = None
    try:
        if snapshot_date:
            row = (
                db.query(MarketRegimeSnapshot)
                .filter(
                    MarketRegimeSnapshot.market == mkt,
                    MarketRegimeSnapshot.snapshot_date == snapshot_date,
                )
                .first()
            )
        if row is None:
            row = (
                db.query(MarketRegimeSnapshot)
                .filter(MarketRegimeSnapshot.market == mkt)
                .order_by(MarketRegimeSnapshot.snapshot_date.desc())
                .first()
            )
    except Exception:
        row = None
    regime = str(getattr(row, "regime", "") or "neutral").strip().lower()
    if regime in ("bear", "bearish"):
        return float(BEAR_REGIME_SIZE_MULT), "bear"
    if regime in ("bull", "bullish"):
        return float(BULL_REGIME_SIZE_MULT), "bull"
    return 1.0, regime or "neutral"


def check_daily_entry_circuit_breaker(
    db: Session,
    account: PaperTradingAccount,
    markets: list[str],
) -> tuple[bool, str]:
    """账户级日内熔断门禁：仅拦截当日新开仓，不影响已有持仓的止损/止盈/利空平仓。

    满足以下任一条件即触发当日熔断（次日自动恢复）：
    1. 当日已实现盈亏 <= -initial_capital * DAILY_LOSS_CIRCUIT_PCT / 100；
    2. 当日按平仓时间倒序连续止损（stop_loss / news_bearish 且 pnl < 0）>= DAILY_CONSECUTIVE_STOP_LIMIT。
    """
    if DAILY_LOSS_CIRCUIT_PCT <= 0 and DAILY_CONSECUTIVE_STOP_LIMIT <= 0:
        return False, ""
    if not markets:
        return False, ""
    from src.platform.scheduling.trading_calendar import _market_tz

    now_utc = _utc_now()
    primary_mkt = markets[0]
    tz = _market_tz(primary_mkt)
    local_today = now_utc.astimezone(tz).date()
    day_start_utc = (
        datetime.combine(local_today, datetime.min.time(), tzinfo=tz)
        .astimezone(timezone.utc)
        .replace(tzinfo=None)
    )
    try:
        today_trades = (
            db.query(PaperTradingTrade)
            .filter(
                PaperTradingTrade.closed_at >= day_start_utc,
                PaperTradingTrade.stock_market.in_(markets),
            )
            .order_by(PaperTradingTrade.closed_at.desc(), PaperTradingTrade.id.desc())
            .all()
        )
    except Exception:
        return False, ""

    if not today_trades:
        return False, ""

    if DAILY_LOSS_CIRCUIT_PCT > 0 and float(account.initial_capital or 0.0) > 0:
        realized_pnl = sum(float(t.pnl or 0.0) for t in today_trades)
        loss_pct = (-realized_pnl / float(account.initial_capital)) * 100.0
        if loss_pct >= float(DAILY_LOSS_CIRCUIT_PCT):
            return True, f"daily_loss({loss_pct:.2f}%>={DAILY_LOSS_CIRCUIT_PCT:.2f}%)"

    if DAILY_CONSECUTIVE_STOP_LIMIT > 0:
        streak = 0
        for t in today_trades:
            if (t.exit_reason or "") in DAILY_STOP_EXIT_REASONS and float(t.pnl or 0.0) < 0:
                streak += 1
            else:
                break
        if streak >= int(DAILY_CONSECUTIVE_STOP_LIMIT):
            return True, f"consecutive_stops({streak}>={DAILY_CONSECUTIVE_STOP_LIMIT})"

    return False, ""


def _position_weight(rank_score: float) -> float:
    """按信号强度分配单笔资金占该市场预算的比例(rank_score 越高投越多)。"""
    s = float(rank_score or 0.0)
    if s >= 85:
        return 0.18
    if s >= 75:
        return 0.14
    if s >= 65:
        return 0.10
    return 0.08


def entry_open_delay_minutes(symbol: str | None = None, market: str = "CN") -> int:
    """开盘后禁止新开仓的缓冲分钟数：高弹性板更长，其余用基础值。"""
    if symbol and _is_high_vol_board(symbol, market):
        return int(ENTRY_OPEN_DELAY_HIGH_VOL_MINUTES)
    return int(ENTRY_OPEN_DELAY_MINUTES)


def entry_window_open(
    market: str,
    *,
    symbol: str | None = None,
    open_delay_minutes: int | None = None,
) -> bool:
    """当前是否还允许新开仓：开盘缓冲之后、尾盘截止之前。

    不传 ``symbol`` 时用基础缓冲（市场级是否进入建仓扫描）；
    传标的时按 10cm / 20cm·30cm 板差异化缓冲。
    """
    from src.platform.scheduling.trading_calendar import _now_in_market_tz, trading_sessions

    now = _now_in_market_tz(market)
    sessions = trading_sessions(market, now)
    if not sessions:
        return False
    delay = (
        int(open_delay_minutes)
        if open_delay_minutes is not None
        else entry_open_delay_minutes(symbol, market)
    )
    first_open = datetime.combine(now.date(), sessions[0].start, tzinfo=now.tzinfo)
    if now < first_open + timedelta(minutes=max(0, delay)):
        return False
    close_at = datetime.combine(now.date(), sessions[-1].end, tzinfo=now.tzinfo)
    return now < close_at - timedelta(minutes=ENTRY_CUTOFF_MINUTES)


def _is_high_vol_board(symbol: str, market: str = "CN") -> bool:
    """是否为 A 股 20cm/30cm 高弹性涨跌停板块（创业板/科创板/北交所）。"""
    if (market or "CN").strip().upper() != "CN":
        return False
    code = (symbol or "").strip()
    return code.startswith(("300", "301", "688", "8", "4", "92"))


def trailing_stop_line(
    entry_price: float,
    highest_price: float,
    *,
    symbol: str = "",
    market: str = "CN",
) -> float | None:
    """浮盈达标后的移动止损线（不低于买入价）；未达标返回 None。

    未传 ``symbol`` 或 10cm 主板沿用基础参数（默认 3% 启动 / 4% 回撤）；
    A 股 20cm/30cm 弹性板按 ``TRAILING_HIGH_VOL_MULT`` 放宽阈值，减少正常振幅洗出。
    """
    if entry_price <= 0 or highest_price <= 0:
        return None
    mult = float(TRAILING_HIGH_VOL_MULT) if symbol and _is_high_vol_board(symbol, market) else 1.0
    min_profit = float(MIN_PROFIT_FOR_TRAILING) * mult
    trail_pct = min(0.15, float(TRAILING_STOP_PCT) * mult)
    if (highest_price - entry_price) / entry_price < min_profit:
        return None
    return max(entry_price, highest_price * (1 - trail_pct))


def _sector_cap_for(bucket: str) -> int:
    """细分行业桶走严格上限，回退到宽泛上市板桶（主板等）时使用更宽配额避免误杀跨行业标的。"""
    if bucket in _BROAD_BOARD_BUCKETS:
        return max(int(MAX_POSITIONS_PER_SECTOR), int(MAX_POSITIONS_PER_BROAD_BOARD))
    return int(MAX_POSITIONS_PER_SECTOR)


def _is_suspicious_stop_quote(
    pos: PaperTradingPosition,
    current_price: float,
    quote: dict,
) -> tuple[bool, str]:
    """疑似异常毛刺价或除权跳空校验：防单次数据源错误报价误触止损。

    仅在价格骤跌超过市场单日合理涨跌停范围（主板 >12.5%、20cm >22.5%、北交所 >32.5%）
    时返回 True，由调用方先跳过一轮并等待下一轮二次确认。
    """
    mkt = (pos.stock_market or "CN").strip().upper() or "CN"
    if mkt != "CN":
        return False, ""
    code = (pos.stock_symbol or "").strip()
    if code.startswith(("8", "4", "92")):
        max_drop = 0.325
    elif code.startswith(("300", "301", "688")):
        max_drop = 0.225
    else:
        max_drop = 0.125

    prev_close = _safe_float(quote.get("prev_close"))
    if prev_close is None or prev_close <= 0:
        return False, ""
    drop = (prev_close - current_price) / prev_close
    if drop > max_drop:
        return True, f"drop={drop*100:.1f}%>max({max_drop*100:.1f}%,prev_close={prev_close:.4f})"
    return False, ""


def trading_days_held(market: str, opened_at: datetime, now: datetime) -> int:
    """买入日之后到今天（含）经过的交易日数，按市场本地日历。"""
    from src.platform.scheduling.trading_calendar import _market_tz, is_trading_day

    tz = _market_tz(market)
    opened = opened_at if opened_at.tzinfo else opened_at.replace(tzinfo=timezone.utc)
    start = opened.astimezone(tz).date()
    end = now.astimezone(tz).date()
    held = 0
    cursor = start + timedelta(days=1)
    while cursor <= end:
        if is_trading_day(market, cursor):
            held += 1
        cursor += timedelta(days=1)
    return held


def clamp_exit_levels(
    entry_price: float,
    stop_loss: float | None,
    target_price: float | None,
) -> tuple[float, float]:
    """把止损/止盈限制在买入价的合理距离内，返回 (stop_loss, target_price)。"""
    entry = float(entry_price)
    if stop_loss is None or stop_loss <= 0 or stop_loss >= entry:
        stop_dist = STOP_DEFAULT_PCT
    else:
        stop_dist = min(max((entry - stop_loss) / entry, STOP_MIN_PCT), STOP_MAX_PCT)
    if target_price is None or target_price <= entry:
        target_gain = TARGET_DEFAULT_PCT
    else:
        target_gain = min(max((target_price - entry) / entry, TARGET_MIN_PCT), TARGET_MAX_PCT)
    min_target = stop_dist * float(MIN_RR_RATIO)
    if target_gain < min_target:
        target_gain = min(min_target, TARGET_MAX_PCT)
    return round(entry * (1 - stop_dist), 4), round(entry * (1 + target_gain), 4)


def lot_size(symbol: str, market: str = "CN") -> int:
    """A 股科创板 200 股一手，其余默认 100。"""
    if (market or "CN").strip().upper() == "CN" and str(symbol or "").startswith("688"):
        return 200
    return FIXED_QUANTITY


def industry_bucket(symbol: str, name: str | None = None) -> str:
    """按主流细分行业分桶，未命中细分行业时再回退上市板，用于同板块持仓上限控制。"""
    text = (name or "").replace(" ", "").replace("\u3000", "")
    rules = (
        ("白酒", ("茅台", "五粮液", "汾酒", "洋河", "泸州", "古井", "今世缘", "水井坊", "舍得", "酒鬼", "口子窖")),
        ("银行", ("银行",)),
        ("证券", ("证券", "券商", "东方财富", "同花顺", "指南针")),
        ("保险", ("保险", "人寿", "人保", "平安", "太保", "新华")),
        ("医药", ("药业", "医药", "生物", "制药", "医疗", "药明", "恒瑞", "迈瑞", "片仔癀", "爱尔")),
        ("通信", ("通信", "光电", "光纤", "光模块", "中际", "天孚", "新易盛", "中兴", "亨通", "长飞")),
        ("半导体", ("芯片", "半导体", "硅", "存储", "中芯", "寒武", "海光", "澜起", "长鑫", "兆易", "韦尔", "北方华创")),
        ("机器人", ("机器人", "谐波", "伺服", "宇树", "汇川", "埃斯顿", "拓普", "三花")),
        ("传媒", ("传媒", "数科", "网络", "影视", "游戏", "出版", "光线", "昆仑")),
        ("新能源", ("新能源", "光伏", "锂电", "锂业", "电池", "储能", "风电", "隆基", "宁德", "阳光电源", "通威", "亿纬")),
        ("电力", ("电力", "电网", "能源", "核电", "水电", "火电", "特高压", "国电", "华能", "长江电力")),
        ("煤炭", ("煤业", "煤炭", "煤电", "神华", "陕煤", "兖矿", "潞安")),
        ("油气", ("石油", "石化", "油气", "油服", "海油", "燃气")),
        ("有色金属", ("黄金", "矿业", "铜业", "铝业", "稀土", "有色", "钨业", "紫金", "洛阳钼", "北方稀土")),
        ("军工航天", ("军工", "航发", "航天", "航空", "防务", "兵器", "船舶", "成飞", "沈飞", "中航")),
        ("汽车", ("汽车", "整车", "汽配", "轮胎", "比亚迪", "赛力斯", "长安", "长城", "江淮", "宇通")),
        ("消费电子", ("电子", "声学", "立讯", "歌尔", "蓝思", "工业富联", "鹏鼎", "东山精密", "沪电")),
        ("算力软件", ("软件", "算力", "数据", "云", "智算", "科大讯飞", "金山", "用友", "浪潮", "曙光")),
        ("化工", ("化工", "化学", "新材", "聚氨酯", "万华", "荣盛", "恒力", "氟", "磷")),
        ("建材钢铁", ("水泥", "玻璃", "钢铁", "钢构", "建材", "海螺", "宝钢", "东方雨虹")),
        ("交运物流", ("航运", "港口", "机场", "物流", "快递", "高速", "铁路", "顺丰", "中远")),
        ("地产基建", ("地产", "置业", "建工", "建筑", "中铁", "中建", "交建", "万科", "保利")),
    )
    for bucket, keywords in rules:
        if any(key in text for key in keywords):
            return bucket
    code = (symbol or "").strip()
    if code.startswith("688"):
        return "科创板"
    if code.startswith(("300", "301")):
        return "创业板"
    if code.startswith(("8", "4")) or code.startswith("92"):
        return "北交所"
    return "主板"


def _compute_quantity(
    *,
    rank_score: float,
    market_budget: float,
    price: float,
    available_cash: float,
    cost_model: CostModel,
    lot: int = FIXED_QUANTITY,
) -> int:
    """按信号强度 + 市场预算计算建仓股数(lot 整数倍),受可用现金(含买入费)约束。

    返回 0 表示连最小一手都买不起,应跳过。
    """
    if price <= 0:
        return 0
    target_cash = max(0.0, market_budget) * _position_weight(rank_score)
    qty = int((target_cash / price) // lot) * lot
    if qty < lot:
        qty = lot  # 至少一手
    while qty >= lot:
        outlay = -cost_model.fill("buy", price, qty).cash_delta
        if outlay <= available_cash:
            return qty
        qty -= lot
    return 0


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


SELL_BLOCK_MESSAGES = {
    "paper_trading_t1_locked": "A 股实行 T+1：当日买入的持仓须到下一交易日才能卖出",
    "paper_trading_open_time_missing": "持仓买入时间缺失，无法确认可卖数量",
}


def sell_block_reason(pos: PaperTradingPosition, *, now: datetime | None = None) -> str | None:
    """Settlement eligibility only; fills still require an open market and valid quote.

    SQLite stores naive UTC timestamps. T+1 uses the Shanghai purchase date,
    not elapsed 24-hour periods. The existing calendar guards enforce sessions.
    """
    if pos.stock_market != "CN":
        return None
    if pos.opened_at is None:
        return "paper_trading_open_time_missing"
    opened = pos.opened_at
    if opened.tzinfo is None:
        opened = opened.replace(tzinfo=timezone.utc)
    current = now if now is not None else _utc_now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    shanghai = ZoneInfo("Asia/Shanghai")
    if opened.astimezone(shanghai).date() >= current.astimezone(shanghai).date():
        return "paper_trading_t1_locked"
    return None


def _to_market(market: str) -> MarketCode:
    try:
        return MarketCode(market)
    except Exception:
        return MarketCode.CN


def _is_trading_time(market: str) -> bool:
    from src.platform.scheduling.trading_calendar import market_status
    return market_status(market) == "trading"


def _is_exit_session(market: str) -> bool:
    """平仓窗口：连续竞价 + 午休（纸面可用最近价做风控，入场仍只认 trading）。"""
    from src.platform.scheduling.trading_calendar import market_status
    return market_status(market) in ("trading", "break")


def _safe_float(v: Any) -> float | None:
    try:
        if v is None:
            return None
        return float(v)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# 分市场资金配置（投资比例 → 子池现金）
# ---------------------------------------------------------------------------

ALL_MARKETS: tuple[str, ...] = ("CN",)
# 当前仅支持 A 股模拟盘（100% 资金投入 CN）。
DEFAULT_ALLOCATIONS: dict[str, float] = {"CN": 1.0}


def normalize_allocations(raw: dict | None) -> dict[str, float]:
    """补齐市场配置、clamp 到 [0,1]，返回 {market: ratio}。"""
    raw = raw or {}
    out: dict[str, float] = {}
    for m in ALL_MARKETS:
        try:
            v = float(raw.get(m, 0.0) or 0.0)
        except Exception:
            v = 0.0
        out[m] = min(1.0, max(0.0, v))
    return out


def market_allocations_or_default(account: Any) -> dict[str, float]:
    """账户未配置比例时回退默认配置，否则归一化已配置的比例。"""
    raw = getattr(account, "market_allocations", None) or {}
    if not raw:
        return dict(DEFAULT_ALLOCATIONS)
    norm = normalize_allocations(raw)
    return norm if sum(norm.values()) > 0 else dict(DEFAULT_ALLOCATIONS)


def allocations_from_excluded(excluded: list[str] | None) -> dict[str, float]:
    """迁移用：被排除市场比例置 0，其余市场按默认权重归一化到合计 1.0。"""
    excluded_set = {str(m).upper() for m in (excluded or [])}
    weights = {m: DEFAULT_ALLOCATIONS[m] for m in ALL_MARKETS if m not in excluded_set}
    total = sum(weights.values())
    if total <= 0:
        return {"CN": 1.0}
    return {m: round(weights.get(m, 0.0) / total, 6) for m in ALL_MARKETS}


def compute_market_cash(
    initial_capital: float, ratio: float, realized_pnl: float, open_cost: float
) -> float:
    """某市场账面现金 = 总资金×比例 + 已实现盈亏 − 持仓含费投入。"""
    return initial_capital * ratio + realized_pnl - open_cost


def position_buy_cost(pos: PaperTradingPosition) -> float:
    return -COST_MODEL.fill("buy", pos.entry_price, pos.quantity).cash_delta


def market_realized_open(db: Session, market: str) -> tuple[float, float]:
    """返回 (该市场已实现盈亏合计, 该市场未平仓持仓成本合计)。"""
    realized = (
        db.query(func.coalesce(func.sum(PaperTradingTrade.pnl), 0.0))
        .filter(PaperTradingTrade.stock_market == market)
        .scalar()
    ) or 0.0
    positions = (
        db.query(PaperTradingPosition)
        .filter(
            PaperTradingPosition.status == "open",
            PaperTradingPosition.stock_market == market,
        )
        .all()
    )
    open_cost = sum(position_buy_cost(p) for p in positions)
    return float(realized), float(open_cost)


def market_available_cash(
    db: Session, account: PaperTradingAccount, market: str, alloc: dict | None = None
) -> float:
    """某市场当前可用现金（用于建仓门槛与展示）。"""
    alloc = alloc or market_allocations_or_default(account)
    ratio = alloc.get(market, 0.0)
    realized, open_cost = market_realized_open(db, market)
    cash = compute_market_cash(account.initial_capital, ratio, realized, open_cost)
    now = _utc_now()
    return min(buying_power(db, cash, market, now=now),
               buying_power(db, account.current_capital, market, now=now, all_markets=True))


def account_buying_power(db: Session, account: PaperTradingAccount) -> float:
    """Aggregate allocated limits, capped by the shared cash balance."""
    return min(buying_power(db, account.current_capital, "CN", now=_utc_now(), all_markets=True),
               sum(market_available_cash(db, account, m) for m in ALL_MARKETS))


_STRATEGY_NAME_FALLBACK = {
    "macd_golden": "MACD金叉",
    "volume_breakout": "放量突破",
    "trend_follow": "趋势延续",
    "momentum": "动量",
    "market_scan": "市场扫描",
    "pullback": "回踩确认",
    "rebound": "超跌反弹",
    "watchlist_agent": "Agent建议",
}
_ACTION_LABEL_FALLBACK = {
    "buy": "建仓",
    "add": "加仓",
}


def strategy_display_name(strategy_code: str | None, strategy_name: str | None = None) -> str:
    name = (strategy_name or "").strip()
    if name:
        return name
    code = (strategy_code or "").strip()
    return _STRATEGY_NAME_FALLBACK.get(code, code)


def synthesize_entry_reason(
    *,
    strategy_code: str | None = None,
    strategy_name: str | None = None,
    signal_action: str | None = None,
    entry_signal: str | None = None,
) -> str:
    """信号原文缺失时，用策略名+动作拼一条可读的买入原因。"""
    signal = (entry_signal or "").strip()
    if signal:
        return signal[:500]
    name = strategy_display_name(strategy_code, strategy_name)
    action = _ACTION_LABEL_FALLBACK.get((signal_action or "").strip().lower(), "买入")
    if name:
        return f"{name}·{action}"
    return action


def entry_snapshot_from_signal(sig: StrategySignalRun | None) -> dict[str, str]:
    """从策略信号提取建仓展示字段（原因优先 reason，其次 signal / 策略名）。"""
    if sig is None:
        return {"strategy_name": "", "entry_signal": "", "entry_reason": ""}
    strategy_name = str(getattr(sig, "strategy_name", "") or "").strip()
    entry_signal = str(getattr(sig, "signal", "") or "").strip()
    entry_reason = str(getattr(sig, "reason", "") or "").strip()
    if not entry_reason:
        entry_reason = synthesize_entry_reason(
            strategy_code=getattr(sig, "strategy_code", None),
            strategy_name=strategy_name,
            signal_action=getattr(sig, "action", None),
            entry_signal=entry_signal,
        )
    return {
        "strategy_name": strategy_name[:80],
        "entry_signal": entry_signal[:200],
        "entry_reason": entry_reason[:500],
    }


def _serialize_position(pos: PaperTradingPosition) -> dict:
    """将 ORM Position 提取为 plain dict，避免 detached 问题。"""
    return {
        "id": pos.id,
        "stock_symbol": pos.stock_symbol,
        "stock_market": pos.stock_market,
        "stock_name": pos.stock_name or "",
        "quantity": pos.quantity,
        "entry_price": pos.entry_price,
        "stop_loss": pos.stop_loss,
        "target_price": pos.target_price,
        "current_price": pos.current_price,
        "unrealized_pnl": pos.unrealized_pnl,
        "status": pos.status,
        "strategy_code": pos.strategy_code or "",
        "strategy_name": getattr(pos, "strategy_name", "") or "",
        "entry_signal": getattr(pos, "entry_signal", "") or "",
        "entry_reason": getattr(pos, "entry_reason", "") or "",
    }


def _serialize_trade(trade: PaperTradingTrade) -> dict:
    """将 ORM Trade 提取为 plain dict。"""
    return {
        "id": trade.id,
        "stock_symbol": trade.stock_symbol,
        "stock_market": trade.stock_market,
        "stock_name": trade.stock_name or "",
        "quantity": trade.quantity,
        "entry_price": trade.entry_price,
        "exit_price": trade.exit_price,
        "pnl": trade.pnl,
        "pnl_pct": trade.pnl_pct,
        "exit_reason": trade.exit_reason,
        "holding_days": trade.holding_days,
        "strategy_code": trade.strategy_code or "",
    }


def _serialize_signal(sig: StrategySignalRun) -> dict:
    """将 ORM Signal 提取为 plain dict。"""
    return {
        "id": sig.id,
        "stock_symbol": sig.stock_symbol,
        "stock_market": sig.stock_market,
        "stock_name": sig.stock_name or "",
        "strategy_code": sig.strategy_code or "",
        "rank_score": sig.rank_score,
        "entry_low": sig.entry_low,
        "entry_high": sig.entry_high,
        "action": sig.action,
    }


def _entry_band_vol_proxy(
    entry_low: float,
    entry_high: float,
    *,
    atr_pct: float | None = None,
) -> float:
    """估计标的短线波动，用于自适应放宽入场带。

    优先用信号/计划里的 atr_pct；否则用入场带宽相对中轴的宽度作代理
    （策略层半宽本就按 ATR 生成，带宽越宽说明票越活）。
    """
    if atr_pct is not None and atr_pct > 0:
        # 兼容 0.05 与 5.0 两种写法
        return float(atr_pct) / 100.0 if atr_pct > 1.0 else float(atr_pct)
    mid = (entry_low + entry_high) / 2.0
    if mid <= 0:
        return 0.0
    return max(0.0, (entry_high - entry_low) / mid)


def price_passes_entry_band(
    current_price: float,
    entry_low: float | None,
    entry_high: float | None,
    *,
    tolerance: float | None = None,
    max_plan_ratio: float | None = None,
    atr_pct: float | None = None,
) -> tuple[bool, str]:
    """现价须落在入场区间内，且相对计划中轴不能离谱（防串票脏计划）。

    高波动票在计划生成后常沿趋势上冲/回踩：基础容差之外，按波动代理非对称
    放宽（上沿更宽），减少 ``price_outside_entry_band`` 踏空；脏计划仍由中轴
    倍率 ``MAX_ENTRY_PLAN_PRICE_RATIO`` 兜底。
    """
    if entry_low is None or entry_high is None:
        return False, "missing_entry_plan"
    price = float(current_price)
    low = float(entry_low)
    high = float(entry_high)
    if price <= 0 or low <= 0 or high <= 0:
        return False, "invalid_entry_plan"
    if low > high:
        low, high = high, low
    base_tol = float(ENTRY_BAND_TOLERANCE if tolerance is None else tolerance)
    vol = _entry_band_vol_proxy(low, high, atr_pct=atr_pct)
    tol_cap = float(ENTRY_BAND_TOL_MAX)
    if tolerance is None and vol > 0:
        tol_down = max(base_tol, min(tol_cap, vol * float(ENTRY_BAND_VOL_DOWNSIDE_MULT)))
        tol_up = max(base_tol, min(tol_cap, vol * float(ENTRY_BAND_VOL_UPSIDE_MULT)))
    else:
        tol_down = tol_up = max(0.0, base_tol)
    band_low = low * (1.0 - tol_down)
    band_high = high * (1.0 + tol_up)
    if price < band_low or price > band_high:
        return False, "price_outside_entry_band"

    mid = (low + high) / 2.0
    ratio_cap = float(MAX_ENTRY_PLAN_PRICE_RATIO if max_plan_ratio is None else max_plan_ratio)
    if mid > 0 and ratio_cap > 1.0:
        ratio = max(price / mid, mid / price)
        if ratio > ratio_cap:
            return False, "entry_plan_price_mismatch"
    return True, "ok"


def allowed_signal_snapshot_dates(
    market: str,
    *,
    max_age_sessions: int | None = None,
    as_of: date | None = None,
) -> set[str]:
    """允许的信号 snapshot_date：当日（若为交易日）+ 往前 max_age_sessions 个交易日。"""
    from src.platform.scheduling.trading_calendar import _now_in_market_tz, is_trading_day

    age = int(MAX_SIGNAL_AGE_SESSIONS if max_age_sessions is None else max_age_sessions)
    age = max(0, age)
    cursor = as_of or _now_in_market_tz(market).date()
    allowed: set[str] = set()
    found = 0
    need = age + 1
    for _ in range(20):
        if is_trading_day(market, cursor):
            allowed.add(cursor.isoformat())
            found += 1
            if found >= need:
                break
        cursor -= timedelta(days=1)
    return allowed


def signal_snapshot_is_fresh(
    snapshot_date: str | None,
    market: str,
    *,
    max_age_sessions: int | None = None,
    as_of: date | None = None,
) -> tuple[bool, str]:
    """信号快照是否足够新。"""
    snap = (snapshot_date or "").strip()
    if not snap:
        return False, "missing_snapshot_date"
    allowed = allowed_signal_snapshot_dates(
        market, max_age_sessions=max_age_sessions, as_of=as_of
    )
    if snap not in allowed:
        return False, "signal_stale"
    return True, "ok"


def signal_entry_score(sig: StrategySignalRun) -> float:
    """入场门禁用的跨日可比分数。

    可执行行的 rank_score 已被重映射为当日同市场百分位（恒在 75~100），拿它比阈值等于不设门槛；
    这里优先读未封顶的 absolute_score（或盘前预演行的 composite_score），缺失时回退 rank_score。
    """
    payload = sig.payload if isinstance(sig.payload, dict) else {}
    absolute = _safe_float(payload.get("absolute_score"))
    if absolute is None:
        breakdown = payload.get("score_breakdown")
        if isinstance(breakdown, dict):
            absolute = _safe_float(breakdown.get("absolute_score"))
            if absolute is None:
                absolute = _safe_float(breakdown.get("composite_score"))
    if absolute is None:
        return float(sig.rank_score or 0.0)
    return absolute


def signal_passes_entry_gate(
    sig: StrategySignalRun, *, allow_preview: bool = False
) -> tuple[bool, str]:
    """判断信号是否满足模拟盘自动建仓门禁。

    硬条件：active + actionable + buy/add + 有入场区间 + 跨日分数达标 + 快照时效。
    软条件（默认开启）：payload 里需有至少 1 条与个股直接相关的新闻、新闻偏向不为利空、
    事件分达标；技术面 catalyst_score 不加分冒充新闻。
    当 allow_preview=True（如 09:20 盘前计划通知）且为盘前预演信号（preview=True）时，
    因策略层 _is_actionable 刻意将 preview 标为 False，这里改为直接校验计划质量与新闻门禁。
    """
    status = (sig.status or "").strip().lower()
    if status != "active":
        return False, "status_not_active"
    payload = sig.payload if isinstance(sig.payload, dict) else {}
    is_preview = bool(payload.get("preview"))
    if is_preview:
        if not allow_preview:
            return False, "premarket_preview"
        if payload.get("news_gate") == "missing_direct_news":
            return False, "not_actionable"
        from src.modules.strategy.scoring_config import MIN_PLAN_QUALITY_FOR_ACTIVE

        plan_quality = getattr(sig, "plan_quality", None)
        if plan_quality is not None and int(plan_quality) < int(MIN_PLAN_QUALITY_FOR_ACTIVE):
            return False, "not_actionable"
    elif not bool(getattr(sig, "actionable", False)):
        return False, "not_actionable"
    action = (sig.action or "").strip().lower()
    if action not in ("buy", "add"):
        return False, "action_not_entry"
    if sig.entry_low is None or sig.entry_high is None:
        return False, "missing_entry_plan"
    if signal_entry_score(sig) < float(MIN_RANK_SCORE_FOR_ENTRY):
        return False, "rank_below_threshold"

    market = (sig.stock_market or "CN").strip().upper() or "CN"
    fresh_ok, fresh_reason = signal_snapshot_is_fresh(sig.snapshot_date, market)
    if not fresh_ok:
        return False, fresh_reason

    if not REQUIRE_NEWS_CATALYST:
        return True, "ok"

    news_metric = payload.get("news_metric") if isinstance(payload.get("news_metric"), dict) else {}
    news_gate = str(payload.get("news_gate") or "").strip()
    if int(news_metric.get("direct_news_count") or 0) < 1:
        # 与策略层对齐：news_count=0 的覆盖空洞（news_data_missing）fail-open；
        # 有新闻但不直接（missing_direct_news）仍硬拒。
        if news_gate == "news_data_missing":
            return True, "ok"
        return False, "missing_news_catalyst"
    event_bias = float(news_metric.get("event_bias") or 0.0)
    if event_bias < float(MIN_EVENT_BIAS_FOR_ENTRY):
        return False, "bearish_news"
    if MIN_EVENT_SCORE_FOR_ENTRY > 0:
        event_score = float(news_metric.get("event_score") or 0.0)
        if event_score < float(MIN_EVENT_SCORE_FOR_ENTRY):
            return False, "weak_news_catalyst"
    return True, "ok"


def quote_passes_tape_gate(
    quote: dict | None,
    symbol: str,
    market: str,
    *,
    strategy_code: str = "",
    strategy_tags: list | None = None,
) -> tuple[bool, str]:
    """现价盘口：接近涨停或成交额过低则不开仓。缺涨跌幅/成交额不拦。

    回踩（pullback）策略允许绿盘/平盘确认（高开回落是常见形态），但仍拒绝大跌砸盘。
    """
    from src.modules.strategy.entry_candidates import overheat_change_pct

    q = quote or {}
    mkt = (market or "CN").strip().upper() or "CN"
    pct = _safe_float(q.get("change_pct"))
    if mkt == "CN" and pct is not None and pct >= float(overheat_change_pct(symbol)):
        return False, "near_limit_up"
    tags = {str(x).strip().lower() for x in (strategy_tags or []) if x}
    code = (strategy_code or "").strip().lower()
    is_pullback = "pullback" in tags or code == "pullback" or "pullback" in code
    if pct is not None and pct <= 0:
        if is_pullback:
            # 回踩允许小幅绿盘；跌幅过深仍视为未确认/过弱
            if pct <= -5.0:
                return False, "intraday_weak"
        else:
            return False, "intraday_unconfirmed"
    turnover = _safe_float(q.get("turnover"))
    floors = {"CN": MIN_TURNOVER_CN}
    floor = float(floors.get(mkt) or 0.0)
    if turnover is not None and floor > 0 and turnover < floor:
        return False, "low_liquidity"
    return True, "ok"


def quote_sell_block_reason(
    quote: dict | None,
    symbol: str,
    market: str,
) -> str | None:
    """盘口是否允许卖出：零成交（停牌）或 A 股封跌停时无法成交。缺字段不拦。"""
    from src.modules.strategy.entry_candidates import cn_limit_pct

    q = quote or {}
    volume = _safe_float(q.get("volume"))
    if volume is not None and volume <= 0:
        return "no_volume"
    if (market or "CN").strip().upper() != "CN":
        return None
    prev_close = _safe_float(q.get("prev_close"))
    price = _safe_float(q.get("current_price"))
    if prev_close is None or prev_close <= 0 or price is None:
        return None
    limit_down = round(prev_close * (1 - cn_limit_pct(symbol) / 100.0), 2)
    if price <= limit_down:
        return "limit_down"
    return None


class PaperTradingEngine:
    """模拟盘扫描引擎。"""

    def __init__(self) -> None:
        self._scan_running = False
        self._scan_requested = False
        self._last_breaker_log_key: tuple[str, str] | None = None
        self._last_entry_filter_sig: tuple[int, int] | None = None
        self._last_entry_skip_reasons: dict[tuple[str, str], str] = {}

    def _get_or_create_account(self, db: Session) -> PaperTradingAccount:
        account = db.query(PaperTradingAccount).first()
        if not account:
            account = PaperTradingAccount(
                initial_capital=1000000.0,
                current_capital=1000000.0,
                peak_capital=1000000.0,
            )
            db.add(account)
            db.commit()
            db.refresh(account)
        return account

    def _fetch_quotes_map(self, symbols_markets: list[tuple[str, str]]) -> dict[tuple[str, str], dict]:
        """批量获取报价，返回 {(market, symbol): quote_dict}

        通过 QuoteOrchestrator 调度,支持多 provider 主备故障转移。
        """
        grouped: dict[MarketCode, list[str]] = {}
        for symbol, market in symbols_markets:
            mc = _to_market(market)
            grouped.setdefault(mc, []).append(symbol)

        out: dict[tuple[str, str], dict] = {}
        for market, symbols in grouped.items():
            if not symbols:
                continue
            rows = md_quote_rows(symbols, market.value)
            by_symbol = {str(r.get("symbol")): r for r in rows}
            for sym in symbols:
                q = by_symbol.get(sym)
                if q:
                    out[(market.value, sym)] = q
        return out

    def _check_entries(
        self, db: Session, account: PaperTradingAccount,
    ) -> tuple[int, set[tuple[str, str]], list[tuple[PaperTradingPosition, StrategySignalRun | None]]]:
        """检查可入场的策略信号，自动建仓。返回 (建仓数, 新建仓股票key集合, 建仓事件列表)。"""
        active_markets = [
            market for market in ALL_MARKETS
            if _is_trading_time(market) and entry_window_open(market)
        ]
        if not active_markets:
            return 0, set(), []
        # 按投资比例排除不投入（比例为 0）的市场
        alloc = market_allocations_or_default(account)
        target_markets = [m for m in active_markets if alloc.get(m, 0.0) > 0]
        if not target_markets:
            return 0, set(), []

        # 账户级日内熔断：当日已实现亏损超限或连续止损达上限时暂停新开仓（平仓风控不受影响）
        tripped, trip_reason = check_daily_entry_circuit_breaker(db, account, target_markets)
        if tripped:
            today_key = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
            log_key = (today_key, str(trip_reason or ""))
            if self._last_breaker_log_key != log_key:
                self._last_breaker_log_key = log_key
                logger.warning("[模拟盘] 触发日内熔断，本轮暂停新开仓: reason=%s", trip_reason)
            else:
                logger.debug("[模拟盘] 仍处于日内熔断中，本轮暂停新开仓: reason=%s", trip_reason)
            return 0, set(), []
        self._last_breaker_log_key = None
        allowed_dates: set[str] = set()
        for m in target_markets:
            allowed_dates.update(allowed_signal_snapshot_dates(m))
        if not allowed_dates:
            return 0, set(), []
        # SQL 先按有效快照日期窗口过滤并放宽上限（避免大量无新闻热榜策略行把有直接新闻
        # 的标的截断在 limit(80) 之外），内存中再按 (快照日, 是否有直接新闻, 跨日绝对分) 精选。
        signals = (
            db.query(StrategySignalRun)
            .filter(
                StrategySignalRun.status == "active",
                StrategySignalRun.actionable.is_(True),
                StrategySignalRun.stock_market.in_(target_markets),
                StrategySignalRun.snapshot_date.in_(sorted(allowed_dates)),
                StrategySignalRun.action.in_(["buy", "add"]),
                StrategySignalRun.entry_low.isnot(None),
                StrategySignalRun.entry_high.isnot(None),
            )
            .order_by(StrategySignalRun.snapshot_date.desc(), StrategySignalRun.rank_score.desc())
            .limit(400)
            .all()
        )
        # 同只股票多条策略行共享同一个百分位 rank_score；按跨日 absolute_score 排序可保证
        # 每只股票选中最强策略行（不因物理行序错降仓位档位），且有直接新闻标的优先评估。
        def _entry_rank_key(sig: StrategySignalRun) -> tuple[str, int, float, float]:
            payload = sig.payload if isinstance(sig.payload, dict) else {}
            nm = payload.get("news_metric") if isinstance(payload.get("news_metric"), dict) else {}
            has_direct = 1 if int(nm.get("direct_news_count") or 0) >= 1 else 0
            return (
                sig.snapshot_date or "",
                has_direct,
                signal_entry_score(sig),
                float(sig.rank_score or 0.0),
            )

        signals.sort(key=_entry_rank_key, reverse=True)
        entry_events: list[tuple[PaperTradingPosition, StrategySignalRun | None]] = []
        new_keys: set[tuple[str, str]] = set()
        if not signals:
            return 0, new_keys, entry_events

        # 已有 open position 的股票
        open_keys = set()
        open_positions = (
            db.query(PaperTradingPosition)
            .filter(PaperTradingPosition.status == "open")
            .all()
        )
        sector_counts: dict[str, int] = {}
        for p in open_positions:
            open_keys.add((p.stock_symbol, p.stock_market))
            bucket = industry_bucket(p.stock_symbol, p.stock_name)
            sector_counts[bucket] = sector_counts.get(bucket, 0) + 1

        entry_limit = min(int(MAX_ENTRIES_PER_SCAN), int(MAX_OPEN_POSITIONS) - len(open_positions))
        if entry_limit <= 0:
            return 0, new_keys, entry_events
        # 大盘环境自适应仓位缩放：熊市/弱势大盘自动收紧有效总敞口上限与单票预算
        regime_mult_by_market: dict[str, tuple[float, str]] = {
            m: market_regime_multiplier(db, m, max(allowed_dates) if allowed_dates else None)
            for m in target_markets
        }
        exposure_mult = min(
            (mult for mult, _ in regime_mult_by_market.values()),
            default=1.0,
        )
        effective_exposure_cap = float(MAX_TOTAL_EXPOSURE) * exposure_mult
        exposure_room = (
            account.initial_capital * effective_exposure_cap
            - sum(position_buy_cost(p) for p in open_positions)
        )
        if exposure_room <= 0:
            if exposure_mult < 1.0:
                logger.info(
                    "[模拟盘] 大盘弱势收紧总敞口上限(%.0f%% -> %.0f%%)，暂停新开仓",
                    float(MAX_TOTAL_EXPOSURE) * 100.0,
                    effective_exposure_cap * 100.0,
                )
            return 0, new_keys, entry_events

        # 平仓冷却：近 REENTRY_COOLDOWN_SESSIONS 个交易日内平过仓的股票不再买入
        cooling: set[tuple[str, str]] = set()
        if REENTRY_COOLDOWN_SESSIONS > 0:
            now = _utc_now()
            recent = (
                db.query(PaperTradingTrade.stock_symbol, PaperTradingTrade.stock_market, PaperTradingTrade.closed_at)
                .filter(PaperTradingTrade.closed_at >= (now - timedelta(days=14)).replace(tzinfo=None))
                .all()
            )
            for sym, mkt, closed_at in recent:
                if closed_at and trading_days_held(mkt, closed_at, now) < REENTRY_COOLDOWN_SESSIONS:
                    cooling.add((sym, mkt))

        # 收集需要报价的信号（去重：同股票只取 rank_score 最高的一条；过门禁才入队）
        candidates = []
        seen = set()
        skipped_gate = 0
        for sig in signals:
            key = (sig.stock_symbol, sig.stock_market)
            if key in open_keys or key in cooling:
                continue
            if key in seen:
                continue
            bucket = industry_bucket(sig.stock_symbol, sig.stock_name)
            if sector_counts.get(bucket, 0) >= _sector_cap_for(bucket):
                skipped_gate += 1
                logger.info(
                    "[模拟盘] 跳过入场 %s:%s reason=sector_cap sector=%s",
                    sig.stock_market,
                    sig.stock_symbol,
                    bucket,
                )
                continue
            ok, reason = signal_passes_entry_gate(sig)
            if not ok:
                skipped_gate += 1
                logger.debug(
                    "[模拟盘] 跳过入场 %s:%s reason=%s score=%.1f",
                    sig.stock_market,
                    sig.stock_symbol,
                    reason,
                    signal_entry_score(sig),
                )
                continue
            seen.add(key)
            candidates.append(sig)

        if skipped_gate:
            filter_sig = (skipped_gate, len(candidates))
            if self._last_entry_filter_sig != filter_sig:
                self._last_entry_filter_sig = filter_sig
                logger.info(
                    "[模拟盘] 入场门禁过滤: skipped=%s kept=%s min_rank=%.1f require_news=%s",
                    skipped_gate,
                    len(candidates),
                    float(MIN_RANK_SCORE_FOR_ENTRY),
                    bool(REQUIRE_NEWS_CATALYST),
                )
            else:
                logger.debug(
                    "[模拟盘] 入场门禁过滤（无变化）: skipped=%s kept=%s",
                    skipped_gate,
                    len(candidates),
                )
        else:
            self._last_entry_filter_sig = None

        if not candidates:
            return 0, new_keys, entry_events

        # 批量获取报价
        syms = [(s.stock_symbol, s.stock_market) for s in candidates]
        quotes = self._fetch_quotes_map(syms)

        # 预算各市场可用现金（建仓时按市场子池逐笔扣减）
        market_cash = {m: market_available_cash(db, account, m, alloc) for m in ALL_MARKETS}

        opened = 0
        for sig in candidates:
            if opened >= entry_limit:
                break
            if not _is_trading_time(sig.stock_market):
                continue
            # 高弹性板开盘缓冲更长：市场级已过基础 15 分钟后，20cm/30cm 仍可能被拦住到 30 分钟。
            if not entry_window_open(sig.stock_market, symbol=sig.stock_symbol):
                key = (sig.stock_market, sig.stock_symbol)
                delay = entry_open_delay_minutes(sig.stock_symbol, sig.stock_market)
                skip_lvl = (
                    logging.INFO
                    if self._last_entry_skip_reasons.get(key) != "entry_open_delay"
                    else logging.DEBUG
                )
                self._last_entry_skip_reasons[key] = "entry_open_delay"
                logger.log(
                    skip_lvl,
                    "[模拟盘] 跳过入场 %s:%s reason=entry_open_delay delay=%smin",
                    sig.stock_market,
                    sig.stock_symbol,
                    delay,
                )
                continue
            key = (sig.stock_market, sig.stock_symbol)
            quote = quotes.get(key)
            if not quote or not quote_date_is_current(sig.stock_market, quote):
                continue
            current_price = _safe_float(quote.get("current_price"))
            if current_price is None or current_price <= 0:
                continue

            payload = sig.payload if isinstance(sig.payload, dict) else {}
            atr_pct = _safe_float(payload.get("atr_pct"))
            if atr_pct is None:
                breakdown = payload.get("score_breakdown")
                if isinstance(breakdown, dict):
                    atr_pct = _safe_float(breakdown.get("atr_pct"))
            band_ok, band_reason = price_passes_entry_band(
                current_price,
                sig.entry_low,
                sig.entry_high,
                atr_pct=atr_pct,
            )
            if not band_ok:
                skip_lvl = (
                    logging.INFO
                    if self._last_entry_skip_reasons.get(key) != band_reason
                    else logging.DEBUG
                )
                self._last_entry_skip_reasons[key] = band_reason
                logger.log(
                    skip_lvl,
                    "[模拟盘] 跳过入场 %s:%s reason=%s price=%.4f band=%.4f-%.4f",
                    sig.stock_market,
                    sig.stock_symbol,
                    band_reason,
                    current_price,
                    float(sig.entry_low or 0.0),
                    float(sig.entry_high or 0.0),
                )
                continue
            payload_tags = payload.get("strategy_tags")
            if not isinstance(payload_tags, list):
                payload_tags = []
            tape_ok, tape_reason = quote_passes_tape_gate(
                quote,
                sig.stock_symbol,
                sig.stock_market,
                strategy_code=str(sig.strategy_code or ""),
                strategy_tags=payload_tags,
            )
            if not tape_ok:
                skip_lvl = (
                    logging.INFO
                    if self._last_entry_skip_reasons.get(key) != tape_reason
                    else logging.DEBUG
                )
                self._last_entry_skip_reasons[key] = tape_reason
                logger.log(
                    skip_lvl,
                    "[模拟盘] 跳过入场 %s:%s reason=%s change_pct=%s turnover=%s",
                    sig.stock_market,
                    sig.stock_symbol,
                    tape_reason,
                    quote.get("change_pct"),
                    quote.get("turnover"),
                )
                continue
            self._last_entry_skip_reasons.pop(key, None)

            # 用当前市价入场
            entry_price = current_price
            mkt = sig.stock_market
            if alloc.get(mkt, 0.0) <= 0:
                continue  # 该市场比例为 0，不投入
            bucket = industry_bucket(sig.stock_symbol, sig.stock_name)
            if sector_counts.get(bucket, 0) >= _sector_cap_for(bucket):
                logger.info(
                    "[模拟盘] 跳过入场 %s:%s reason=sector_cap sector=%s",
                    sig.stock_market,
                    sig.stock_symbol,
                    bucket,
                )
                continue
            avail = min(market_cash.get(mkt, 0.0), exposure_room)

            # 仓位管理:按跨日可比绝对分（与入场门禁同口径）分配该市场预算，
            # 并叠加大盘环境缩放系数（熊市自动降仓），避免弱势环境重仓接飞刀。
            regime_mult, _ = regime_mult_by_market.get(mkt, (1.0, "neutral"))
            market_budget = account.initial_capital * alloc.get(mkt, 0.0) * regime_mult
            quantity = _compute_quantity(
                rank_score=signal_entry_score(sig),
                market_budget=market_budget,
                price=entry_price,
                available_cash=avail,
                cost_model=COST_MODEL,
                lot=lot_size(sig.stock_symbol, sig.stock_market),
            )
            if quantity <= 0:
                continue  # 子池额度不足以买入最小一手

            # 含交易成本的实际买入流出
            buy_fill = COST_MODEL.fill("buy", entry_price, quantity)
            buy_outlay = -buy_fill.cash_delta

            # 基于入场价计算止损/止盈
            # 优先用信号的止损/止盈比例，否则用默认 -8%/+15%
            stop_loss = sig.stop_loss
            target_price = sig.target_price
            if stop_loss and sig.entry_low and sig.entry_low > 0:
                # 保留信号的止损比例，映射到实际入场价
                orig_mid = (sig.entry_low + (sig.entry_high or sig.entry_low)) / 2
                if orig_mid > 0:
                    stop_ratio = (stop_loss - orig_mid) / orig_mid
                    target_ratio = ((target_price - orig_mid) / orig_mid) if target_price else 0.15
                    stop_loss = round(entry_price * (1 + stop_ratio), 4)
                    target_price = round(entry_price * (1 + target_ratio), 4) if target_price else None
            stop_loss, target_price = clamp_exit_levels(entry_price, stop_loss, target_price)

            entry_snap = entry_snapshot_from_signal(sig)
            pos = PaperTradingPosition(
                stock_symbol=sig.stock_symbol,
                stock_market=sig.stock_market,
                stock_name=sig.stock_name or "",
                quantity=quantity,
                entry_price=entry_price,
                stop_loss=stop_loss,
                target_price=target_price,
                current_price=current_price,
                highest_price=entry_price,
                unrealized_pnl=0.0,
                status="open",
                signal_run_id=sig.id,
                signal_snapshot_date=sig.snapshot_date or "",
                signal_action=sig.action or "",
                strategy_code=sig.strategy_code or "",
                strategy_name=entry_snap["strategy_name"],
                entry_signal=entry_snap["entry_signal"],
                entry_reason=entry_snap["entry_reason"],
                opened_at=_utc_now(),
                settlement_date=settlement_date(sig.stock_market, _utc_now()),
            )
            db.add(pos)
            account.current_capital -= buy_outlay
            if mkt == "CN":
                consume_cn_proceeds(db, buy_outlay, now=_utc_now())
            market_cash[mkt] = market_cash.get(mkt, 0.0) - buy_outlay
            exposure_room -= buy_outlay
            # A different market's cached limit must also reflect this outlay.
            for other in ALL_MARKETS:
                if other != mkt:
                    market_cash[other] = min(market_cash[other], buying_power(
                        db, account.current_capital, other, now=_utc_now(), all_markets=True))
            open_keys.add((sig.stock_symbol, sig.stock_market))
            new_keys.add((sig.stock_symbol, sig.stock_market))
            filled_bucket = industry_bucket(sig.stock_symbol, sig.stock_name)
            sector_counts[filled_bucket] = sector_counts.get(filled_bucket, 0) + 1
            entry_events.append((pos, sig))
            opened += 1
            logger.info(
                "[模拟盘] 建仓: %s %s @ %.2f x%d, 止损=%.2f, 止盈=%s, 买入费=%.2f, 策略=%s",
                sig.stock_name or sig.stock_symbol,
                sig.stock_market,
                entry_price,
                quantity,
                stop_loss or 0,
                target_price or "无",
                buy_fill.explicit_fees + buy_fill.slippage_cost,
                sig.strategy_code,
            )

        if opened > 0:
            db.commit()
        return opened, new_keys, entry_events

    def _close_position(
        self,
        db: Session,
        account: PaperTradingAccount,
        pos: PaperTradingPosition,
        exit_price: float,
        exit_reason: str,
    ) -> PaperTradingTrade:
        """平仓单个持仓，返回交易记录。"""
        now = _utc_now()
        block = sell_block_reason(pos, now=now)
        if block:
            raise ValueError(block)
        # 含交易成本的净盈亏:卖出净回收 − 建仓含费投入(与建仓口径一致,资金守恒)
        buy_cost = -COST_MODEL.fill("buy", pos.entry_price, pos.quantity).cash_delta
        sell_fill = COST_MODEL.fill("sell", exit_price, pos.quantity)
        sell_proceeds = sell_fill.cash_delta
        pnl = round(sell_proceeds - buy_cost, 4)
        pnl_pct = (pnl / buy_cost * 100) if buy_cost > 0 else 0.0

        # 与时间止损同口径：按市场交易日计，避免长假把持仓天数撑大
        holding_days = trading_days_held(pos.stock_market, pos.opened_at, now) if pos.opened_at else 0

        trade = PaperTradingTrade(
            stock_symbol=pos.stock_symbol,
            stock_market=pos.stock_market,
            stock_name=pos.stock_name or "",
            quantity=pos.quantity,
            entry_price=pos.entry_price,
            exit_price=exit_price,
            pnl=pnl,
            pnl_pct=round(pnl_pct, 2),
            exit_reason=exit_reason,
            signal_run_id=pos.signal_run_id,
            signal_snapshot_date=pos.signal_snapshot_date or "",
            strategy_code=pos.strategy_code or "",
            holding_days=holding_days,
            opened_at=pos.opened_at,
            closed_at=now,
        )
        db.add(trade)

        pos.status = "closed"
        pos.closed_at = now
        pos.current_price = exit_price
        pos.unrealized_pnl = pnl

        # 回收资金(卖出净回收,已扣卖出费)
        account.current_capital += sell_proceeds
        record_sale(db, trade, sell_proceeds)
        account.total_pnl += pnl
        account.total_trades += 1
        if pnl > 0:
            account.winning_trades += 1

        logger.info(
            "[模拟盘] 平仓: %s %s @ %.2f, 盈亏=%.2f (%.2f%%), 原因=%s",
            pos.stock_name or pos.stock_symbol,
            pos.stock_market,
            exit_price,
            pnl,
            pnl_pct,
            exit_reason,
        )
        return trade

    def _prefetch_exit_context(
        self,
        db: Session,
        positions: list[PaperTradingPosition],
        now: datetime,
    ) -> tuple[
        dict[tuple[str, str, str], dict[str, Any]],
        dict[int, int],
        dict[int, str],
        list[MarketNews],
    ]:
        """一次性批量预取平仓检查所需的信号状态、持仓天数上限与 CN 重大利空新闻。

        信号按 ``(symbol, market, strategy_code)`` 取最新快照，与建仓策略对齐，
        避免多策略同股时误平 / 漏判。
        """
        latest_signals: dict[tuple[str, str, str], dict[str, Any]] = {}
        holding_days_map: dict[int, int] = {}
        run_strategy_map: dict[int, str] = {}
        bearish_rows: list[MarketNews] = []

        signal_positions = [p for p in positions if p.signal_run_id]
        run_ids = sorted({int(p.signal_run_id) for p in signal_positions if p.signal_run_id})
        cn_symbols = sorted(
            {
                (p.stock_symbol or "").strip().upper()
                for p in positions
                if (p.stock_market or "CN").strip().upper() == "CN"
                and (p.stock_symbol or "").strip()
            }
        )

        with db.no_autoflush:
            if run_ids:
                for rid, hdays, scode in (
                    db.query(
                        StrategySignalRun.id,
                        StrategySignalRun.holding_days,
                        StrategySignalRun.strategy_code,
                    )
                    .filter(StrategySignalRun.id.in_(run_ids))
                    .all()
                ):
                    if hdays and int(hdays) > 0:
                        holding_days_map[int(rid)] = int(hdays)
                    if scode:
                        run_strategy_map[int(rid)] = str(scode)

            if signal_positions:
                sig_syms = sorted({p.stock_symbol for p in signal_positions if p.stock_symbol})
                sig_mkts = sorted({p.stock_market for p in signal_positions if p.stock_market})
                min_snaps = [p.signal_snapshot_date for p in signal_positions if p.signal_snapshot_date]
                sig_q = db.query(
                    StrategySignalRun.stock_symbol,
                    StrategySignalRun.stock_market,
                    StrategySignalRun.strategy_code,
                    StrategySignalRun.snapshot_date,
                    StrategySignalRun.action,
                    StrategySignalRun.status,
                    StrategySignalRun.actionable,
                    StrategySignalRun.action_label,
                ).filter(
                    StrategySignalRun.stock_symbol.in_(sig_syms),
                    StrategySignalRun.stock_market.in_(sig_mkts),
                )
                if min_snaps and len(min_snaps) == len(signal_positions):
                    sig_q = sig_q.filter(StrategySignalRun.snapshot_date >= min(min_snaps))
                for sym, mkt, scode, snap, action, status, actionable, action_label in sig_q.all():
                    if not snap:
                        continue
                    k = (sym, mkt, (scode or "").strip())
                    cur = latest_signals.get(k)
                    if cur is None or snap > cur["snapshot_date"]:
                        latest_signals[k] = {
                            "snapshot_date": snap,
                            "action": action or "",
                            "status": status or "",
                            "actionable": bool(actionable),
                            "action_label": action_label or "",
                        }

            if NEWS_BEARISH_EXIT_ENABLED and cn_symbols:
                window_start = now - timedelta(hours=NEWS_BEARISH_EXIT_LOOKBACK_HOURS)
                window_start_naive = window_start.astimezone(timezone.utc).replace(tzinfo=None)
                like_clauses = []
                for sym in cn_symbols:
                    pat = f"%{sym}%"
                    like_clauses.append(MarketNews.digest.like(pat))
                    like_clauses.append(cast(MarketNews.relations_stocks, String).like(pat))
                bearish_rows = (
                    db.query(MarketNews)
                    .filter(
                        MarketNews.analyzed == 1,
                        MarketNews.news_time >= window_start_naive,
                        MarketNews.relation_level >= int(NEWS_BEARISH_EXIT_RELATION),
                        MarketNews.bullish_level <= int(NEWS_BEARISH_EXIT_BULLISH),
                        or_(*like_clauses),
                    )
                    .order_by(MarketNews.news_time.desc())
                    .limit(max(80, len(cn_symbols) * 40))
                    .all()
                )
        return latest_signals, holding_days_map, run_strategy_map, bearish_rows

    def _check_exits(
        self, db: Session, account: PaperTradingAccount, skip_keys: set[tuple[str, str]] | None = None,
    ) -> tuple[int, list[tuple[PaperTradingPosition, PaperTradingTrade]]]:
        """检查持仓止损/止盈/信号反转，自动平仓。skip_keys 中的股票跳过（本轮新建仓）。

        午休（break）也跑：纸面按最近有效价做风控；入场仍只在 continuous trading。
        报价过期时降级：仍允许硬止损与重大利空离场，跳过依赖即时盘口的止盈/移动止损等。
        """
        exit_events: list[tuple[PaperTradingPosition, PaperTradingTrade]] = []
        active_markets = [market for market in ALL_MARKETS if _is_exit_session(market)]
        if not active_markets:
            return 0, exit_events
        positions = (
            db.query(PaperTradingPosition)
            .filter(PaperTradingPosition.status == "open", PaperTradingPosition.stock_market.in_(active_markets))
            .all()
        )
        if not positions:
            return 0, exit_events

        # 批量获取报价 + 一次性预取平仓检查所需上下文（消除持仓循环内 N+1 查库）
        syms = [(p.stock_symbol, p.stock_market) for p in positions]
        quotes = self._fetch_quotes_map(syms)
        now_utc = _utc_now()
        latest_signals, holding_days_map, run_strategy_map, prefetched_bearish = (
            self._prefetch_exit_context(db, positions, now_utc)
        )

        closed = 0
        for pos in positions:
            if not _is_exit_session(pos.stock_market):
                continue
            # 跳过本轮刚建仓的持仓
            if skip_keys and (pos.stock_symbol, pos.stock_market) in skip_keys:
                continue
            key = (pos.stock_market, pos.stock_symbol)
            quote = quotes.get(key)
            quote_fresh = bool(
                quote and quote_date_is_current(pos.stock_market, quote)
            )
            current_price = _safe_float((quote or {}).get("current_price")) if quote else None
            if current_price is None or current_price <= 0:
                current_price = _safe_float(pos.current_price) or _safe_float(pos.entry_price)
                quote_fresh = False
            elif not quote_fresh:
                # 有报价但非当日：仍可用于硬止损/利空成交价，不更新最高价主升跟踪
                pass

            if current_price is None or current_price <= 0:
                continue

            # 异常毛刺价 / 疑似除权跳空防护：仅在有较新报价时启用；过期价不因毛刺再拖一轮。
            suspicious_cache = getattr(self, "_suspicious_stop_seen", None)
            if suspicious_cache is None:
                suspicious_cache = {}
                self._suspicious_stop_seen = suspicious_cache
            if quote_fresh and pos.stop_loss and current_price <= pos.stop_loss:
                is_susp, susp_reason = _is_suspicious_stop_quote(pos, current_price, quote)
                if is_susp:
                    pos_key = int(pos.id or 0)
                    now_ts = time.monotonic()
                    first_seen = suspicious_cache.get(pos_key)
                    if first_seen is None or (now_ts - first_seen) > 300.0:
                        suspicious_cache[pos_key] = now_ts
                        logger.warning(
                            "[模拟盘] 疑似异常毛刺/除权报价，暂缓止损等待下轮复核 %s:%s price=%.4f (%s)",
                            pos.stock_market,
                            pos.stock_symbol,
                            current_price,
                            susp_reason,
                        )
                        continue
                    suspicious_cache.pop(pos_key, None)
                elif pos.id is not None:
                    suspicious_cache.pop(int(pos.id), None)
            elif pos.id is not None:
                suspicious_cache.pop(int(pos.id), None)

            # 更新现价、净浮动盈亏；最高价仅在当日有效报价时抬升，避免过期价污染移动止损
            pos.current_price = current_price
            _buy_cost_u = -COST_MODEL.fill("buy", pos.entry_price, pos.quantity).cash_delta
            _sell_u = COST_MODEL.fill("sell", current_price, pos.quantity).cash_delta
            pos.unrealized_pnl = round(_sell_u - _buy_cost_u, 4)
            if quote_fresh and (pos.highest_price is None or current_price > pos.highest_price):
                pos.highest_price = current_price

            # Mark-to-market continues while today's A-share purchase is locked.
            # Every automatic exit shares this guard, including reversal/time exits.
            if sell_block_reason(pos):
                continue
            if quote_fresh:
                tape_block = quote_sell_block_reason(
                    quote, pos.stock_symbol, pos.stock_market
                )
                if tape_block:
                    logger.info(
                        "[模拟盘] 暂不可卖 %s:%s reason=%s price=%.4f",
                        pos.stock_market,
                        pos.stock_symbol,
                        tape_block,
                        current_price,
                    )
                    continue

            # 检查止损（过期行情仍允许，标注 quote_stale_stop 便于复盘）
            if pos.stop_loss and current_price <= pos.stop_loss:
                reason = "stop_loss" if quote_fresh else "quote_stale_stop"
                trade = self._close_position(db, account, pos, current_price, reason)
                exit_events.append((pos, trade))
                closed += 1
                continue

            # 过期行情：硬止损之后只再看重大利空，跳过依赖即时盘口的止盈/跟踪/反转/时间止损
            if not quote_fresh:
                bearish_hit = self._find_bearish_news_exit(
                    db, pos, now_utc, prefetched_rows=prefetched_bearish
                )
                if bearish_hit is not None:
                    logger.info(
                        "[模拟盘] 过期行情下突发重大利空离场 %s:%s news_id=%s",
                        pos.stock_market,
                        pos.stock_symbol,
                        bearish_hit.get("news_id"),
                    )
                    trade = self._close_position(
                        db, account, pos, current_price, "news_bearish"
                    )
                    exit_events.append((pos, trade))
                    closed += 1
                continue

            # 检查止盈
            if pos.target_price and current_price >= pos.target_price:
                trade = self._close_position(db, account, pos, current_price, "target_price")
                exit_events.append((pos, trade))
                closed += 1
                continue

            # 移动止损:浮盈达标后,从持仓最高价回撤超阈值则离场(离场线不低于买入价；20cm/30cm 板块自动放宽)
            trail_line = trailing_stop_line(
                pos.entry_price,
                pos.highest_price or 0.0,
                symbol=pos.stock_symbol or "",
                market=pos.stock_market or "CN",
            )
            if trail_line is not None and current_price <= trail_line:
                trade = self._close_position(db, account, pos, current_price, "trailing_stop")
                exit_events.append((pos, trade))
                closed += 1
                continue

            # 检查信号反转 / 失效：只看建仓策略（strategy_code），避免多策略同股误平。
            if pos.signal_run_id:
                strategy = (pos.strategy_code or "").strip()
                if not strategy and pos.signal_run_id:
                    strategy = (run_strategy_map.get(int(pos.signal_run_id)) or "").strip()
                sig_entry = latest_signals.get(
                    (pos.stock_symbol, pos.stock_market, strategy)
                )
                if sig_entry is not None:
                    latest_snap = sig_entry.get("snapshot_date") or ""
                    if not pos.signal_snapshot_date or latest_snap >= pos.signal_snapshot_date:
                        act = (sig_entry.get("action") or "").strip().lower()
                        if act in REVERSAL_ACTIONS:
                            trade = self._close_position(
                                db, account, pos, current_price, "signal_reversal"
                            )
                            exit_events.append((pos, trade))
                            closed += 1
                            continue
                        if _is_signal_invalidated(
                            sig_entry.get("status"),
                            sig_entry.get("action"),
                            sig_entry.get("action_label"),
                        ):
                            logger.info(
                                "[模拟盘] 建仓信号失效离场 %s:%s strategy=%s status=%s action=%s label=%s",
                                pos.stock_market,
                                pos.stock_symbol,
                                strategy,
                                sig_entry.get("status"),
                                sig_entry.get("action"),
                                (sig_entry.get("action_label") or "")[:40],
                            )
                            trade = self._close_position(
                                db, account, pos, current_price, "signal_invalidated"
                            )
                            exit_events.append((pos, trade))
                            closed += 1
                            continue

            # 检查建仓后突发个股直接重大利空（打通事件驱动 -> 模拟盘风控闭环）
            bearish_hit = self._find_bearish_news_exit(
                db, pos, now_utc, prefetched_rows=prefetched_bearish
            )
            if bearish_hit is not None:
                logger.info(
                    "[模拟盘] 突发重大利空离场 %s:%s news_id=%s relation=%s bullish=%s",
                    pos.stock_market,
                    pos.stock_symbol,
                    bearish_hit.get("news_id"),
                    bearish_hit.get("relation_level"),
                    bearish_hit.get("bullish_level"),
                )
                trade = self._close_position(db, account, pos, current_price, "news_bearish")
                exit_events.append((pos, trade))
                closed += 1
                continue

            # 时间止损:持有超过最大交易日离场(信号天数与机会盘上限取较小值)
            max_days = DEFAULT_TIME_STOP_DAYS
            if pos.signal_run_id:
                sig_hold = holding_days_map.get(int(pos.signal_run_id))
                if sig_hold and sig_hold > 0:
                    max_days = min(sig_hold, int(DEFAULT_TIME_STOP_DAYS))
            if pos.opened_at:
                if trading_days_held(pos.stock_market, pos.opened_at, now_utc) >= max_days:
                    # 强势浮盈且已激活移动止损保护的仓位，交由移动止损自然跟踪主升浪，不机械时间止损
                    if (
                        TIME_STOP_PROTECT_TRAILING
                        and trail_line is not None
                        and current_price > pos.entry_price
                    ):
                        logger.debug(
                            "[模拟盘] 跳过时间止损（移动止损保护盈利趋势中）%s:%s price=%.4f trail=%.4f",
                            pos.stock_market,
                            pos.stock_symbol,
                            current_price,
                            trail_line,
                        )
                        continue
                    trade = self._close_position(db, account, pos, current_price, "time_stop")
                    exit_events.append((pos, trade))
                    closed += 1
                    continue

        self._update_account_metrics(db, account)
        db.commit()
        return closed, exit_events

    def _find_bearish_news_exit(
        self,
        db: Session,
        pos: PaperTradingPosition,
        now: datetime,
        *,
        prefetched_rows: list[MarketNews] | None = None,
    ) -> dict[str, Any] | None:
        """检查持仓建仓后是否出现个股直接重大利空新闻（仅限建仓之后发布的已分析强利空）。"""
        if not NEWS_BEARISH_EXIT_ENABLED:
            return None
        if (pos.stock_market or "CN").strip().upper() != "CN":
            return None
        opened_at = pos.opened_at
        if opened_at is None:
            return None
        opened_utc = (
            opened_at.replace(tzinfo=timezone.utc)
            if opened_at.tzinfo is None
            else opened_at.astimezone(timezone.utc)
        )
        symbol = (pos.stock_symbol or "").strip().upper()
        if not symbol:
            return None
        if prefetched_rows is not None:
            rows = prefetched_rows
        else:
            window_start = now - timedelta(hours=NEWS_BEARISH_EXIT_LOOKBACK_HOURS)
            # SQL 先按近 72h 粗筛，再在 Python 统一转 UTC 严格比较 news_time > opened_utc，
            # 避免 SQLite 中 naive/aware ISO 字符串混存导致漏判或误判。
            window_start_naive = window_start.astimezone(timezone.utc).replace(tzinfo=None)
            with db.no_autoflush:
                # 粗筛：digest / relations_stocks 文本含代码，避免全局 Top-N 漏掉本持仓利空。
                symbol_like = f"%{symbol}%"
                rows = (
                    db.query(MarketNews)
                    .filter(
                        MarketNews.analyzed == 1,
                        MarketNews.news_time >= window_start_naive,
                        MarketNews.relation_level >= int(NEWS_BEARISH_EXIT_RELATION),
                        MarketNews.bullish_level <= int(NEWS_BEARISH_EXIT_BULLISH),
                        or_(
                            MarketNews.digest.like(symbol_like),
                            cast(MarketNews.relations_stocks, String).like(symbol_like),
                        ),
                    )
                    .order_by(MarketNews.news_time.desc())
                    .limit(80)
                    .all()
                )
        for n in rows:
            nt = n.news_time
            if nt is None:
                continue
            nt_utc = (
                nt.replace(tzinfo=timezone.utc)
                if nt.tzinfo is None
                else nt.astimezone(timezone.utc)
            )
            if nt_utc <= opened_utc:
                continue
            rel_items = [x for x in (n.relations_stocks or []) if isinstance(x, dict)]
            codes = {
                str(item.get("code") or "").strip().upper()
                for item in rel_items
                if str(item.get("code") or "").strip()
            }
            if symbol in codes and len(codes) <= NEWS_BEARISH_EXIT_MAX_FANOUT:
                return {
                    "news_id": n.id,
                    "relation_level": int(n.relation_level or 0),
                    "bullish_level": int(n.bullish_level or 0),
                    "digest": str(n.digest or "")[:120],
                }
        return None

    def _update_account_metrics(self, db: Session, account: PaperTradingAccount) -> None:
        """更新账户峰值和最大回撤。"""
        # 计算包含浮动盈亏的总资产
        open_positions = (
            db.query(PaperTradingPosition)
            .filter(PaperTradingPosition.status == "open")
            .all()
        )
        unrealized_total = sum(p.unrealized_pnl or 0 for p in open_positions)
        total_equity = account.current_capital + sum(
            (p.current_price or p.entry_price) * p.quantity for p in open_positions
        )

        if total_equity > account.peak_capital:
            account.peak_capital = total_equity

        if account.peak_capital > 0:
            drawdown = (account.peak_capital - total_equity) / account.peak_capital * 100
            if drawdown > account.max_drawdown_pct:
                account.max_drawdown_pct = round(drawdown, 2)

    @_account_mutation
    def _scan_sync(self) -> dict:
        """同步扫描（在线程中执行）。"""
        db = SessionLocal()
        settled = 0
        closed = 0
        opened = 0
        # 平仓/建仓均在各自检查函数内 commit：先序列化事件，后续 metrics/异常
        # 仍须带回，否则飞书永久漏推已成交的通知。
        serialized_exits: list[dict] = []
        serialized_entries: list[dict] = []
        try:
            account = self._get_or_create_account(db)
            settled = settle_due(db, now=_utc_now())
            db.commit()
            if not account.enabled:
                return {"status": "disabled", "settled": settled}

            # 先检查平仓再检查建仓：旧持仓触发止损/止盈/重大利空平仓后，释放的仓位名额、
            # 板块上限、总敞口与 A 股当日可复用卖出资金可在本轮立即可用，且刚平仓标的会被
            # REENTRY_COOLDOWN_SESSIONS 自动拦住、不会被同轮买回。
            closed, exit_events = self._check_exits(db, account)
            serialized_exits = [
                {"pos_data": _serialize_position(pos), "trade_data": _serialize_trade(trade)}
                for pos, trade in exit_events
            ]
            opened, _new_keys, entry_events = self._check_entries(db, account)
            # 建仓已在 _check_entries 内 commit：立刻序列化，避免后续 metrics 异常丢通知。
            serialized_entries = [
                {"pos_data": _serialize_position(pos), "sig_data": _serialize_signal(sig) if sig else None}
                for pos, sig in entry_events
            ]
            if opened > 0:
                self._update_account_metrics(db, account)
                db.commit()

            return {
                "status": "ok",
                "opened": opened,
                "closed": closed,
                "settled": settled,
                "entry_events": serialized_entries,
                "exit_events": serialized_exits,
            }
        except Exception as e:
            logger.exception(f"[模拟盘] 扫描异常: {e}")
            out: dict = {
                "status": "error",
                "error": str(e),
                "opened": opened,
                "closed": closed,
                "settled": settled,
            }
            if serialized_exits:
                out["exit_events"] = serialized_exits
            if serialized_entries:
                out["entry_events"] = serialized_entries
            return out
        finally:
            db.close()

    async def scan_once(self) -> dict:
        """异步扫描入口；并发唤醒合并为一次完整扫描（尾调用吸收 pending）。"""
        if self._scan_running:
            self._scan_requested = True
            return {"status": "coalesced", "opened": 0, "closed": 0}
        self._scan_running = True
        last: dict = {"status": "ok", "opened": 0, "closed": 0}
        try:
            while True:
                self._scan_requested = False
                last = await asyncio.to_thread(self._scan_sync)
                await self._send_notifications(last)
                if not self._scan_requested:
                    return last
        finally:
            self._scan_running = False

    async def request_scan_soon(self) -> dict:
        """事件驱动合并唤醒：忙则挂起一次尾扫，闲则立即扫。"""
        return await self.scan_once()

    @_account_mutation
    def close_position_manual(self, position_id: int) -> dict:
        """手动平仓。"""
        db = SessionLocal()
        try:
            account = self._get_or_create_account(db)
            pos = (
                db.query(PaperTradingPosition)
                .filter(
                    PaperTradingPosition.id == position_id,
                    PaperTradingPosition.status == "open",
                )
                .first()
            )
            if not pos:
                return {"ok": False, "error": "持仓不存在或已平仓"}

            block = sell_block_reason(pos)
            if block:
                return {"ok": False, "error_code": block, "error": SELL_BLOCK_MESSAGES[block]}

            if not _is_trading_time(pos.stock_market):
                return {"ok": False, "error": "该市场当前非交易时段，无法成交"}

            # 获取最新报价(走 flag 门控的 md_quote_rows,支持故障转移)
            mc = _to_market(pos.stock_market)
            rows = md_quote_rows([pos.stock_symbol], mc.value)

            exit_price = _safe_float(rows[0].get("current_price")) if rows else None
            if not exit_price or exit_price <= 0 or not quote_date_is_current(pos.stock_market, rows[0]):
                return {"ok": False, "error": "暂无有效报价，无法成交"}
            tape_block = quote_sell_block_reason(rows[0], pos.stock_symbol, pos.stock_market)
            if tape_block:
                msg = (
                    "标的当前跌停无法卖出"
                    if tape_block == "limit_down"
                    else "标的停牌或暂无成交量，无法卖出"
                )
                return {"ok": False, "error_code": tape_block, "error": msg}
            if not _is_trading_time(pos.stock_market):
                return {"ok": False, "error": "该市场当前非交易时段，无法成交"}

            trade = self._close_position(db, account, pos, exit_price, "manual")
            settle_due(db, now=_utc_now())
            self._update_account_metrics(db, account)
            db.commit()
            # 序列化后返回，避免 db.close() 后 ORM 对象 detached
            return {
                "ok": True,
                "pos_data": _serialize_position(pos),
                "trade_data": _serialize_trade(trade),
            }
        finally:
            db.close()

    async def close_position_manual_async(self, position_id: int) -> dict:
        """异步手动平仓，含通知。"""
        result = await asyncio.to_thread(self.close_position_manual, position_id)
        if result.get("ok"):
            try:
                from src.modules.paper_trading.paper_trading_notifier import notify_exit
                pos_data = result.pop("pos_data", None)
                trade_data = result.pop("trade_data", None)
                if pos_data and trade_data:
                    await notify_exit(pos_data, trade_data)
            except Exception:
                logger.exception("[模拟盘] 手动平仓通知失败")
        return result

    async def _send_notifications(self, result: dict) -> None:
        """从扫描结果中取出序列化事件，发送通知。"""
        try:
            from src.modules.paper_trading.paper_trading_notifier import notify_entry, notify_exit

            for evt in result.pop("entry_events", []):
                await notify_entry(evt["pos_data"], evt.get("sig_data"))
            for evt in result.pop("exit_events", []):
                await notify_exit(evt["pos_data"], evt["trade_data"])
        except Exception:
            logger.exception("[模拟盘] 通知发送失败")

    @_account_mutation
    def reset_account(self) -> dict:
        """重置模拟盘（清空所有数据）。"""
        db = SessionLocal()
        try:
            db.query(PaperTradingSettlement).delete()
            db.query(PaperTradingPosition).delete()
            db.query(PaperTradingTrade).delete()
            account = db.query(PaperTradingAccount).first()
            if account:
                account.current_capital = account.initial_capital
                account.total_pnl = 0.0
                account.total_trades = 0
                account.winning_trades = 0
                account.max_drawdown_pct = 0.0
                account.peak_capital = account.initial_capital
                account.enabled = True
            db.commit()
            return {"ok": True}
        finally:
            db.close()


ENGINE = PaperTradingEngine()
