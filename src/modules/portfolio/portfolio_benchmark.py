"""组合 vs 基准对比(M2):超额收益 / 信息比率 / 相对回撤 / 绝对回撤 / 波动率 / Beta / 高相关性检测 + 归一化净值曲线。

净值序列由各持仓的日K(KlineCollector,带缓存)按**当前持仓量**重构 —— 近似假设
区间内持仓不变(忽略区间内加减仓),用于"当前这篮子相对大盘"的对比视角。
基准默认沪深300;优先走四源 get_index_klines,异常时兜底腾讯。
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import logging

from src.platform.marketdata.collectors.kline_collector import (
    KlineCollector,
    KlineData,
    get_index_klines,
)
from src.platform.marketdata.collectors.market_http import market_get
from src.platform.marketdata.models import MarketCode

logger = logging.getLogger(__name__)

# 腾讯日K接口(与 kline_collector.TENCENT_KLINE_URL 同源,本地化以解除对其内部符号的依赖)
_TENCENT_KLINE_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"


def _parse_tencent_kline(text: str, tencent_sym: str) -> list[KlineData]:
    """解析腾讯 K 线 JS 变量响应(kline_dayqfq={...})为 KlineData;空/异常返回 []。"""
    if not text or "=" not in text:
        return []
    json_str = text.split("=", 1)[1].strip()
    if json_str.endswith(";"):
        json_str = json_str[:-1]
    try:
        data = json.loads(json_str)
    except Exception:
        return []
    raw_data = data.get("data", {}) if isinstance(data, dict) else {}
    day_data = []
    if isinstance(raw_data, dict):
        stock_data = raw_data.get(tencent_sym, {})
        if isinstance(stock_data, dict):
            day_data = stock_data.get("day") or stock_data.get("qfqday") or []
    elif isinstance(raw_data, list):
        day_data = raw_data
    out: list[KlineData] = []
    for item in day_data or []:
        if len(item) >= 5:
            try:
                out.append(
                    KlineData(
                        date=item[0],
                        open=float(item[1]),
                        close=float(item[2]),
                        high=float(item[3]),
                        low=float(item[4]),
                        volume=float(item[5]) if len(item) > 5 else 0,
                    )
                )
            except Exception:
                continue
    return out


# 常见指数 → (腾讯行情符号, 中文名);指数前缀特殊,不能走 cn_symbol 自动判断
INDEX_TENCENT: dict[str, tuple[str, str]] = {
    "000300": ("sh000300", "沪深300"),
    "000905": ("sh000905", "中证500"),
    "000016": ("sh000016", "上证50"),
    "399006": ("sz399006", "创业板指"),
    "000001": ("sh000001", "上证指数"),
}
DEFAULT_BENCHMARK = "000300"
_ANNUALIZE = 242  # A股年化交易日数


def benchmark_label(code: str) -> str:
    return INDEX_TENCENT.get(code, (code, code))[1]


def compute_benchmark_metrics(
    dates: list[str],
    portfolio_values: list[float],
    benchmark_values: list[float],
    *,
    annualize: int = _ANNUALIZE,
) -> dict | None:
    """两条等长、按日期对齐的净值序列 → 对比指标 + 组合风控指标 + 归一化曲线(归一到 100)。

    无效(长度 <2 / 不等长 / 起点非正)返回 None。
    """
    n = len(portfolio_values)
    if n < 2 or len(benchmark_values) != n or len(dates) != n:
        return None
    p0, b0 = portfolio_values[0], benchmark_values[0]
    if p0 <= 0 or b0 <= 0:
        return None

    pnorm = [v / p0 * 100 for v in portfolio_values]
    bnorm = [v / b0 * 100 for v in benchmark_values]
    port_return = portfolio_values[-1] / p0 - 1
    bench_return = benchmark_values[-1] / b0 - 1

    rp = [portfolio_values[i] / portfolio_values[i - 1] - 1 for i in range(1, n)]
    rb = [benchmark_values[i] / benchmark_values[i - 1] - 1 for i in range(1, n)]
    excess_daily = [a - b for a, b in zip(rp, rb)]
    mean_excess = sum(excess_daily) / len(excess_daily)
    var = sum((x - mean_excess) ** 2 for x in excess_daily) / len(excess_daily)
    std = var**0.5
    info_ratio = (mean_excess / std * (annualize**0.5)) if std > 0 else 0.0

    # 组合自身风险：绝对最大回撤、年化波动率、相对基准 Beta、胜率
    p_peak, port_max_dd = pnorm[0], 0.0
    for pn in pnorm:
        p_peak = max(p_peak, pn)
        port_max_dd = min(port_max_dd, pn / p_peak - 1)

    mean_rp = sum(rp) / len(rp)
    var_rp = sum((x - mean_rp) ** 2 for x in rp) / len(rp)
    ann_vol = (var_rp**0.5) * (annualize**0.5)

    mean_rb = sum(rb) / len(rb)
    var_rb = sum((x - mean_rb) ** 2 for x in rb) / len(rb)
    cov_pb = sum((a - mean_rp) * (b - mean_rb) for a, b in zip(rp, rb)) / len(rp)
    beta = round(cov_pb / var_rb, 2) if var_rb > 1e-12 else None

    win_days = sum(1 for a, b in zip(rp, rb) if a > b)
    win_rate = round(win_days / len(rp) * 100, 1)

    # 相对回撤:组合/基准 归一比值序列的最大回撤
    ratio = [pn / bn for pn, bn in zip(pnorm, bnorm)]
    peak, max_dd = ratio[0], 0.0
    for r in ratio:
        peak = max(peak, r)
        max_dd = min(max_dd, r / peak - 1)

    curve = [
        {"date": d, "portfolio": round(pn, 2), "benchmark": round(bn, 2)}
        for d, pn, bn in zip(dates, pnorm, bnorm)
    ]
    return {
        "portfolio_return": round(port_return * 100, 2),
        "benchmark_return": round(bench_return * 100, 2),
        "excess_return": round((port_return - bench_return) * 100, 2),
        "information_ratio": round(info_ratio, 2),
        "relative_drawdown": round(max_dd * 100, 2),
        "portfolio_max_drawdown": round(port_max_dd * 100, 2),
        "annualized_volatility": round(ann_vol * 100, 2),
        "beta": beta,
        "win_rate_vs_benchmark": win_rate,
        "curve": curve,
        "days": n,
    }


def _fetch_benchmark_series(code: str, days: int) -> tuple[list[str], list[float]]:
    """取基准指数日K → (dates, closes);优先四源 get_index_klines（同花顺/新浪/腾讯/东财），失败返回 ([], [])。"""
    clean_code = str(code or DEFAULT_BENCHMARK).strip()
    try:
        bars = get_index_klines(clean_code, MarketCode.CN, days=max(2, int(days)))
        if bars:
            return [b.date for b in bars], [b.close for b in bars]
    except Exception as e:
        logger.warning("基准指数 %s 四源拉取异常，尝试兜底: %s", clean_code, e)

    tsym = INDEX_TENCENT.get(
        clean_code, (clean_code if clean_code.startswith(("sh", "sz")) else f"sh{clean_code}", clean_code)
    )[0]
    text = market_get(
        _TENCENT_KLINE_URL,
        host_key="web.ifzq.gtimg.cn",
        params={"param": f"{tsym},day,,,{int(days)},qfq", "_var": "kline_dayqfq"},
        min_interval_s=0.15,
        parse="text",
        raise_for_status=False,
        log_label="基准指数",
        symbol=tsym,
    )
    if not text:
        return [], []
    bars = _parse_tencent_kline(text, tsym)
    return [b.date for b in bars], [b.close for b in bars]


def _fetch_holdings_klines(holdings: list[dict], fetch) -> list[tuple[dict, list[KlineData], str]]:
    """并发拉取全部持仓 K 线（<=1 只直接同步执行，>1 只并发提速）。"""
    if len(holdings) <= 1:
        out: list[tuple[dict, list[KlineData], str]] = []
        for h in holdings:
            bars = fetch(h["symbol"], h["market"]) or []
            if bars:
                out.append((h, bars, min(b.date for b in bars)))
        return out

    workers = min(6, len(holdings))
    out = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [(h, pool.submit(fetch, h["symbol"], h["market"])) for h in holdings]
        for h, fut in futures:
            try:
                bars = fut.result() or []
            except Exception:
                bars = []
            if bars:
                out.append((h, bars, min(b.date for b in bars)))
    return out


def _align_holding_window(
    holding_series: list[tuple[dict, list[KlineData], str]],
    bench_dates: list[str],
) -> tuple[list[tuple[dict, list[KlineData], str]], list[str], list[str]]:
    """统一对齐持仓与基准交易日窗口，剔除覆盖极差（坏源/新股）的单只持仓以免一票否决。

    返回: (kept_series, excluded_symbols, aligned_dates)
    """
    if not holding_series or len(bench_dates) < 2:
        return [], [], []
    min_window = min(len(bench_dates), max(10, len(bench_dates) // 2))
    floor_date = bench_dates[-min_window]
    kept = [hs for hs in holding_series if hs[2] <= floor_date]
    excluded = [hs[0]["symbol"] for hs in holding_series if hs[2] > floor_date]
    if not kept:
        return [], excluded, []
    start_date = max(hs[2] for hs in kept)
    dates = [d for d in bench_dates if d >= start_date]
    if len(dates) < 2:
        return [], excluded, []
    return kept, excluded, dates


def _ffill_closes(bars: list[KlineData], dates: list[str]) -> list[float]:
    """把持仓日K前向填充到给定(升序)交易日序列上。dates 均 >= bars 首日。"""
    series = sorted(((b.date, b.close) for b in bars), key=lambda x: x[0])
    out: list[float] = []
    last = series[0][1]
    j = 0
    for d in dates:
        while j < len(series) and series[j][0] <= d:
            last = series[j][1]
            j += 1
        out.append(last)
    return out


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 15 or len(ys) != n:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 1e-12 or vy <= 1e-12:
        return None
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    return cov / ((vx * vy) ** 0.5)


def _compute_high_correlations(
    kept_closes: list[tuple[dict, list[float]]],
    *,
    threshold: float = 0.75,
    min_weight: float = 0.05,
) -> list[dict]:
    """基于已对齐的持仓收盘价计算两两日收益率相关系数，识别权重 >=5% 的高同向波动对（伪分散）。"""
    if len(kept_closes) < 2:
        return []
    total_mv = sum(max(0.0, float(h.get("market_value") or 0.0)) for h, _ in kept_closes)
    eligible: list[tuple[dict, list[float]]] = []
    for h, closes in kept_closes:
        if len(closes) < 16:
            continue
        if total_mv > 0 and float(h.get("market_value") or 0.0) / total_mv < min_weight:
            continue
        rets = [
            (closes[i] / closes[i - 1] - 1.0) if closes[i - 1] > 0 else 0.0
            for i in range(1, len(closes))
        ]
        eligible.append((h, rets))

    pairs: list[dict] = []
    for i in range(len(eligible)):
        hi, ri = eligible[i]
        for j in range(i + 1, len(eligible)):
            hj, rj = eligible[j]
            corr = _pearson(ri, rj)
            if corr is not None and corr >= threshold:
                pairs.append(
                    {
                        "symbol_a": hi["symbol"],
                        "name_a": hi.get("name") or hi["symbol"],
                        "symbol_b": hj["symbol"],
                        "name_b": hj.get("name") or hj["symbol"],
                        "corr": round(corr, 2),
                    }
                )
    pairs.sort(key=lambda x: x["corr"], reverse=True)
    return pairs[:3]


def build_portfolio_benchmark(
    holdings: list[dict],
    *,
    days: int = 60,
    benchmark_code: str = DEFAULT_BENCHMARK,
    kline_fetch=None,
) -> dict | None:
    """holdings: [{symbol, market, quantity, fx}] → 基准对比结果(含归一化曲线 + 风控指标 + 高相关性)。

    kline_fetch(symbol, market) -> list[KlineData];默认用 KlineCollector(带缓存)。
    """
    bench_dates, bench_closes = _fetch_benchmark_series(benchmark_code, days)
    if len(bench_dates) < 2:
        return None

    def _default_fetch(symbol: str, market: str) -> list[KlineData]:
        try:
            return KlineCollector(MarketCode(market)).get_klines(symbol, days=days + 10)
        except Exception:
            return []

    fetch = kline_fetch or _default_fetch

    holding_series = _fetch_holdings_klines(holdings, fetch)
    kept, excluded, dates = _align_holding_window(holding_series, bench_dates)
    if not kept or len(dates) < 2:
        return None

    nav = [0.0] * len(dates)
    kept_closes: list[tuple[dict, list[float]]] = []
    for h, bars, _ in kept:
        closes = _ffill_closes(bars, dates)
        kept_closes.append((h, closes))
        qfx = float(h.get("quantity", 0)) * float(h.get("fx", 1.0))
        for k in range(len(dates)):
            nav[k] += closes[k] * qfx

    bench_map = dict(zip(bench_dates, bench_closes))
    bench_vals = [bench_map[d] for d in dates]
    metrics = compute_benchmark_metrics(dates, nav, bench_vals)
    if metrics:
        metrics["benchmark_code"] = benchmark_code
        metrics["benchmark_label"] = benchmark_label(benchmark_code)
        if excluded:
            # 覆盖不足被剔除的持仓(如坏源/新股),供上层展示"基于 N-x 只计算"
            metrics["excluded"] = excluded
        high_corrs = _compute_high_correlations(kept_closes)
        if high_corrs:
            metrics["high_correlations"] = high_corrs
    return metrics


def build_attribution(
    holdings: list[dict],
    *,
    days: int = 60,
    benchmark_code: str = DEFAULT_BENCHMARK,
    kline_fetch=None,
) -> list[dict]:
    """近 days 日各持仓对组合收益的贡献(weight×return),按贡献降序。

    与 build_portfolio_benchmark 共享 _align_holding_window 兜底逻辑，防止单只新股/坏源拖垮归因窗口。
    contribution_i ≈ 起始权重_i × 区间收益_i;和≈组合收益。用于"谁拖累/贡献"。
    """
    bench_dates, _ = _fetch_benchmark_series(benchmark_code, days)
    if len(bench_dates) < 2:
        return []

    def _default_fetch(symbol: str, market: str) -> list[KlineData]:
        try:
            return KlineCollector(MarketCode(market)).get_klines(symbol, days=days + 10)
        except Exception:
            return []

    fetch = kline_fetch or _default_fetch

    series = _fetch_holdings_klines(holdings, fetch)
    kept, _, dates = _align_holding_window(series, bench_dates)
    if not kept or len(dates) < 2:
        return []

    tmp = []
    nav_start = 0.0
    for h, bars, _ in kept:
        closes = _ffill_closes(bars, dates)
        qfx = float(h.get("quantity", 0)) * float(h.get("fx", 1.0))
        v_start = closes[0] * qfx
        nav_start += v_start
        r = (closes[-1] / closes[0] - 1) if closes[0] > 0 else 0.0
        tmp.append((h, v_start, r))
    if nav_start <= 0:
        return []

    rows = []
    for h, v_start, r in tmp:
        w = v_start / nav_start
        rows.append(
            {
                "symbol": h["symbol"],
                "name": h.get("name") or h["symbol"],
                "market": h["market"],
                "return_pct": round(r * 100, 2),
                "weight_pct": round(w * 100, 2),
                "contribution_pct": round(w * r * 100, 2),
            }
        )
    rows.sort(key=lambda x: x["contribution_pct"], reverse=True)
    return rows
