"""K 线 vendors:腾讯(全市场)/ Stooq(US)/ 东财(CN/HK)/ 同花顺(CN)/ Yahoo(US/HK)。

移植自 PanWatch kline_collector 抓取核;同花顺为 A 股第三源。
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from datetime import datetime, timezone

from marketdata.http import market_get
from marketdata.symbol import Market, Symbol
from marketdata.types import Bar
from marketdata.vendors.base import KlineVendor

logger = logging.getLogger(__name__)

_TENCENT_PROXY_URL = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
_TENCENT_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
_TENCENT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    ),
    "Referer": "https://gu.qq.com/",
}
_EASTMONEY_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
_STOOQ_URL = "https://stooq.com/q/d/l/"
_YAHOO_CHART_URL = "https://query2.finance.yahoo.com/v8/finance/chart/{sym}"
_THS_LINE_URL = "https://d.10jqka.com.cn/v6/line/hs_{code}/01/{slice}.js"
_THS_HOST = "d.10jqka.com.cn"
_THS_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    ),
    "Referer": "https://q.10jqka.com.cn/",
    "Accept": "*/*",
}
_THS_JSONP_RE = re.compile(r"\((\{.*\})\)\s*$", re.S)
_SINA_KLINE_URL = (
    "https://quotes.sina.cn/cn/api/jsonp_v2.php/"
    "var%20_kline=/CN_MarketDataService.getKLineData"
)
_SINA_KLINE_HOST = "quotes.sina.cn"
_SINA_KLINE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn/",
}
_SINA_KLINE_RE = re.compile(r"\((\[.*\])\)\s*;?\s*$", re.S)


def fetch_sina_kline_raw(sina_sym: str, days: int) -> list[Bar]:
    """新浪日K（支持 sh000001/sz399001/sz399006 等指数与个股符号），免 key。"""
    want = max(1, min(int(days or 60), 1023))
    text = market_get(
        _SINA_KLINE_URL,
        host_key=_SINA_KLINE_HOST,
        min_interval_s=0.15,
        params={"symbol": sina_sym, "scale": "240", "ma": "no", "datalen": str(want)},
        headers=_SINA_KLINE_HEADERS,
        timeout=10,
        retries=1,
        parse="text",
        log_label="新浪K线",
        symbol=sina_sym,
    )
    if not text:
        return []
    match = _SINA_KLINE_RE.search(text if isinstance(text, str) else str(text))
    if not match:
        return []
    try:
        rows = json.loads(match.group(1))
    except Exception:
        return []
    if not isinstance(rows, list):
        return []
    out: list[Bar] = []
    for it in rows:
        if not isinstance(it, dict):
            continue
        day = str(it.get("day") or "").strip()[:10]
        if not day:
            continue
        try:
            out.append(
                Bar(
                    date=day,
                    open=float(it["open"]),
                    high=float(it["high"]),
                    low=float(it["low"]),
                    close=float(it["close"]),
                    volume=float(it.get("volume") or 0.0),
                )
            )
        except Exception:
            continue
    out.sort(key=lambda b: b.date)
    return out[-want:] if len(out) > want else out


def _days(config: dict, default: int = 60) -> int:
    try:
        return int(config.get("days") or default)
    except Exception:
        return default


# 腾讯 fqkline 对 count 有上限:实测 ≤800 正常返(800→801根),1000-2000 退化到 ~641,
# ≥3000 直接返空(0根)。上层 want 常放大到 3000(为长历史/回测),若原样透传腾讯会返 0
# → 每个标的都白白落到东财补全 → 东财一挂就没数据。故把请求 count 截到 800(取回最多)。
_TENCENT_MAX_COUNT = 800


def _parse_tencent_kline_payload(text: str, tsym: str) -> list[Bar]:
    """解析腾讯日K响应（兼容 proxy.finance.qq.com 纯 JSON 与 web.ifzq.gtimg.cn JSONP）。"""
    if not text:
        return []
    raw_text = text.strip()
    if not raw_text.startswith("{"):
        if "=" not in raw_text:
            return []
        raw_text = raw_text.split("=", 1)[1].strip().rstrip(";")
    try:
        data = json.loads(raw_text)
    except Exception:
        return []
    raw = data.get("data", {}) if isinstance(data, dict) else {}
    day = []
    if isinstance(raw, dict):
        sd = raw.get(tsym, {})
        if isinstance(sd, dict):
            day = sd.get("qfqday") or sd.get("day") or []
    elif isinstance(raw, list):
        day = raw
    out: list[Bar] = []
    for it in day or []:
        if len(it) >= 5:
            try:
                out.append(Bar(date=it[0], open=float(it[1]), close=float(it[2]),
                               high=float(it[3]), low=float(it[4]),
                               volume=float(it[5]) if len(it) > 5 else 0.0))
            except Exception:
                continue
    return out


def fetch_tencent_kline_raw(tsym: str, days: int) -> list[Bar]:
    """按**原始腾讯符号**取日K(不经 Symbol 转换)。

    主用新网关 ``proxy.finance.qq.com/.../newfqkline/get``（绕开老域名
    ``web.ifzq.gtimg.cn`` 频繁触发腾讯云 WAF 501 限流）；失败时再回退老域名。
    供指数等显式符号场景复用(sh000001/hkHSI/usDJI…;指数与个股的符号规则不同,
    必须显式传入)。个股路径请走 TencentKlineVendor。
    """
    days = min(max(int(days or 1), 1), _TENCENT_MAX_COUNT)
    text = market_get(
        _TENCENT_PROXY_URL,
        host_key="proxy.finance.qq.com",
        min_interval_s=0.12,
        headers=_TENCENT_HEADERS,
        params={"param": f"{tsym},day,,,{days},qfq"},
        timeout=10,
        retries=1,
        parse="text",
        log_label="腾讯K线",
        symbol=tsym,
    )
    bars = _parse_tencent_kline_payload(text or "", tsym)
    if bars:
        return bars
    fallback_text = market_get(
        _TENCENT_URL,
        host_key="web.ifzq.gtimg.cn",
        min_interval_s=0.15,
        headers=_TENCENT_HEADERS,
        params={"param": f"{tsym},day,,,{days},qfq", "_var": "kline_dayqfq"},
        timeout=10,
        retries=1,
        parse="text",
        log_label="腾讯K线(备用)",
        symbol=tsym,
    )
    return _parse_tencent_kline_payload(fallback_text or "", tsym)


# 腾讯美股日K必须带交易所后缀(usTSLA.OQ=纳斯达克 / usBABA.N=纽交所);裸 us{CODE}
# 只回"首日+最新"两根退化数据,错后缀只回 1 根。后缀无法从代码推断 → 依次试
# .OQ/.N/.AM/裸,根数达标即命中并进程内记忆(下次直达,不再多请求)。
_US_SUFFIX_CACHE: dict[str, str] = {}


def _fetch_tencent_us_kline(code: str, days: int) -> list[Bar]:
    want = min(max(int(days or 1), 1), _TENCENT_MAX_COUNT)
    ok_threshold = min(want, 5)  # 正常历史远多于 5 根;退化响应只有 1-2 根
    cached = _US_SUFFIX_CACHE.get(code)
    suffixes = ([cached] if cached is not None else []) + [
        s for s in (".OQ", ".N", ".AM", "") if s != cached
    ]
    best: list[Bar] = []
    for suf in suffixes:
        bars = fetch_tencent_kline_raw(f"us{code}{suf}", want)
        if len(bars) >= ok_threshold:
            _US_SUFFIX_CACHE[code] = suf
            return bars
        if len(bars) > len(best):
            best = bars
    return best


class TencentKlineVendor(KlineVendor):
    name = "tencent"
    supports_markets = {"CN", "HK", "US"}

    _MAX_COUNT = _TENCENT_MAX_COUNT  # 兼容旧引用(测试/外部按类属性取)

    def fetch(self, symbols: list[Symbol], config: dict) -> list[Bar]:
        if not symbols:
            return []
        sym = symbols[0]
        if sym.market == Market.US:
            return _fetch_tencent_us_kline(sym.code, _days(config))
        return fetch_tencent_kline_raw(sym.to_tencent(), _days(config))


class StooqKlineVendor(KlineVendor):
    name = "stooq"
    supports_markets = {"US"}

    def fetch(self, symbols: list[Symbol], config: dict) -> list[Bar]:
        if not symbols:
            return []
        sym = symbols[0].code.strip().lower()
        if not sym:
            return []
        text = market_get(
            _STOOQ_URL, host_key="stooq.com", params={"s": f"{sym}.us", "i": "d"},
            headers={"User-Agent": "PanWatch/1.0 (+https://github.com/)"},
            timeout=12, retries=2, parse="text", log_label="Stooq K线", symbol=sym,
        )
        if not text:
            return []
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        if len(lines) <= 1:
            return []
        out: list[Bar] = []
        for ln in lines[1:]:
            p = ln.split(",")
            if len(p) < 6 or not p[0] or p[0] == "Date":
                continue
            try:
                out.append(Bar(date=p[0], open=float(p[1]), close=float(p[4]),
                               high=float(p[2]), low=float(p[3]),
                               volume=float(p[5]) if p[5] else 0.0))
            except Exception:
                continue
        return out


def _em_secid(sym: Symbol) -> str:
    if sym.market == Market.HK:
        return f"116.{sym.code}"
    if sym.market == Market.US:
        return f"105.{sym.code}"
    from marketdata.symbol import _cn_exchange
    return f"{'1' if _cn_exchange(sym.code) == 'sh' else '0'}.{sym.code}"


def fetch_eastmoney_kline(secid: str, days: int) -> list[Bar]:
    """按显式 secid 取东财日K,不经个股 secid 推导规则(_em_secid)。

    供指数等显式符号场景复用(指数与个股 secid 前缀规则不同,必须显式映射)。
    """
    payload = market_get(
        _EASTMONEY_URL, host_key="push2his.eastmoney.com", min_interval_s=0.2,
        params={"secid": secid, "klt": "101", "fqt": "1",
                "lmt": str(min(max(int(days or 1), 1200), 20000)), "end": "20500101",
                "fields1": "f1,f2,f3,f4,f5,f6", "fields2": "f51,f52,f53,f54,f55,f56",
                "ut": "fa5fd1943c7b386f172d6893dbfba10b"},
        headers={"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"},
        timeout=12, retries=1, parse="json", log_label="东财K线", symbol=secid,
    )
    raw = (payload or {}).get("data", {}).get("klines", []) if isinstance(payload, dict) else []
    out: list[Bar] = []
    for row in raw or []:
        p = str(row).split(",")
        if len(p) < 6:
            continue
        try:
            out.append(Bar(date=p[0], open=float(p[1]), close=float(p[2]),
                           high=float(p[3]), low=float(p[4]), volume=float(p[5])))
        except Exception:
            continue
    return out


class EastmoneyKlineVendor(KlineVendor):
    name = "eastmoney"
    supports_markets = {"CN", "HK"}

    def fetch(self, symbols: list[Symbol], config: dict) -> list[Bar]:
        if not symbols:
            return []
        sym = symbols[0]
        if sym.market not in (Market.CN, Market.HK):
            return []
        days = _days(config)
        return fetch_eastmoney_kline(_em_secid(sym), days)


def _ths_parse_jsonp(text: str) -> dict | None:
    stripped = (text or "").strip()
    match = _THS_JSONP_RE.search(stripped)
    if not match:
        return None
    try:
        data = json.loads(match.group(1))
    except (ValueError, TypeError):
        return None
    return data if isinstance(data, dict) else None


def _ths_norm_date(raw: str) -> str:
    text = (raw or "").strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    return text


def _ths_parse_data_rows(data_blob: object) -> list[Bar]:
    """同花顺日K行:`日期,开,高,低,收,量(股),额,...`(与腾讯/东财的 开收高低 顺序不同)。

    成交量原始单位为「股」，除以 100 统一换算为「手」以与腾讯/东财 K 线口径对齐。
    """
    if not isinstance(data_blob, str) or not data_blob.strip():
        return []
    out: list[Bar] = []
    for row in data_blob.split(";"):
        parts = [p.strip() for p in row.split(",")]
        if len(parts) < 6 or not parts[0]:
            continue
        try:
            out.append(
                Bar(
                    date=_ths_norm_date(parts[0]),
                    open=float(parts[1]),
                    high=float(parts[2]),
                    low=float(parts[3]),
                    close=float(parts[4]),
                    volume=round(float(parts[5]) / 100.0, 2) if parts[5] else 0.0,
                )
            )
        except (TypeError, ValueError):
            continue
    return out


_THS_MAX_YEAR_SLICES = 3
# 同花顺历史年片（{year}.js）常阶段性全线 502（但 last.js 正常）；连续失败后短熔断，避免逐股白撞 502。
_THS_YEAR_LOCK = threading.Lock()
_THS_YEAR_FAIL_COUNT = 0
_THS_YEAR_OPEN_UNTIL = 0.0
_THS_YEAR_FAIL_THRESHOLD = 3
_THS_YEAR_COOLDOWN_SEC = 600.0
# 往年历史年片（year < 当年）已定稿永不变，进程内缓存避免回测/长周期重复请求同花顺年片
_THS_YEAR_SLICE_CACHE: dict[tuple[str, int], list[Bar]] = {}
_THS_YEAR_SLICE_CACHE_MAX = 2048


def _ths_year_circuit_open() -> bool:
    with _THS_YEAR_LOCK:
        return _THS_YEAR_OPEN_UNTIL > time.monotonic()


def _ths_year_mark_success() -> None:
    global _THS_YEAR_FAIL_COUNT, _THS_YEAR_OPEN_UNTIL
    with _THS_YEAR_LOCK:
        _THS_YEAR_FAIL_COUNT = 0
        _THS_YEAR_OPEN_UNTIL = 0.0


def _ths_year_mark_failure() -> None:
    global _THS_YEAR_FAIL_COUNT, _THS_YEAR_OPEN_UNTIL
    now = time.monotonic()
    with _THS_YEAR_LOCK:
        _THS_YEAR_FAIL_COUNT += 1
        if _THS_YEAR_FAIL_COUNT >= _THS_YEAR_FAIL_THRESHOLD:
            _THS_YEAR_OPEN_UNTIL = now + _THS_YEAR_COOLDOWN_SEC
            _THS_YEAR_FAIL_COUNT = 0
            logger.warning("同花顺历史年片连续失败 %d 次，跳过历史年片拉取 %.0fs（仅用 last.js）", _THS_YEAR_FAIL_THRESHOLD, _THS_YEAR_COOLDOWN_SEC)


def _ths_get_slice(code: str, slice_name: str, *, retries: int = 2) -> dict | None:
    text = market_get(
        _THS_LINE_URL.format(code=code, slice=slice_name),
        host_key=_THS_HOST,
        min_interval_s=0.12,
        headers=_THS_HEADERS,
        timeout=12,
        retries=retries,
        parse="text",
        log_label="同花顺K线",
        symbol=code,
    )
    if not text:
        return None
    return _ths_parse_jsonp(text if isinstance(text, str) else str(text))


def fetch_ths_kline(code: str, days: int) -> list[Bar]:
    """同花顺 A 股日K:`last.js` 取近约 140 根;不足再按 year 字典补近几年年片。

    约束：
    - 跳过已被 `last.js` 完整覆盖的年份，避免重复拉取；
    - 最多额外拉取 `_THS_MAX_YEAR_SLICES` 个历史年片（约覆盖近 3 年 750+ 交易日），
      防止批量机会扫描对每只票狂翻 2018/2019 年片触发同花顺 502；
    - 任一年片失败即早停返回已获取数据，不再继续轰炸远古年份。
    """
    want = max(1, int(days or 60))
    last_payload = _ths_get_slice(code, "last")
    if not last_payload:
        return []
    by_date: dict[str, Bar] = {}
    for bar in _ths_parse_data_rows(last_payload.get("data")):
        by_date[bar.date] = bar

    year_map = last_payload.get("year") if isinstance(last_payload.get("year"), dict) else {}
    if len(by_date) < want and year_map and not _ths_year_circuit_open():
        year_counts: dict[int, int] = {}
        earliest_year = None
        for d in by_date:
            try:
                yr = int(d[:4])
            except (TypeError, ValueError):
                continue
            year_counts[yr] = year_counts.get(yr, 0) + 1
            if earliest_year is None or yr < earliest_year:
                earliest_year = yr
        years = sorted((int(y) for y in year_map.keys() if str(y).isdigit()), reverse=True)
        fetched_slices = 0
        for year in years:
            if len(by_date) >= want or fetched_slices >= _THS_MAX_YEAR_SLICES or _ths_year_circuit_open():
                break
            if earliest_year is not None and year > earliest_year:
                continue
            expected_cnt = year_map.get(str(year))
            try:
                expected_int = int(expected_cnt) if expected_cnt is not None else 0
            except (TypeError, ValueError):
                expected_int = 0
            # 该年若已被 last.js 完整覆盖则直接跳过，减少无效年片请求
            if expected_int > 0 and year_counts.get(year, 0) >= expected_int:
                continue
            current_year = int(max(by_date)[:4]) if by_date else 0
            cache_key = (code, year)
            cached_bars = None
            if current_year and year < current_year:
                with _THS_YEAR_LOCK:
                    cached_bars = _THS_YEAR_SLICE_CACHE.get(cache_key)
            if cached_bars is not None:
                for bar in cached_bars:
                    by_date[bar.date] = bar
                continue
            fetched_slices += 1
            # 历史年片不重试（次新股或早期年份 502 时立刻早停，已有 last.js 数据兜底）
            year_payload = _ths_get_slice(code, str(year), retries=0)
            if not year_payload:
                _ths_year_mark_failure()
                break
            _ths_year_mark_success()
            parsed_bars = _ths_parse_data_rows(year_payload.get("data"))
            if current_year and year < current_year and parsed_bars:
                with _THS_YEAR_LOCK:
                    if len(_THS_YEAR_SLICE_CACHE) >= _THS_YEAR_SLICE_CACHE_MAX:
                        for k in list(_THS_YEAR_SLICE_CACHE.keys())[: _THS_YEAR_SLICE_CACHE_MAX // 2]:
                            _THS_YEAR_SLICE_CACHE.pop(k, None)
                    _THS_YEAR_SLICE_CACHE[cache_key] = parsed_bars
            for bar in parsed_bars:
                by_date[bar.date] = bar

    out = sorted(by_date.values(), key=lambda b: b.date)
    if want > 0 and len(out) > want:
        out = out[-want:]
    return out


class ThsKlineVendor(KlineVendor):
    """同花顺日K,A 股主力源（沪深股票/ETF）。"""

    name = "ths"
    supports_markets = {"CN"}

    def fetch(self, symbols: list[Symbol], config: dict) -> list[Bar]:
        if not symbols:
            return []
        sym = symbols[0]
        if sym.market != Market.CN:
            return []
        # 同花顺 hs_{code} 路径不支持北交所（920/83/87/43 开头），快速跳过交由下一源，避免无效重试
        if sym.code.startswith(("920", "83", "87", "43")):
            return []
        return fetch_ths_kline(sym.code, _days(config))


def _yahoo_range(days: int) -> str:
    """days → Yahoo chart v8 的 range 枚举(不用 period1/period2,避免依赖当前时间)。"""
    if days <= 5:
        return "5d"
    if days <= 22:
        return "1mo"
    if days <= 66:
        return "3mo"
    if days <= 130:
        return "6mo"
    if days <= 260:
        return "1y"
    if days <= 520:
        return "2y"
    if days <= 1300:
        return "5y"
    return "max"


class YahooKlineVendor(KlineVendor):
    """Yahoo chart v8 日K,零 crumb / 零 cookie(crumb 只有 quoteSummary 基本面才需要)。"""

    name = "yahoo"
    supports_markets = {"US", "HK"}

    def fetch(self, symbols: list[Symbol], config: dict) -> list[Bar]:
        if not symbols:
            return []
        sym = symbols[0]
        if sym.market not in (Market.US, Market.HK):
            return []
        days = _days(config)
        ysym = sym.to_yfinance()
        proxy = config.get("proxy")
        payload = market_get(
            _YAHOO_CHART_URL.format(sym=ysym), host_key="query2.finance.yahoo.com",
            params={"interval": "1d", "range": _yahoo_range(days)},
            headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"},
            timeout=10, retries=2, parse="json", proxy=proxy,
            log_label="Yahoo K线", symbol=ysym,
        )
        if not isinstance(payload, dict):
            return []
        try:
            result = ((payload.get("chart") or {}).get("result")) or []
            if not result:
                return []
            r0 = result[0] or {}
            timestamps = r0.get("timestamp") or []
            indicators = r0.get("indicators") or {}
            quote = (indicators.get("quote") or [{}])[0] or {}
            adjcloses = (indicators.get("adjclose") or [{}])[0].get("adjclose") if indicators.get("adjclose") else None
        except Exception:
            return []
        opens = quote.get("open") or []
        highs = quote.get("high") or []
        lows = quote.get("low") or []
        closes = quote.get("close") or []
        volumes = quote.get("volume") or []
        out: list[Bar] = []
        for i, ts in enumerate(timestamps or []):
            try:
                o = opens[i] if i < len(opens) else None
                h = highs[i] if i < len(highs) else None
                low = lows[i] if i < len(lows) else None
                c = closes[i] if i < len(closes) else None
                if o is None or h is None or low is None or c is None:
                    continue
                if adjcloses is not None and i < len(adjcloses) and adjcloses[i] is not None:
                    c = adjcloses[i]
                v = volumes[i] if i < len(volumes) and volumes[i] is not None else 0
                date = datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d")
                out.append(Bar(date=date, open=float(o), close=float(c),
                               high=float(h), low=float(low), volume=float(v)))
            except Exception:
                continue
        if days > 0 and len(out) > days:
            out = out[-days:]
        return out
