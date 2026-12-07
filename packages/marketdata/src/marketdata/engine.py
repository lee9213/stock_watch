"""数据源主备调度器:按 ConfigProvider 的优先级链取数,首个非空即返回。

- 缓存(唯一一层,vendor 内不再各自缓存)。
- 每次取数经 MetricsSink 记录 (vendor, ok, latency, error)。
- 通过 ConfigProvider 拿源、通过注入 vendors 取实例:不依赖 web/DB。
"""

from __future__ import annotations

import logging
import os
import threading
import time

from marketdata.cache import TTLCache
from marketdata.http import capture_errors, record_error
from marketdata.ports import ConfigProvider, MetricsSink
from marketdata.symbol import Market, Symbol
from marketdata.types import Request, Response
from marketdata.vendors.base import Vendor

logger = logging.getLogger(__name__)

# 数据源级短熔断：仅在存在多个可用源时跳过连续故障的 vendor，避免 100 只标的逐一撞墙
# （例如本机访问腾讯 K 线被 WAF 100% 返回 501 时，跳过它直接落到下一优先级可用源）。
_BREAKER_THRESHOLD = max(2, int(os.environ.get("MARKETDATA_VENDOR_BREAKER_THRESHOLD", "5") or 5))
_BREAKER_HARD_REJECT_THRESHOLD = 2
_BREAKER_COOLDOWN_S = max(30.0, float(os.environ.get("MARKETDATA_VENDOR_BREAKER_COOLDOWN_SEC", "300") or 300))
_BREAKER_HARD_REJECT_COOLDOWN_S = max(_BREAKER_COOLDOWN_S, 600.0)
_HARD_REJECT_MARKERS = (
    "501",
    "not implemented",
    "403",
    "forbidden",
    "401",
    "unauthorized",
    "server disconnected",
    "remoteprotocolerror",
    "connection reset",
)


def _is_hard_reject_error(err: str) -> bool:
    low = (err or "").lower()
    return any(m in low for m in _HARD_REJECT_MARKERS)


class Engine:
    def __init__(self, *, datatype: str, vendors: dict[str, Vendor],
                 config: ConfigProvider, metrics: MetricsSink,
                 cache: TTLCache, default_ttl: float):
        self.datatype = datatype
        self.vendors = vendors
        self.config = config
        self.metrics = metrics
        self.cache = cache
        self.default_ttl = default_ttl
        self._breaker_lock = threading.Lock()
        self._fail_streaks: dict[str, int] = {}
        self._breaker_until: dict[str, float] = {}

    def _vendor_breaker_remaining(self, vendor_name: str) -> float:
        with self._breaker_lock:
            until = self._breaker_until.get(vendor_name, 0.0)
            rem = until - time.monotonic()
            if rem <= 0:
                self._breaker_until.pop(vendor_name, None)
                return 0.0
            return rem

    def breaker_snapshot(self) -> dict[str, float]:
        """返回当前处于熔断期的 {vendor: 剩余秒数} 快照。"""
        now = time.monotonic()
        with self._breaker_lock:
            out: dict[str, float] = {}
            expired = []
            for name, until in self._breaker_until.items():
                rem = until - now
                if rem > 0:
                    out[name] = round(rem, 1)
                else:
                    expired.append(name)
            for name in expired:
                self._breaker_until.pop(name, None)
            return out

    def _record_vendor_success(self, vendor_name: str) -> None:
        with self._breaker_lock:
            self._fail_streaks.pop(vendor_name, None)
            self._breaker_until.pop(vendor_name, None)

    def _record_vendor_failure(self, vendor_name: str, error: str, *, hard_error: bool) -> None:
        with self._breaker_lock:
            streak = self._fail_streaks.get(vendor_name, 0) + 1
            self._fail_streaks[vendor_name] = streak
            is_hard_reject = hard_error and _is_hard_reject_error(error)
            threshold = _BREAKER_HARD_REJECT_THRESHOLD if is_hard_reject else _BREAKER_THRESHOLD
            if streak >= threshold:
                cooldown = _BREAKER_HARD_REJECT_COOLDOWN_S if is_hard_reject else _BREAKER_COOLDOWN_S
                now = time.monotonic()
                prev_until = self._breaker_until.get(vendor_name, 0.0)
                if prev_until <= now:
                    logger.warning(
                        "[marketdata/%s] vendor=%s 连续失败 %s 次(%s)，熔断跳过 %.0fs",
                        self.datatype,
                        vendor_name,
                        streak,
                        (error or "empty")[:120],
                        cooldown,
                    )
                self._breaker_until[vendor_name] = now + cooldown

    def fetch(self, req: Request, *, cache_ttl_sec: float | None = None, min_count: int = 1) -> Response:
        key = req.cache_key(self.datatype)
        cached = self.cache.get(key)
        if cached is not None:
            return cached

        market = req.market
        syms = [Symbol(Market(market), c) for c in req.symbols]
        sources = sorted(self.config.sources_for(self.datatype, market), key=lambda s: s.priority)

        eligible = []
        for src in sources:
            if not src.enabled:
                continue
            vendor = self.vendors.get(src.vendor)
            if vendor is None:
                continue
            if vendor.supports_markets and market not in vendor.supports_markets:
                continue
            eligible.append((src, vendor))

        # 多源时跳过处于熔断期内的故障源；若所有候选源均熔断则 fail-open 照原顺序尝试
        if len(eligible) > 1:
            healthy = [(s, v) for s, v in eligible if self._vendor_breaker_remaining(s.vendor) <= 0]
            if healthy:
                eligible = healthy

        last_err = ""
        best: Response | None = None
        short_consensus_count: int | None = None
        for idx, (src, vendor) in enumerate(eligible):
            # 并发防雪崩：若其他并发线程刚把当前源打进熔断，且后续仍有其他候选源，立刻跳过不再继续撞击。
            if idx < len(eligible) - 1 and self._vendor_breaker_remaining(src.vendor) > 0:
                continue
            t0 = time.monotonic()
            try:
                call_config = {**(src.config or {}), "days": req.limit, **dict(req.extra)}
                with capture_errors() as vendor_errs:
                    data = vendor.fetch(syms, call_config)
            except Exception as e:
                latency = int((time.monotonic() - t0) * 1000)
                self.metrics.record(vendor=src.vendor, datatype=self.datatype, market=market,
                                    ok=False, count=0, latency_ms=latency, error=str(e))
                self._record_vendor_failure(src.vendor, str(e), hard_error=True)
                last_err = str(e)
                logger.warning(f"[marketdata/{self.datatype}] vendor={src.vendor} raised: {e}")
                record_error(f"{src.vendor}: {type(e).__name__}: {e}")
                continue

            latency = int((time.monotonic() - t0) * 1000)
            if data:
                self.metrics.record(vendor=src.vendor, datatype=self.datatype, market=market,
                                    ok=True, count=len(data), latency_ms=latency)
                self._record_vendor_success(src.vendor)
                resp = Response(ok=True, data=data, vendor=src.vendor, latency_ms=latency)
                if len(data) >= min_count:
                    ttl = cache_ttl_sec if cache_ttl_sec is not None else self.default_ttl
                    self.cache.set(key, resp, ttl_sec=ttl)
                    return resp
                # 非空但不足:记为候选,继续试更优
                if best is None or len(data) > len(best.data):
                    best = resp
                # K线次新股早停：连续 2 个健康源均返回不足 min_count 且条数几乎一致（差值 <= 1，
                # 兼容盘中部分源含当日 bar / 部分源不含当日 bar），说明该标的真实上市历史就是这么短，
                # 立即早停不再继续穿透打爆后排兜底源（如 eastmoney）。
                if self.datatype == "kline" and min_count > 1:
                    if short_consensus_count is not None and abs(len(data) - short_consensus_count) <= 1:
                        break
                    short_consensus_count = len(data)
            else:
                err_detail = vendor_errs[-1][:240] if vendor_errs else "empty"
                self.metrics.record(vendor=src.vendor, datatype=self.datatype, market=market,
                                    ok=False, count=0, latency_ms=latency, error=err_detail)
                self._record_vendor_failure(src.vendor, err_detail, hard_error=bool(vendor_errs))
                last_err = err_detail

        if best is not None:
            ttl = cache_ttl_sec if cache_ttl_sec is not None else self.default_ttl
            self.cache.set(key, best, ttl_sec=ttl)
            return best
        return Response(ok=False, data=None, error=last_err or "no enabled provider")
