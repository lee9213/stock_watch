"""发现(热门榜)vendor:市场级、非 symbol 模型。

东财 clist 仍是主源,但 push2 / push2delay 会偶发断连。本 vendor 在包内做
多源故障转移:东财多主机 → 新浪行情中心 → 同花顺热榜 → 东财人气榜。
不进 Engine(非 symbol 请求模型),vendor 内不做缓存。
"""
from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any, Callable

import httpx

from marketdata.http import _ORIG_HTTPX_CLIENT, _get_pooled_client, market_get, record_error
from marketdata.types import HotBoard, HotStock

logger = logging.getLogger(__name__)

# 同一 clist 契约的东财主机。push2delay 在部分代理环境更稳,push2 / 82.push2 作备源。
_EASTMONEY_CLIST_ENDPOINTS: tuple[tuple[str, str, str], ...] = (
    ("eastmoney:push2delay", "https://push2delay.eastmoney.com/api/qt/clist/get", "push2delay.eastmoney.com"),
    ("eastmoney:push2", "https://push2.eastmoney.com/api/qt/clist/get", "push2.eastmoney.com"),
    ("eastmoney:82.push2", "https://82.push2.eastmoney.com/api/qt/clist/get", "82.push2.eastmoney.com"),
)

_SINA_RANK_URL = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeData"
)
_SINA_HY_URL = "https://vip.stock.finance.sina.com.cn/q/view/newSinaHy.php"
_SINA_HOST = "vip.stock.finance.sina.com.cn"
_SINA_NODES = {
    "CN": "hs_a",
    "HK": "hk_main",
    "US": "us",
}

_THS_HOT_URL = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/stock"
_THS_HOST = "dq.10jqka.com.cn"

_RANK_URL = "https://emappdata.eastmoney.com/stockrank/getAllCurrentList"
_RANK_HOST = "emappdata.eastmoney.com"

_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    )
}
_SINA_HEADERS = {
    **_HEADERS,
    "Referer": "https://finance.sina.com.cn/",
}
_THS_HEADERS = {
    **_HEADERS,
    "Referer": "https://eq.10jqka.com.cn/",
}
_RANK_HEADERS = {
    **_HEADERS,
    "Referer": "https://guba.eastmoney.com/",
    "Content-Type": "application/json",
}

# 换源优先于同机重试:单源失败尽快切下一源。
_SOURCE_TIMEOUT = 6.0
_SOURCE_RETRIES = 0


def _to_float(value: Any) -> float | None:
    if value is None or value == "" or value == "-":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _normalize_diff(data: dict | None) -> list[dict]:
    """东财 clist 的 diff 字段可能是 list,也可能是 dict(按 index 为 key)。统一成 list。"""
    diff = ((data or {}).get("data") or {}).get("diff") or []
    if isinstance(diff, dict):
        return list(diff.values())
    return diff


# 节点级短熔断与最近健康源记忆：失败按 600s -> 1800s -> 3600s 指数退避，成功即重置，
# 避免东财失效节点每 5 分钟齐刷刷硬撞刷屏。
_DISCOVERY_STATE_LOCK = threading.Lock()
_DISCOVERY_FAIL_COUNT: dict[str, int] = {}
_DISCOVERY_BACKOFF_STEPS: dict[str, int] = {}
_DISCOVERY_OPEN_UNTIL: dict[str, float] = {}
_DISCOVERY_LAST_FAIL_AT: dict[str, float] = {}
_DISCOVERY_LAST_GOOD: dict[str, float] = {}
_DISCOVERY_FAIL_THRESHOLD = 1
_DISCOVERY_COOLDOWN_SEC = 600.0
_DISCOVERY_COOLDOWN_SCHEDULE = (600.0, 1800.0, 3600.0)


def _order_sources_by_health(
    sources: list[tuple[str, Callable[[], list]]]
) -> tuple[list[tuple[str, Callable[[], list]]], list[str]]:
    """按健康度排序：冷却中的节点跳过，最近成功的节点置顶；若全部冷却则 fail-open 全量重试。"""
    now = time.monotonic()
    active: list[tuple[int, float, tuple[str, Callable[[], list]]]] = []
    skipped: list[str] = []
    with _DISCOVERY_STATE_LOCK:
        for idx, pair in enumerate(sources):
            name = pair[0]
            if _DISCOVERY_OPEN_UNTIL.get(name, 0.0) > now:
                skipped.append(name)
                continue
            active.append((idx, _DISCOVERY_LAST_GOOD.get(name, 0.0), pair))
    if not active:
        return sources, []
    # 最近成功过的节点排在前面（按最近成功时间降序），未记录过成功则保持原声明顺序
    active.sort(key=lambda item: (0 if item[1] > 0 else 1, -item[1], item[0]))
    return [item[2] for item in active], skipped


def _mark_source_success(name: str, started_at: float | None = None) -> None:
    now = time.monotonic()
    with _DISCOVERY_STATE_LOCK:
        # 并发防竞态：若本请求在节点最近一次失败之前就已发出（在途旧请求），
        # 且节点当前仍处于冷却期，不清除刚触发的冷却也不写回最近健康源。
        if (
            started_at is not None
            and _DISCOVERY_OPEN_UNTIL.get(name, 0.0) > now
            and started_at < _DISCOVERY_LAST_FAIL_AT.get(name, 0.0)
        ):
            return
        _DISCOVERY_FAIL_COUNT.pop(name, None)
        _DISCOVERY_BACKOFF_STEPS.pop(name, None)
        _DISCOVERY_OPEN_UNTIL.pop(name, None)
        _DISCOVERY_LAST_FAIL_AT.pop(name, None)
        _DISCOVERY_LAST_GOOD[name] = now


def _mark_source_failure(name: str) -> float:
    """累加失败次数；若本次刚进入冷却期返回实际冷却秒数，否则返回 0。

    并发防竞态：若节点已处于冷却期（典型如成交榜/涨幅榜同毫秒双败），直接幂等返回 0，
    不重复累加退避步长也不二次升级冷却。
    """
    now = time.monotonic()
    with _DISCOVERY_STATE_LOCK:
        _DISCOVERY_LAST_GOOD.pop(name, None)
        _DISCOVERY_LAST_FAIL_AT[name] = now
        if _DISCOVERY_OPEN_UNTIL.get(name, 0.0) > now:
            return 0.0
        cnt = _DISCOVERY_FAIL_COUNT.get(name, 0) + 1
        _DISCOVERY_FAIL_COUNT[name] = cnt
        if cnt >= _DISCOVERY_FAIL_THRESHOLD:
            step = _DISCOVERY_BACKOFF_STEPS.get(name, 0)
            cooldown = _DISCOVERY_COOLDOWN_SCHEDULE[
                min(step, len(_DISCOVERY_COOLDOWN_SCHEDULE) - 1)
            ]
            _DISCOVERY_BACKOFF_STEPS[name] = min(step + 1, len(_DISCOVERY_COOLDOWN_SCHEDULE))
            _DISCOVERY_OPEN_UNTIL[name] = now + cooldown
            _DISCOVERY_FAIL_COUNT[name] = 0
            return cooldown
    return 0.0


def _is_source_cooling(name: str) -> bool:
    with _DISCOVERY_STATE_LOCK:
        return _DISCOVERY_OPEN_UNTIL.get(name, 0.0) > time.monotonic()


def _first_nonempty(sources: list[tuple[str, Callable[[], list]]]) -> list:
    """按健康顺序试源;冷却源直接跳过,空结果或异常切下一源,首个非空即返回。"""
    ordered, skipped = _order_sources_by_health(sources)
    last_err = ""
    tried: list[str] = []
    for name, fetch in ordered:
        # 并发防竞态：成交榜/涨幅榜并发拉取时若兄弟协程刚将该节点冷却，立刻跳过不再双撞。
        if _is_source_cooling(name):
            if name not in skipped:
                skipped.append(name)
            continue
        tried.append(name)
        started_at = time.monotonic()
        try:
            items = fetch()
        except Exception as exc:
            last_err = str(exc)
            cooldown = _mark_source_failure(name)
            logger.warning(
                "发现榜单 %s 失败,切换下一源%s: %s",
                name,
                f"（已冷却 {int(cooldown)}s）" if cooldown > 0 else "",
                exc,
            )
            record_error(f"发现榜单 {name}: {type(exc).__name__}: {exc}")
            continue
        if items:
            _mark_source_success(name, started_at)
            logger.info("发现榜单命中源=%s count=%s", name, len(items))
            return items
        last_err = "empty"
        cooldown = _mark_source_failure(name)
        logger.warning(
            "发现榜单 %s 返回空,切换下一源%s",
            name,
            f"（已冷却 {int(cooldown)}s）" if cooldown > 0 else "",
        )
    if skipped:
        skipped_set = set(skipped)
        for name, fetch in sources:
            if name not in skipped_set:
                continue
            tried.append(f"{name}(probe)")
            try:
                items = fetch()
            except Exception as exc:
                last_err = str(exc)
                _mark_source_failure(name)
                continue
            if items:
                _mark_source_success(name)
                logger.info("发现榜单冷却探测恢复命中源=%s count=%s", name, len(items))
                return items
            last_err = "empty"
            _mark_source_failure(name)
    if last_err:
        logger.warning(
            "发现榜单全部源失败: tried=%s skipped=%s last=%s",
            ",".join(tried),
            ",".join(skipped) or "-",
            last_err,
        )
    return []


def _strip_symbol(raw: str, market: str) -> str:
    symbol = (raw or "").strip()
    if not symbol:
        return ""
    lowered = symbol.lower()
    if market == "CN" and lowered[:2] in {"sh", "sz", "bj"} and lowered[2:].isdigit():
        return symbol[2:]
    if market == "HK" and lowered.startswith("hk"):
        return symbol[2:]
    if market == "US" and lowered.startswith("gb_"):
        return symbol[3:].upper()
    if market == "US":
        return symbol.upper()
    return symbol


def _map_eastmoney_stocks(rows: list[dict], market: str) -> list[HotStock]:
    result: list[HotStock] = []
    for it in rows:
        try:
            symbol = str(it.get("f12") or "").strip()
            if not symbol:
                continue
            result.append(
                HotStock(
                    symbol=symbol,
                    market=market,
                    name=str(it.get("f14") or "").strip(),
                    price=_to_float(it.get("f2")),
                    change_pct=_to_float(it.get("f3")),
                    turnover=_to_float(it.get("f6")),
                    volume=_to_float(it.get("f5")),
                )
            )
        except Exception:
            continue
    return result


def _map_eastmoney_boards(rows: list[dict]) -> list[HotBoard]:
    result: list[HotBoard] = []
    for it in rows:
        try:
            code = str(it.get("f12") or "").strip()
            if not code:
                continue
            result.append(
                HotBoard(
                    code=code,
                    name=str(it.get("f14") or "").strip(),
                    change_pct=_to_float(it.get("f3")),
                    change_amount=_to_float(it.get("f4")),
                    turnover=_to_float(it.get("f6")),
                )
            )
        except Exception:
            continue
    return result


def _map_sina_stocks(rows: list, market: str) -> list[HotStock]:
    if not isinstance(rows, list):
        return []
    result: list[HotStock] = []
    for it in rows:
        if not isinstance(it, dict):
            continue
        symbol = _strip_symbol(str(it.get("code") or it.get("symbol") or ""), market)
        if not symbol:
            continue
        result.append(
            HotStock(
                symbol=symbol,
                market=market,
                name=str(it.get("name") or "").strip(),
                price=_to_float(it.get("trade")),
                change_pct=_to_float(it.get("changepercent")),
                turnover=_to_float(it.get("amount")),
                volume=_to_float(it.get("volume")),
            )
        )
    return result


def _map_ths_stocks(payload: dict | None, market: str, limit: int) -> list[HotStock]:
    data = payload or {}
    rows = (
        (data.get("data") or {}).get("stock_list")
        or (data.get("data") or {}).get("list")
        or data.get("stock_list")
        or []
    )
    if not isinstance(rows, list):
        return []
    result: list[HotStock] = []
    for it in rows[: max(1, limit)]:
        if not isinstance(it, dict):
            continue
        symbol = _strip_symbol(str(it.get("code") or it.get("stock_code") or ""), market)
        if not symbol:
            continue
        result.append(
            HotStock(
                symbol=symbol,
                market=market,
                name=str(it.get("name") or it.get("stock_name") or "").strip(),
                price=_to_float(it.get("latest") or it.get("price")),
                change_pct=_to_float(it.get("rate") or it.get("rise_and_fall")),
                turnover=_to_float(it.get("turnover") or it.get("amount")),
                volume=_to_float(it.get("volume")),
            )
        )
    return result


def _map_rank_stocks(items: list, market: str) -> list[HotStock]:
    if not isinstance(items, list):
        return []
    result: list[HotStock] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        sc = str(it.get("sc") or "").strip().upper()
        if len(sc) < 8:
            continue
        symbol = sc[2:]
        if not symbol:
            continue
        result.append(
            HotStock(
                symbol=symbol,
                market=market,
                name="",
                price=None,
                change_pct=None,
                turnover=None,
                volume=None,
            )
        )
    return result


def _post_json(
    url: str,
    *,
    host_key: str,
    payload: dict,
    headers: dict,
    proxy: str | None,
    timeout: float = _SOURCE_TIMEOUT,
) -> dict | None:
    try:
        if httpx.Client is _ORIG_HTTPX_CLIENT:
            client = _get_pooled_client(
                trust_env=True,
                follow_redirects=True,
                verify=False,
                proxy=proxy,
            )
            resp = client.post(url, json=payload, headers=headers, timeout=timeout)
        else:
            with httpx.Client(
                follow_redirects=True,
                timeout=timeout,
                headers=headers,
                trust_env=True,
                verify=False,
                **({"proxy": proxy} if proxy else {}),
            ) as client:
                resp = client.post(url, json=payload)
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        logger.warning("发现榜单 POST %s 失败: %s", host_key, exc)
        record_error(f"发现榜单 {host_key}: {type(exc).__name__}: {exc}")
        return None
    return data if isinstance(data, dict) else None


class DiscoveryVendor:
    """热门榜(股票/板块/板块成分)。多源故障转移,不继承 Vendor(市场级、非 symbol)。"""

    def hot_stocks(
        self,
        *,
        market: str = "CN",
        mode: str = "turnover",
        limit: int = 20,
        proxy: str | None = None,
    ) -> list[HotStock]:
        market = (market or "CN").upper()
        safe_limit = max(1, min(int(limit), 100))
        params = self._eastmoney_stock_params(market, mode, safe_limit)
        if params is None:
            return []

        sources: list[tuple[str, Callable[[], list]]] = [
            (
                name,
                lambda url=url, host=host, name=name: self._hot_stocks_eastmoney(
                    url, host, params, market, proxy, name
                ),
            )
            for name, url, host in _EASTMONEY_CLIST_ENDPOINTS
        ]
        sources.append(
            ("sina:hqnode", lambda: self._hot_stocks_sina(market, mode, safe_limit, proxy))
        )
        if market == "CN":
            sources.append(("ths:hot_list", lambda: self._hot_stocks_ths(safe_limit, proxy)))
            sources.append(("eastmoney:stockrank", lambda: self._hot_stocks_rank(safe_limit, proxy)))
        return _first_nonempty(sources)

    def hot_boards(
        self,
        *,
        market: str = "CN",
        mode: str = "gainers",
        limit: int = 12,
        proxy: str | None = None,
    ) -> list[HotBoard]:
        if (market or "CN").upper() != "CN":
            return []

        safe_limit = max(1, min(int(limit), 100))
        fid = "f3" if mode in ("gainers", "hot") else "f6"
        params = {
            "pn": 1,
            "pz": safe_limit,
            "po": 1,
            "np": 1,
            "fltt": 2,
            "invt": 2,
            "fid": fid,
            "fs": "m:90+t:2",
            "fields": "f12,f14,f2,f3,f4,f6",
        }
        sources: list[tuple[str, Callable[[], list]]] = [
            (
                name,
                lambda url=url, host=host, name=name: self._hot_boards_eastmoney(
                    url, host, params, proxy, name
                ),
            )
            for name, url, host in _EASTMONEY_CLIST_ENDPOINTS
        ]
        sources.append(
            ("sina:hy", lambda: self._hot_boards_sina(mode, safe_limit, proxy))
        )
        return _first_nonempty(sources)

    def board_stocks(
        self,
        *,
        board_code: str,
        mode: str = "gainers",
        limit: int = 20,
        proxy: str | None = None,
    ) -> list[HotStock]:
        code = (board_code or "").strip()
        if not code:
            return []

        safe_limit = max(1, min(int(limit), 100))
        if code.startswith("new_"):
            return self._board_stocks_sina(code, mode, safe_limit, proxy)

        fid = "f3" if mode in ("gainers", "hot") else "f6"
        params = {
            "pn": 1,
            "pz": safe_limit,
            "po": 1,
            "np": 1,
            "fltt": 2,
            "invt": 2,
            "fid": fid,
            "fs": f"b:{code}",
            "fields": "f12,f14,f2,f3,f6,f5",
        }
        sources = [
            (
                name,
                lambda url=url, host=host, name=name: self._hot_stocks_eastmoney(
                    url, host, params, "CN", proxy, name
                ),
            )
            for name, url, host in _EASTMONEY_CLIST_ENDPOINTS
        ]
        return _first_nonempty(sources)

    def _eastmoney_stock_params(self, market: str, mode: str, limit: int) -> dict[str, Any] | None:
        fid = "f6" if mode == "turnover" else "f3"
        if market == "CN":
            fs = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
        elif market == "HK":
            fs = "m:128+t:3,m:128+t:4,m:128+t:1,m:128+t:2"
        elif market == "US":
            fs = "m:105,m:106,m:107"
        else:
            return None
        return {
            "pn": 1,
            "pz": limit,
            "po": 1,
            "np": 1,
            "fltt": 2,
            "invt": 2,
            "fid": fid,
            "fs": fs,
            "fields": "f12,f14,f2,f3,f6,f5",
        }

    def _hot_stocks_eastmoney(
        self,
        url: str,
        host_key: str,
        params: dict,
        market: str,
        proxy: str | None,
        source_name: str,
    ) -> list[HotStock]:
        rows = self._fetch_eastmoney_diff(url, host_key, params, proxy, source_name)
        return _map_eastmoney_stocks(rows, market)

    def _hot_boards_eastmoney(
        self,
        url: str,
        host_key: str,
        params: dict,
        proxy: str | None,
        source_name: str,
    ) -> list[HotBoard]:
        rows = self._fetch_eastmoney_diff(url, host_key, params, proxy, source_name)
        return _map_eastmoney_boards(rows)

    def _fetch_eastmoney_diff(
        self,
        url: str,
        host_key: str,
        params: dict,
        proxy: str | None,
        source_name: str,
    ) -> list[dict]:
        data = self._get_json(url, params=params, proxy=proxy, host_key=host_key, label=source_name)
        if not data:
            return []
        return _normalize_diff(data)

    def _hot_stocks_sina(
        self,
        market: str,
        mode: str,
        limit: int,
        proxy: str | None,
    ) -> list[HotStock]:
        node = _SINA_NODES.get(market)
        if not node:
            return []
        params = {
            "page": 1,
            "num": limit,
            "sort": "amount" if mode == "turnover" else "changepercent",
            "asc": 0,
            "node": node,
            "_s_r_a": "page",
        }
        data = market_get(
            _SINA_RANK_URL,
            host_key=_SINA_HOST,
            params=params,
            headers=_SINA_HEADERS,
            proxy=proxy,
            verify=False,
            parse="json",
            retries=_SOURCE_RETRIES,
            timeout=_SOURCE_TIMEOUT,
            min_interval_s=0.0,
            log_label="发现榜单 sina:hqnode",
        )
        return _map_sina_stocks(data or [], market)

    def _hot_boards_sina(self, mode: str, limit: int, proxy: str | None) -> list[HotBoard]:
        text = market_get(
            _SINA_HY_URL,
            host_key=_SINA_HOST,
            headers=_SINA_HEADERS,
            proxy=proxy,
            verify=False,
            parse="text",
            retries=_SOURCE_RETRIES,
            timeout=_SOURCE_TIMEOUT,
            min_interval_s=0.0,
            log_label="发现榜单 sina:hy",
        )
        if not text or "=" not in str(text):
            return []
        raw_json = str(text).split("=", 1)[1].strip().rstrip(";")
        try:
            mapping = json.loads(raw_json)
        except Exception:
            return []
        if not isinstance(mapping, dict):
            return []
        boards: list[HotBoard] = []
        for raw_val in mapping.values():
            parts = str(raw_val or "").split(",")
            if len(parts) < 8:
                continue
            code = parts[0].strip()
            name = parts[1].strip()
            if not code or not name:
                continue
            boards.append(
                HotBoard(
                    code=code,
                    name=name,
                    change_amount=_to_float(parts[4]),
                    change_pct=_to_float(parts[5]),
                    turnover=_to_float(parts[7]),
                )
            )
        if mode == "turnover":
            boards.sort(key=lambda b: b.turnover or 0.0, reverse=True)
        else:
            boards.sort(key=lambda b: b.change_pct if b.change_pct is not None else -999.0, reverse=True)
        return boards[:limit]

    def _board_stocks_sina(
        self,
        board_code: str,
        mode: str,
        limit: int,
        proxy: str | None,
    ) -> list[HotStock]:
        params = {
            "page": 1,
            "num": limit,
            "sort": "amount" if mode == "turnover" else "changepercent",
            "asc": 0,
            "node": board_code,
            "_s_r_a": "page",
        }
        data = market_get(
            _SINA_RANK_URL,
            host_key=_SINA_HOST,
            params=params,
            headers=_SINA_HEADERS,
            proxy=proxy,
            verify=False,
            parse="json",
            retries=_SOURCE_RETRIES,
            timeout=_SOURCE_TIMEOUT,
            min_interval_s=0.0,
            log_label="发现榜单 sina:board_stocks",
        )
        return _map_sina_stocks(data or [], "CN")

    def _hot_stocks_ths(self, limit: int, proxy: str | None) -> list[HotStock]:
        data = market_get(
            _THS_HOT_URL,
            host_key=_THS_HOST,
            params={"stock_type": "a", "type": "hour", "list_type": "normal"},
            headers=_THS_HEADERS,
            proxy=proxy,
            verify=False,
            parse="json",
            retries=_SOURCE_RETRIES,
            timeout=_SOURCE_TIMEOUT,
            min_interval_s=0.0,
            log_label="发现榜单 ths:hot_list",
        )
        return _map_ths_stocks(data if isinstance(data, dict) else None, "CN", limit)

    def _hot_stocks_rank(self, limit: int, proxy: str | None) -> list[HotStock]:
        payload = _post_json(
            _RANK_URL,
            host_key=_RANK_HOST,
            payload={
                "appId": "appId01",
                "globalId": "",
                "marketType": "",
                "pageNo": 1,
                "pageSize": limit,
            },
            headers=_RANK_HEADERS,
            proxy=proxy,
        )
        if not payload:
            return []
        code = payload.get("code")
        try:
            ok = code is None or int(code) == 0
        except (TypeError, ValueError):
            ok = False
        if not ok:
            return []
        return _map_rank_stocks(payload.get("data") or [], "CN")

    def _get_json(
        self,
        url: str,
        *,
        params: dict,
        proxy: str | None,
        host_key: str,
        label: str,
    ) -> dict[str, Any] | None:
        data = market_get(
            url,
            host_key=host_key,
            params=params,
            headers=_HEADERS,
            proxy=proxy,
            verify=False,
            parse="json",
            retries=_SOURCE_RETRIES,
            timeout=_SOURCE_TIMEOUT,
            min_interval_s=0.0,
            log_label=f"发现榜单 {label}",
        )
        return data if isinstance(data, dict) else None
