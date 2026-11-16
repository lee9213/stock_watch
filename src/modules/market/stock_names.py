"""关联股票的确定性回填：正文点名了 A 股，但 LLM 没给出代码时补上。

实测「*ST动力 第七次终止上市风险提示」这条新闻 relation_level=7、
bullish_level=-9，却 relations_stocks 为空——强信号因此失去可执行性。
LLM 不敢凭简称猜代码是合理的，这里改用本地全市场证券清单做一次精确匹配，
属于确定性后处理，不依赖模型二次判断。
"""

from __future__ import annotations

import logging
import re
import unicodedata
from functools import lru_cache

logger = logging.getLogger(__name__)

# 正文点名的股票最多补 3 只：补全是为了让信号可交易，不是为了做全量抽取。
MAX_BACKFILL_STOCKS = 3

# 这些名字本身就是行业泛称，正文写「人形机器人」「人工智能」时并非指代该股，
# 命中率低但误挂率高，直接排除。
GENERIC_NAMES = frozenset({"机器人", "人工智能", "大数据", "云计算", "物联网"})

# 券商列表里的除权/新股标记
_NAME_PREFIXES = ("XD", "XR", "DR")
_NAME_SUFFIX_CUT = "-"

# 简称必须扮演「动作主体」才认：紧跟其后的 10 个字里要出现一个动作词。
# 纯按名称匹配会误挂大量泛称/背景公司，实测三例：
#   「中国银行间市场交易商协会」→ 中国银行（应为 601988 的影子匹配）
#   「上涨 0.25 个百分点」→ 股票「百分点」(875186)
#   「启明创投…被投企业甘李药业、康希诺」→ 把投资标的当成新闻主体
_ACTION_WORDS = (
    "公告", "发布", "披露", "表示", "称", "拟", "回购", "增持", "减持",
    "涨停", "跌停", "大涨", "大跌", "上涨", "下跌", "上市", "停牌", "复牌",
    "中标", "签署", "获批", "完成", "实现", "预计", "发生", "成交", "互动",
)
# 简称与动作词之间允许的填充字符：日期、括号里的代码、连接词。
_FILLER = set("（）()【】[]《》 \t\r\n，,。．.：:；;、-—~～0123456789年月日时分秒的于在"
              "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")


def _is_action_subject(text: str, end: int) -> bool:
    rest = text[end: end + 20].lstrip("".join(sorted(_FILLER)))
    return rest.startswith(_ACTION_WORDS)


def _clean_name(raw: str) -> str:
    name = (raw or "").strip()
    if not name:
        return ""
    for prefix in _NAME_PREFIXES:
        if name.startswith(prefix) and len(name) > len(prefix) + 2:
            name = name[len(prefix):].strip()
            break
    if _NAME_SUFFIX_CUT in name:
        # 「九号公司-WD」这类后缀是行情软件加的标记，正文只写「九号公司」
        head = name.split(_NAME_SUFFIX_CUT, 1)[0].strip()
        if len(head) >= 3:
            name = head
    return name


def _build_index(items: list[dict] | None) -> tuple[dict[str, str], re.Pattern[str] | None]:
    """清单 → (名称→代码, 最长优先匹配正则)。同名多代码视为歧义，直接丢弃。"""
    mapping: dict[str, str] = {}
    ambiguous: set[str] = set()
    for item in items or []:
        if not isinstance(item, dict):
            continue
        if item.get("market") not in ("CN", "BJ"):
            continue
        if item.get("asset_type") != "stock":
            continue
        raw_name = str(item.get("name") or "")
        # 「(已切换)」是北交所旧代码（8xxxxx）的标记：这类条目不是现行代码，
        # 不能参与正文简称 → 代码的回填。
        if _SWITCHED_MARK in raw_name:
            continue
        name = _clean_name(raw_name)
        code = str(item.get("symbol") or "").strip()
        # 少于 3 字的简称（含大量行业泛称）误匹配率过高，不参与回填
        if len(name) < 3 or not code or name in GENERIC_NAMES:
            continue
        known = mapping.get(name)
        if known and known != code:
            ambiguous.add(name)
            continue
        mapping[name] = code
    for name in ambiguous:
        mapping.pop(name, None)
    if not mapping:
        return {}, None
    # 按长度倒序：正则分支按顺序尝试，长名称先命中，避免「中金」吃掉「中金公司」
    ordered = sorted(mapping, key=len, reverse=True)
    return mapping, re.compile("|".join(re.escape(name) for name in ordered))


@lru_cache(maxsize=1)
def _catalog_index() -> tuple[dict[str, str], re.Pattern[str] | None]:
    """只用本地清单缓存：分析热路径不能因为清单缺失就去请求外部行情接口。"""
    try:
        # 走缓存读取（allow_stale 容忍过期），避免 get_stock_list() 在缓存缺失时
        # 触发整份全市场拉取，把分析 worker 卡住。
        from src.platform.marketdata.stock_list import _load_cache

        items = _load_cache(allow_stale=True)
    except Exception:
        logger.warning("证券清单加载失败，本次跳过关联股票回填", exc_info=True)
        return {}, None
    return _build_index(items)


# ---------------------------------------------------------------------------
# 关联标的的清单校验：退市股 / 度量词 / 名称-代码一致性
# ---------------------------------------------------------------------------

# 这些词本身可能是证券简称（如新三板「百分点」875186），但财经新闻里绝大多数
# 出现是「上涨 0.25 个百分点」这类度量描述，LLM 会把它们误当公司挂进关联标的。
MEASURE_WORD_NAMES = frozenset({"百分点", "基点"})
# 名称左侧紧邻这些字符时属于度量描述：「个百分点」「0.25 个百分点」「5 基点」。
_MEASURE_LEFT = set("个0123456789.．％% ")
# 行情软件给名称加的临时/状态标记，比较时先剥掉。
_NAME_MARKERS = ("*ST", "ST", "XD", "XR", "DR")
_NAME_SUFFIX_MARKERS = ("-WD", "-UW", "-U", "-W")
# 北交所改号后，东财给旧代码（8xxxxx）的简称加了「(已切换)」后缀。
_SWITCHED_MARK = "(已切换)"


def _normalize_text(raw: str) -> str:
    """全角转半角、去空白：清单和正文对同一只股的写法差异都收敛到这里。"""
    return unicodedata.normalize("NFKC", raw or "").replace(" ", "").replace("\u3000", "")


def _normalize_name(raw: str) -> str:
    """简称归一化：去掉 ST/XD 等标记、-U/-W 后缀与「已切换」标记。"""
    text = _normalize_text(raw).replace(_SWITCHED_MARK, "")
    for prefix in _NAME_MARKERS:
        if text.startswith(prefix) and len(text) > len(prefix) + 2:
            text = text[len(prefix):]
            break
    for suffix in _NAME_SUFFIX_MARKERS:
        if text.endswith(suffix) and len(text) > len(suffix) + 2:
            text = text[: -len(suffix)]
            break
    return text


@lru_cache(maxsize=1)
def _raw_catalog_items() -> tuple[dict, ...]:
    try:
        from src.platform.marketdata.stock_list import _load_cache

        items = _load_cache(allow_stale=True) or []
    except Exception:
        logger.warning("证券清单加载失败，本次跳过关联标的校验", exc_info=True)
        return ()
    return tuple(item for item in items if isinstance(item, dict))


@lru_cache(maxsize=1)
def _catalog_items() -> tuple[dict, ...]:
    """本地清单里的 A 股/场内基金（含北交所）。"""
    return tuple(item for item in _raw_catalog_items() if item.get("market") in ("CN", "BJ"))


@lru_cache(maxsize=1)
def _catalog_code_names() -> dict[str, str]:
    """代码 → 清单官方简称（含场内基金），用于退市校验与补名。

    与 ``_catalog_index`` 同源，但不做同名/短名过滤：这里要回答的只是
    「这只代码在清单里叫什么、是不是已退市」，不参与正文取名回填。
    """
    names: dict[str, str] = {}
    for item in _catalog_items():
        code = str(item.get("symbol") or "").strip()
        name = _normalize_text(str(item.get("name") or ""))
        if code and name:
            names[code] = name
    return names


@lru_cache(maxsize=1)
def _catalog_name_index() -> dict[str, str]:
    """归一化简称 → 唯一 A 股代码。同名多代码视为歧义，不参与改挂。"""
    from src.modules.market.news_store import is_tradable_code

    index: dict[str, str] = {}
    ambiguous: set[str] = set()
    for item in _catalog_items():
        if item.get("asset_type") != "stock":
            continue
        raw_name = str(item.get("name") or "")
        code = str(item.get("symbol") or "").strip()
        # 北交所旧代码（「××(已切换)」）与新三板 8xxxxx 都不可交易；它们的
        # 简称还会与现行 920xxx 同名，混进来会把可交易名称判成歧义而丢掉。
        if _SWITCHED_MARK in raw_name or not is_tradable_code(code):
            continue
        name = _normalize_name(raw_name)
        # 少于 2 字的简称与行业泛称误匹配率过高，不参与改挂
        if not code or len(name) < 2 or name in GENERIC_NAMES:
            continue
        known = index.get(name)
        if known and known != code:
            ambiguous.add(name)
            continue
        index[name] = code
    for name in ambiguous:
        index.pop(name, None)
    return index


@lru_cache(maxsize=1)
def _bse_alias_map() -> dict[str, str]:
    """北交所旧代码（8xxxxx「××(已切换)」）→ 现行 920xxx。

    北交所 2024 年统一改号为 920xxx，东财清单仍保留旧代码并用「(已切换)」
    标记。LLM 读到的新闻正文常用旧代码，这里按去掉标记后的简称一对一配对，
    让旧代码仍能落到可交易标的上；没有对应的（已退市/未转板）不予改挂。
    """
    current: dict[str, str] = {}
    legacy: dict[str, str] = {}
    for item in _catalog_items():
        if item.get("asset_type") != "stock":
            continue
        raw_name = _normalize_text(str(item.get("name") or ""))
        code = str(item.get("symbol") or "").strip()
        if not code or not raw_name:
            continue
        name = _normalize_name(raw_name)
        if code.startswith("920"):
            current.setdefault(name, code)
        elif _SWITCHED_MARK in raw_name:
            legacy.setdefault(name, code)
    return {old: current[name] for name, old in legacy.items() if name in current}


def bse_alias_code(code: str) -> str:
    """北交所旧代码换现行 920xxx；无对应（或本身不是旧代码）返回空串。"""
    return _bse_alias_map().get(str(code or "").strip(), "")


@lru_cache(maxsize=1)
def _catalog_foreign_names() -> frozenset[str]:
    """港美股个股简称：这些名字出现在关联标的里时，A 股代码一定是错配。

    只收个股，不收 ETF——港股也有「恒生科技ETF」这类同名 ETF，
    不能因此把 A 股 513130「恒生科技ETF华泰柏瑞」当成错配丢掉。
    """
    names = set()
    for item in _raw_catalog_items():
        if item.get("market") in ("CN", "BJ") or item.get("asset_type") != "stock":
            continue
        name = _normalize_name(str(item.get("name") or ""))
        if name:
            names.add(name)
    return frozenset(names)


def catalog_stock_name(code: str) -> str:
    """清单里的官方简称；查不到返回空串。"""
    return _catalog_code_names().get(str(code or "").strip(), "")


# 清单过期到不可信：超过这个年龄，「不在清单」不再作为剔除依据。
# 清单只由启动刷新与交易日 08:30 定时刷新写入，留 10 天余量覆盖长假。
CATALOG_MAX_AGE_SEC = 86400 * 10


@lru_cache(maxsize=1)
def _catalog_age_seconds() -> float | None:
    try:
        from src.platform.marketdata.stock_list import cache_age_seconds

        return cache_age_seconds()
    except Exception:
        return None


def catalog_available() -> bool:
    """证券清单是否可用（已加载且足够新）。

    用来区分「代码不在清单」（未上市 / 场外基金 / 幻觉代码，应剔除）与
    「清单整体不可用」（此时不能据此删标的，否则清单一挂所有关联都被清空）。
    清单过期同样按不可用处理：7 天没刷新时新股/新 ETF 都已不在表里，
    继续按清单剔除会把它们误杀。
    """
    if not _catalog_code_names():
        return False
    age = _catalog_age_seconds()
    return age is None or age <= CATALOG_MAX_AGE_SEC


def invalidate_catalog() -> None:
    """清单刷新后清掉本模块的缓存快照。

    这些函数都是 lru_cache(maxsize=1)：不失效的话，进程内会一直用
    启动时那份清单，「交易日 08:30 刷新」就只剩一个写文件动作。
    """
    for cached in (
        _raw_catalog_items,
        _catalog_items,
        _catalog_code_names,
        _catalog_name_index,
        _catalog_foreign_names,
        _catalog_index,
        _bse_alias_map,
        _catalog_age_seconds,
    ):
        clear = getattr(cached, "cache_clear", None)
        if clear:
            clear()


# 清单刷新成功 → 失效本模块快照；回调由 stock_list 在 _save_cache 之后触发。
try:
    from src.platform.marketdata.stock_list import add_refresh_listener

    add_refresh_listener(invalidate_catalog)
except Exception:  # pragma: no cover - 平台层不可用时不影响分析主流程
    logger.warning("证券清单刷新回调注册失败", exc_info=True)


def align_stocks(stocks: list) -> list:
    """让代码与名称指向同一家公司。

    LLM 给代码是从记忆里召回，给名称是从正文里读出：名称更可信。实测
    「中航沈飞」挂 002179（实为中航光电，沈飞是 600760），「博思软件」挂
    300571（实为平治信息，博思是 300525）。规则：
    1. 名称能唯一解析到另一只 A 股 → 改挂该代码（目标已退市则丢弃）；
    2. 名称是港美股个股 → 丢弃（A 股体系没有可交易映射）；
    3. 其余把名称改写成清单官方简称（代码为准），消除书写变体与描述后缀。
    """
    code_names = _catalog_code_names()
    name_codes = _catalog_name_index()
    foreign = _catalog_foreign_names()

    rows: list = []
    seen: set[str] = set()
    for item in stocks or []:
        if not isinstance(item, dict):
            continue
        code = str(item.get("code") or "").strip()
        name = str(item.get("name") or "").strip()
        official = code_names.get(code, "")
        if official:
            if not name or name == code or _normalize_name(name) == _normalize_name(official):
                name = official
            else:
                target = name_codes.get(_normalize_name(name))
                if target and target != code:
                    target_official = code_names.get(target, "")
                    if "退市" in target_official:
                        continue
                    code, name = target, target_official
                elif _normalize_name(name) in foreign:
                    continue
                else:
                    name = official
        if code in seen:
            continue
        seen.add(code)
        rows.append({"code": code, "name": name or code})
    return rows


def _mentions_as_company(text: str, name: str) -> bool:
    """正文里是否存在「不是度量短语」的那次出现。"""
    start = 0
    while True:
        index = text.find(name, start)
        if index < 0:
            return False
        if index == 0 or text[index - 1] not in _MEASURE_LEFT:
            return True
        start = index + len(name)


def prune_measure_word_stocks(stocks: list, text: str) -> list:
    """剔除被误挂成公司的「度量词」标的。

    只有名称确实是度量词、且正文里每一次出现都嵌在度量短语里才剔除；
    「百分点科技宣布…」这种真实点名会保留。
    """
    code_names = _catalog_code_names()
    body = text or ""
    kept: list = []
    for item in stocks or []:
        if not isinstance(item, dict):
            kept.append(item)
            continue
        code = str(item.get("code") or "").strip()
        candidates = {str(item.get("name") or "").strip(), code_names.get(code, "")}
        measures = [name for name in candidates if name in MEASURE_WORD_NAMES]
        if measures and not any(_mentions_as_company(body, name) for name in measures):
            continue
        kept.append(item)
    return kept


def mentions_listed_company(text: str) -> bool:
    """正文是否点名了某只 A 股（清单内唯一简称，≥3 字）。

    供采集预筛使用：「楚江新材：子公司固态电池设备正在研发」这类原文
    不含「股票/公告」等市场词，但点名了上市公司，关键词闸门会漏采。
    """
    _, pattern = _catalog_index()
    return bool(pattern and pattern.search(text or ""))


def backfill_stocks_from_text(
    text: str,
    stocks: list[dict[str, str]],
    *,
    catalog: dict[str, str] | None = None,
    limit: int = MAX_BACKFILL_STOCKS,
) -> list[dict[str, str]]:
    """正文里出现的 A 股简称 → 追加到关联股票。

    ``catalog`` 仅供测试注入；生产走本地清单缓存。
    """
    if not text or len(stocks) >= limit:
        return stocks
    if catalog is not None:
        mapping, pattern = _build_index(
            [{"name": name, "symbol": code, "market": "CN", "asset_type": "stock"}
             for name, code in catalog.items()]
        )
    else:
        mapping, pattern = _catalog_index()
    if pattern is None:
        return stocks

    from src.modules.market.news_store import is_tradable_code

    rows = [dict(item) for item in stocks]
    seen = {str(item.get("code") or "") for item in stocks}
    for match in pattern.finditer(text):
        name = match.group(0)
        code = mapping.get(name)
        if not code or code in seen or not is_tradable_code(code):
            continue
        if not _is_action_subject(text, match.end()):
            continue
        rows.append({"code": code, "name": name})
        seen.add(code)
        if len(rows) >= limit:
            break
    return rows
