"""新闻跨来源去重键：同花顺、证券之星对同一事件写法不同，md5 / 链接对不上。"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from difflib import SequenceMatcher

TITLE_KEY_LENGTH = 30
# 过短的标题（如「暴雷」「快讯」）容易撞车，不参与去重。
TITLE_KEY_MIN_LENGTH = 8
# 首句过短时（「利好来了！」「刚刚！」这类标题党）继续累积后续句子到这个长度：
# 只累到 8 字会得到「利好来了北京重磅发布」这种过于笼统的键，容易把同城不同
# 政策误判成同一事件；累到 16 字才能带上「事关氢能产业」这类区分信息。
TITLE_KEY_EXTEND_LENGTH = 16
# 实测：0.85 以上为同一事件（跨来源改写、同品种盘中更新）；0.77 起出现「现货白银 / COMEX 白银」「多晶硅 / 沪锡」这类不同事件。
TITLE_SIMILARITY_THRESHOLD = 0.85
# 短标题被长标题完整包含时视为同一条（如一方多了「符合市场预期」）；太短的包含关系不可靠。
TITLE_CONTAIN_MIN_LENGTH = 10
_SENTENCE_SPLIT = re.compile(r"[。！？!?]")
# 「（原标题：xxx）」之后是重复的原始标题，先截掉，否则会被拼进键里。
_ORIGINAL_TITLE = re.compile(r"[（(]\s*原标题[：:]?")
_TITLE_STRIP = re.compile(r"[\s，,：:、；;“”\"'‘’（）()【】\[\]《》<>·…—_-]")


def news_title_key(text: str | None) -> str:
    """取首句作标题，去标点空白后截前 30 字；不足 8 字返回空串。

    首句过短时继续累积后续句子——原实现直接返回空串，等于让「利好来了！北京，
    重磅发布！事关氢能产业」这类标题彻底退出跨来源判重（实测同一事件被两次
    分析、页面上出现两条）。累积到 8 字虽能成键，但「利好来了北京重磅发布」
    太笼统，故要求累积到 16 字。
    """
    cleaned = _ORIGINAL_TITLE.split((text or "").strip(), maxsplit=1)[0]
    sentences = _SENTENCE_SPLIT.split(cleaned)
    key = _TITLE_STRIP.sub("", sentences[0]) if sentences else ""
    if len(key) < TITLE_KEY_MIN_LENGTH:
        buffer = key
        for sentence in sentences[1:]:
            buffer += _TITLE_STRIP.sub("", sentence)
            if len(buffer) >= TITLE_KEY_EXTEND_LENGTH:
                break
        key = buffer
    key = key[:TITLE_KEY_LENGTH]
    return key if len(key) >= TITLE_KEY_MIN_LENGTH else ""


def titles_similar(a: str, b: str) -> bool:
    return has_similar_title(a, [b])


_BUCKET_SECONDS = 3600
DEFAULT_INDEX_WINDOW_HOURS = 12


class TitleIndex:
    """(标题键, 发布时间) 的小时桶索引。

    判重时只需要比较时间窗内的标题，但直接遍历几千条历史标题会对每条候选做
    一次全量过滤 + 字符串相似度计算。按小时分桶后只扫 2N+1 个桶，结果与
    ``has_similar_title`` 在全量列表上的判定完全一致。
    """

    __slots__ = ("_buckets", "_window_hours")

    def __init__(self, window_hours: int = DEFAULT_INDEX_WINDOW_HOURS):
        self._window_hours = max(1, int(window_hours))
        self._buckets: dict[int, list[str]] = {}

    @staticmethod
    def _bucket(moment) -> int:
        # 需要带时区的 datetime，naive 会被当作本地时间，跨时区会错位。
        return int(moment.timestamp() // _BUCKET_SECONDS)

    def add(self, key: str, moment) -> None:
        if key and moment is not None:
            self._buckets.setdefault(self._bucket(moment), []).append(key)

    def has_similar(self, key: str, moment) -> bool:
        if not key or moment is None or not self._buckets:
            return False
        bucket = self._bucket(moment)
        span = self._window_hours
        for offset in range(-span, span + 1):
            candidates = self._buckets.get(bucket + offset)
            if candidates and has_similar_title(key, candidates):
                return True
        return False

    def add_anchors(self, key: str, *moments) -> None:
        """同一条记录按多个时间锚入桶（发布时间 + 入库时间）。

        转载 / 旧文重发会让「发布时间」和「入库时间」相差十几小时，只按发布
        时间开窗时，同一条新闻换个来源再进来会落在窗口外而漏判。
        """
        for moment in moments:
            self.add(key, moment)

    @property
    def window_seconds(self) -> int:
        return self._window_hours * _BUCKET_SECONDS

    def __len__(self) -> int:
        return sum(len(keys) for keys in self._buckets.values())


def has_similar_title(key: str, candidates: Iterable[str]) -> bool:
    """key 与候选标题中任意一条相似即返回 True。"""
    if not key:
        return False
    matcher = SequenceMatcher(None)
    matcher.set_seq2(key)
    for candidate in candidates:
        if not candidate:
            continue
        if candidate == key:
            return True
        shorter, longer = (key, candidate) if len(key) <= len(candidate) else (candidate, key)
        if len(shorter) >= TITLE_CONTAIN_MIN_LENGTH and shorter in longer:
            return True
        matcher.set_seq1(candidate)
        if matcher.real_quick_ratio() < TITLE_SIMILARITY_THRESHOLD:
            continue
        if matcher.quick_ratio() < TITLE_SIMILARITY_THRESHOLD:
            continue
        if matcher.ratio() >= TITLE_SIMILARITY_THRESHOLD:
            return True
    return False


# ---------------------------------------------------------------------------
# 正文相似度：标题判重的补充
#
# 同一事件被多家改写时，首句往往**完全不同**，标题判重必然漏：
#   海洋王(002724.SZ)公告股价10个交易日涨幅偏离值累计超100%…
#   海洋王11月1日披露股票严重异常波动公告，称AI+智慧照明业务收入规模有限…
# 但正文里的事件要素（股票、异常波动、10个交易日、AI+智慧照明、收入规模有限）
# 高度重合。所以再加一层「全文 2-gram Jaccard」。
#
# 实测 168 条历史新闻标定：真重复对落在 0.33~0.68，而假重复对（赛力斯 vs 上汽
# 集团，两条都是「XX公告10月销量…同比下降X%」模板）落在 0.30~0.32。光看文本
# 相似度两个区间是重叠的，必须叠加「实体」约束：两条都认出了主体且主体不同时，
# 直接不合并；有共同主体才放宽到 0.30。
# ---------------------------------------------------------------------------
CONTENT_GRAM_SIZE = 2
# 正文只取前 400 字做指纹：事件要素几乎都在开头，全文参与会让不同长度的报道
# 相似度被稀释，也白白消耗 CPU。
CONTENT_SIGNATURE_LENGTH = 400
# 两条都认出主体且主体相同（同一只股票/同一家机构）时的阈值。
CONTENT_JACCARD_SAME_ENTITY = 0.30
# 至少一方认不出主体时（多为宏观/政策类）的阈值：调高是因为此时没有主体兜底，
# 0.30 会误伤「不同公司但因公告模板相似」的条目。
CONTENT_JACCARD_NO_ENTITY = 0.45

# 事件类型：同一主体 + 同一类型，基本可以断定是同一件事，不必再看文本相似度。
# 实测「上汽集团 10 月销量」三条正文相似度只有 0.19~0.54、「海洋王异常波动」四条
# 低到 0.18，单看阈值要放到 0.18 才抓得住，而那个区间又会把同公司不同类型公告
# 卷进来。分类后 14 对同主体同类型的样本全部是真重复，无一误合。
# 顺序即优先级：先命中者为准。
_EVENT_KEYWORDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("异常波动", ("异常波动", "涨幅偏离值", "跌幅偏离值", "严重异常")),
    ("立案", ("立案", "行政处罚", "警示函", "监管措施", "退市风险")),
    ("回购", ("回购",)),
    ("增减持", ("增持", "减持")),
    ("业绩", ("三季报", "半年报", "年报", "业绩预告", "业绩快报", "净利润", "营收")),
    ("重组", ("重组", "收购", "并购", "资产购买", "发行股份购买", "股权转让")),
    ("订单", ("中标", "订单", "签约", "合同金额", "框架协议")),
    ("分红", ("分红", "派息", "派现", "权益分派")),
    ("产销", ("销量", "产销", "销售量", "交付量")),
    ("停牌", ("停牌", "复牌")),
)

# 6 位证券代码：002724 / 002724.SZ / 688613.SH 都认。
_ENTITY_CODE = re.compile(r"(?<!\d)(\d{6})(?:\.(?:SZ|SH|BJ|sz|sh|bj))?")
# 「奥精医疗(688613.SH)」这种自带代码的写法最可靠。
_ENTITY_NAMED_CODE = re.compile(r"([A-Za-z\u4e00-\u9fa5*]{2,6})[（(](\d{6})")
# 句首「XX公告 / XX披露 / XX公布 / XX拟 / XX收到」——只在开头找，避免把正文里
# 随手提到的公司都当成主体（实测全文扫描会抽出「日俄乌双方」「发布分析报告」这类噪声）。
# 名字部分用**非贪婪**：贪婪会把「奥精医疗公告」整个吃掉（拿「收到」当动作词）。
_ENTITY_HEAD = re.compile(
    r"([A-Za-z\u4e00-\u9fa5*]{2,6}?)"
    r"(?:\d{1,2}月\d{1,2}日(?:晚|早)?|晚间|早间)?"
    r"(?:公告|公布|披露|发布|拟|宣布|收到|签约|中标|增持|回购)"
)
# 句首之前常有的日期/媒体署名，先剥掉再找主体。
_LEAD_NOISE = re.compile(
    r"^(?:"
    r"(?:财联社|证券时报|券商中国|上海证券报|中国证券报|每日经济新闻|界面新闻|"
    r"新浪财经|华尔街见闻|金十数据|智通财经|新华社|人民日报)"
    r"(?:\d{1,2}月\d{1,2}日)?(?:报道|讯|获悉|消息)?[，,：:]?"
    r"|(?:19|20)\d{2}年\d{1,2}月\d{1,2}日(?:晚|早)?[，,]?"
    r"|\d{1,2}月\d{1,2}日(?:晚|早)?[，,]?"
    r"|当地时间\d{1,2}月\d{1,2}日[，,]?"
    r"|(?:近日|昨日|今日|本周|上周|晚间|早间)[，,]?"
    r")+"
)
# 这些词后面跟着「公告/发布」也不能当主体（它们不是特定公司）。
_ENTITY_STOP = frozenset(
    {
        "公司", "公告", "三季报", "半年报", "年报", "季报", "业绩", "市场", "行业",
        "银行", "券商", "记者", "报道", "消息", "数据", "今日", "昨日", "本周",
        "上周", "我国", "全国", "美国", "韩国", "日本", "印度", "欧盟", "双方",
        "团队", "分析师", "机构", "部门", "会议", "政策", "报告",
    }
)


def content_grams(text: str | None, *, limit: int = CONTENT_SIGNATURE_LENGTH) -> frozenset[str]:
    """正文前 N 字的 2-gram 集合（去标点空白）。"""
    cleaned = _TITLE_STRIP.sub("", (text or "")[:limit])
    size = CONTENT_GRAM_SIZE
    if len(cleaned) < size:
        return frozenset()
    return frozenset(cleaned[i : i + size] for i in range(len(cleaned) - size + 1))


def news_entities(text: str | None) -> frozenset[str]:
    """抽取新闻主体：证券代码 + 句首「XX公告」里的公司名。

    只认三种高置信写法，宁可抽不到也不引入噪声——抽错的代价是把两家不同公司
    的新闻当成一条合并掉。
    """
    blob = (text or "").strip()
    if not blob:
        return frozenset()
    head = blob[:60]
    entities: set[str] = set()

    for name, code in _ENTITY_NAMED_CODE.findall(head):
        if name not in _ENTITY_STOP:
            entities.add(name)
        entities.add(code)
    entities.update(_ENTITY_CODE.findall(head))

    stripped = _LEAD_NOISE.sub("", head)
    match = _ENTITY_HEAD.match(stripped)
    if match and match.group(1) not in _ENTITY_STOP:
        entities.add(match.group(1))
    return frozenset(entities)


@dataclass(frozen=True)
class ContentSignature:
    """一条新闻的正文指纹：2-gram 集合 + 主体 + 事件类型 + 量化事实。"""

    grams: frozenset[str]
    entities: frozenset[str]
    event: str | None = None
    # 量化事实 (方向, 数值, 单位)。用来区分「同一事件」与「同一标的的增量行情快照」：
    # 日经跌 3% 与跌 7% 的文本模板几乎一样，但它们是两次独立更新，合并会丢信息。
    quantities: frozenset[tuple[str, str, str]] = frozenset()
    # 开头的主体（去掉媒体名、日期后的前几个字）。主体名单认不全时，
    # 用它兜底判断「是不是同一家公司在说同一件事」。
    subject: str = ""


# 正文开头常带媒体名 / 日期 / 电讯头，先剥掉再取主体。
_LEAD_NOISE_RE = re.compile(r"^[【\[（(\s\u3000“\"'']+")
_LEAD_DATE_RE = re.compile(
    r"(?:20\d{2}年)?\d{1,2}月\d{1,2}日"
    r"(?:上午|下午|晚间|早间|盘前|盘中|盘后|收盘后|今晨|今日)?"
)
_LEAD_MEDIA = (
    "证券时报", "上海证券报", "中国证券报", "新华财经", "每日经济新闻",
    "华尔街见闻", "智通财经", "东方财富网", "第一财经", "经济观察报",
    "21世纪经济报道", "中国基金报", "券商中国", "澎湃新闻", "格隆汇",
    "同花顺", "财联社", "财新",
)
# 媒体名后面常见的电讯尾词。只在后面紧跟标点时剥离，避免把「电讯股」这类
# 正常主体吃成空串。
_LEAD_NOISE_WORDS = ("报道", "获悉", "消息", "发布", "表示", "称", "讯", "电")
_LEAD_PUNCT = "：:，, 、"
_SUBJECT_RE = re.compile(r"[\u4e00-\u9fa5A-Za-z0-9*]{1,10}")
# 宏观类新闻的开头主体常写成不同别名，不归一化会把同一件事判成两件。
_SUBJECT_ALIASES = (
    ("中国人民银行", "央行"),
    ("人民银行", "央行"),
    ("证券监督管理委员会", "证监会"),
    ("券商", "证券公司"),
)
_SUBJECT_COUNT = re.compile(r"^(?:\d{1,3}\s*[只家个位名款]|共有|共计)")


def leading_subject(text: str | None) -> str:
    """取正文开头的主体串：剥掉媒体名、日期、电讯头后的前 10 个字。"""
    body = _LEAD_NOISE_RE.sub("", (text or "").strip())
    for _ in range(6):
        changed = False
        for media in _LEAD_MEDIA:
            if body.startswith(media):
                body = body[len(media):].lstrip(_LEAD_PUNCT + " ")
                changed = True
        matched = _LEAD_DATE_RE.match(body)
        if matched:
            body = body[matched.end():].lstrip(_LEAD_PUNCT + " ")
            changed = True
        for word in _LEAD_NOISE_WORDS:
            if not body.startswith(word):
                continue
            rest = body[len(word):]
            if rest and rest[0] not in _LEAD_PUNCT:
                continue
            body = rest.lstrip(_LEAD_PUNCT + " ")
            changed = True
            break
        if not changed:
            break
    matched = _SUBJECT_RE.match(body)
    return matched.group(0) if matched else ""


def _normalize_subject(value: str) -> str:
    # 「3只中证动漫游戏指数ETF」这类开头是计数，不是主体；不剥掉会让
    # 「3只中证…」与「3只中证…」共享 4 字前缀而误判成同一件事。
    value = _SUBJECT_COUNT.sub("", value or "")
    for alias, canonical in _SUBJECT_ALIASES:
        if value.startswith(alias):
            return canonical + value[len(alias):]
    return value


def subjects_compatible(a: str, b: str) -> bool:
    """两个开头主体是否指向同一个对象。

    公共前缀 ≥4 字视为同一主体（「埃泰克 / 臻宝科技」这类同模板不同公司在这里
    被挡掉）；较短一方被对方完整覆盖且至少 2 字时也视为同一主体——这样
    「央行 / 央行、证监会将召集」「海洋王 / 海洋王公告」能合并，
    而「日本央行 / 日本政府」不会。
    """
    a = _normalize_subject(a or "")
    b = _normalize_subject(b or "")
    if not a or not b:
        return False
    shared = 0
    for left, right in zip(a, b):
        if left != right:
            break
        shared += 1
    if shared >= 4:
        return True
    return shared >= 2 and shared == min(len(a), len(b))


# 只收有明确量纲的数字：裸「元」「股」会被「10个交易日」「27万股」这类表述误伤。
_MAGNITUDE_RE = re.compile(
    r"(?P<sign>[+\-＋－])?"
    r"(?P<dir>上涨|下跌|大涨|大跌|飙升|重挫|涨|跌|升|降|增|减)?"
    r"\s*(?P<value>\d+(?:\.\d+)?)\s*"
    r"(?P<unit>美元/桶|美元/盎司|元/吨|元/桶|元/股|亿美元|亿港元|万美元|万亿元|亿元|万元"
    r"|港元|美元|%|％|点)"
)

_UP_WORDS = frozenset({"涨", "上涨", "大涨", "升", "增", "飙升"})
_DOWN_WORDS = frozenset({"跌", "下跌", "大跌", "降", "减", "重挫"})


def news_quantities(text: str | None) -> frozenset[tuple[str, str, str]]:
    """抽取可比较的量化事实：(方向, 数值, 单位)。

    方向归并成 up/down/空，数值归一成最简小数串（1% 与 1.0% 视为同一事实）。
    """
    facts: set[tuple[str, str, str]] = set()
    for match in _MAGNITUDE_RE.finditer(text or ""):
        try:
            value = f"{float(match.group('value')):g}"
        except ValueError:
            continue
        unit = match.group("unit").replace("％", "%")
        direction = match.group("dir") or ""
        if direction in _UP_WORDS:
            direction = "up"
        elif direction in _DOWN_WORDS:
            direction = "down"
        elif match.group("sign") in ("+", "＋"):
            direction = "up"
        elif match.group("sign") in ("-", "－"):
            direction = "down"
        else:
            direction = ""
        facts.add((direction, value, unit))
    return frozenset(facts)


def quantities_conflict(
    a: frozenset[tuple[str, str, str]],
    b: frozenset[tuple[str, str, str]],
) -> bool:
    """同一单位上给出**完全不相交**的量化事实 → 是同一标的的两次快照，不是同一事件。

    按单位分组再比交集，不能逐对比较：一段正文里本来就可能同时出现
    「4亿至6亿元增持计划」，逐对比较会把同一条新闻的两个数字判成矛盾。
    日经跌 3% 与跌 7%、原油涨 1% 与跌 1% 则是彻底的量纲内冲突。
    """
    if not a or not b:
        return False
    by_unit_a: dict[str, set[tuple[str, str]]] = {}
    for direction, value, unit in a:
        by_unit_a.setdefault(unit, set()).add((direction, value))
    by_unit_b: dict[str, set[tuple[str, str]]] = {}
    for direction, value, unit in b:
        by_unit_b.setdefault(unit, set()).add((direction, value))
    for unit, facts_a in by_unit_a.items():
        facts_b = by_unit_b.get(unit)
        if facts_b and not (facts_a & facts_b):
            return True
    return False


def contents_duplicate(
    a: "ContentSignature",
    b: "ContentSignature",
) -> bool:
    """正文指纹判重。

    判定顺序（每一层都在实测样本上标定过）：

    0. 同一单位的量化事实互相矛盾 → 直接放行（增量行情快照不是重复）。
    1. 两条都认出了主体且主体**不同** → 直接放行。这一步挡掉「赛力斯 / 上汽集团
       都发『10月销量同比下降X%』」这类同模板不同公司的误合并。
    2. 主体相同且事件类型相同（都是「异常波动」「回购」…）→ 同一件事，合并。
    3. 主体相同但类型不同 → 看文本相似度是否 ≥ 0.30。
    4. 至少一方认不出主体（宏观/政策/海外）→ 文本相似度要达到 0.45。
    """
    if not a.grams or not b.grams:
        return False
    overlap = len(a.grams & b.grams)
    if not overlap:
        return False
    # 「指数/商品跌 3% → 5% → 7%」是同一标的的连续更新，文本几乎逐字相同。
    # 若只按相似度合并，行情推进幅度会被整段吞掉——对量化是数据丢失事故。
    if quantities_conflict(a.quantities, b.quantities):
        return False
    if a.entities and b.entities:
        if not (a.entities & b.entities):
            return False
        if a.event and a.event == b.event:
            return True
        jaccard = overlap / (len(a.grams) + len(b.grams) - overlap)
        return jaccard >= CONTENT_JACCARD_SAME_ENTITY
    # 认不出主体时（两家公司同一模板的回购公告、不同主题的 ETF 快讯），
    # 仅靠文本相似度必然误合并：批量「XX 公告回购 3000 万至 5000 万」的
    # 文本几乎逐字相同。必须先确认**开头的主体是同一个**，再比相似度。
    if a.event and b.event and a.event != b.event:
        return False
    if not subjects_compatible(a.subject, b.subject):
        return False
    jaccard = overlap / (len(a.grams) + len(b.grams) - overlap)
    return jaccard >= CONTENT_JACCARD_NO_ENTITY


# ---------------------------------------------------------------------------
# 预判重口径：抓详情前只有列表页标题，没有正文
#
# 标题只有 20~40 字，2-gram 数量远少于正文（400 字），Jaccard 天然偏低。
# 而这里判错的代价是**永久漏抓一条真新闻**（该 URL 直接被跳过，匿名无标记），
# 远比入库层误合并严重。所以只在三重条件全部满足时才判为同一事件：
#   1. 双方都认出主体且有交集（同一只股票 / 同一家机构）
#   2. 事件类型相同（都是「异常波动」「回购」…）
#   3. 标题指纹与正文指纹的 Jaccard ≥ 0.30
# 任一方认不出主体时一律放行——宏观/政策类标题太泛，没有主体兜底必然误判。
# ---------------------------------------------------------------------------
PRECHECK_JACCARD_SAME_ENTITY = 0.30


def title_duplicates_digest(
    title_sig: "ContentSignature",
    digest_sig: "ContentSignature",
) -> bool:
    """列表页标题指纹 vs 已入库正文指纹，是否高置信同一事件。"""
    if not title_sig.grams or not digest_sig.grams:
        return False
    if not title_sig.entities or not digest_sig.entities:
        return False
    if not (title_sig.entities & digest_sig.entities):
        return False
    if not title_sig.event or title_sig.event != digest_sig.event:
        return False
    overlap = len(title_sig.grams & digest_sig.grams)
    if not overlap:
        return False
    jaccard = overlap / (len(title_sig.grams) + len(digest_sig.grams) - overlap)
    return jaccard >= PRECHECK_JACCARD_SAME_ENTITY


def news_event_type(text: str | None) -> str | None:
    """粗分事件类型；认不出返回 None。"""
    blob = text or ""
    for name, keywords in _EVENT_KEYWORDS:
        if any(keyword in blob for keyword in keywords):
            return name
    return None


def content_signature(text: str | None) -> "ContentSignature":
    """一条新闻的正文指纹。"""
    return ContentSignature(
        grams=content_grams(text),
        entities=news_entities(text),
        event=news_event_type(text),
        quantities=news_quantities(text),
        subject=leading_subject(text),
    )
