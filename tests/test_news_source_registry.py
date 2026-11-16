"""事件驱动新闻源注册表：开关/顺序解析、字段归一化、相关性闸门。

与 ``test_news_sources.py``（各源的 HTML/字段解析）互补：这里测的是
「采哪些源、什么顺序、条目怎么归一化、什么时候该丢」。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from marketdata.types import FlashNews
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.modules.market import news_source_health
from src.modules.market import stock_names
from src.modules.market.news_prefilter import has_market_signal
from src.modules.market.news_sources import (
    EVENT_NEWS_SOURCE_TYPE,
    NEWS_SOURCE_SPECS,
    NewsSourceSpec,
    _cls_collect,
    _flash_news_items,
    load_news_sources,
    source_summary,
)
from src.platform.persistence.models import (
    DataSource,
    MarketNews,
    MarketNewsDiscard,
    NewsDigest,
)


def _factory():
    engine = create_engine("sqlite://")
    DataSource.__table__.create(engine)
    MarketNews.__table__.create(engine)
    return sessionmaker(bind=engine)


def _add(db, provider: str, *, enabled: bool = True, priority: int = 0, config: dict | None = None):
    db.add(
        DataSource(
            name=provider,
            type=EVENT_NEWS_SOURCE_TYPE,
            provider=provider,
            config=config or {},
            enabled=enabled,
            priority=priority,
        )
    )


def _flash(**kwargs) -> FlashNews:
    base = {
        "source": "cls",
        "external_id": "1",
        "title": "",
        "content": "",
        "publish_time": datetime.now(timezone.utc) - timedelta(minutes=3),
        "symbols": [],
        "importance": 0,
        "url": "",
    }
    base.update(kwargs)
    return FlashNews(**base)


# ---------------------------------------------------------------------------
# 开关与顺序
# ---------------------------------------------------------------------------


@pytest.fixture
def fake_registry(monkeypatch) -> dict:
    """往注册表注入几个假源，让「开关/顺序」测试不依赖真实源列表。

    真实注册表当前只有同花顺一个源（其余已下线），直接拿它测顺序是测不出来的。
    """
    from src.modules.market import news_sources

    def _make(key: str) -> NewsSourceSpec:
        return NewsSourceSpec(
            key=key, label=key, description="", config={}, fetch=lambda dedup, cfg: []
        )

    registry = {key: _make(key) for key in ("alpha", "beta", "gamma")}
    monkeypatch.setattr(news_sources, "NEWS_SOURCE_SPECS", registry)
    return registry


def test_load_respects_enabled_and_orders_by_priority(fake_registry):
    db = _factory()()
    _add(db, "alpha", priority=10)
    _add(db, "beta", enabled=False, priority=0)
    _add(db, "gamma", priority=5)
    db.commit()

    plan = load_news_sources(db)

    assert [spec.key for spec, _ in plan] == ["gamma", "alpha"], "按 priority 升序，关闭的源不出现"
    db.close()


def test_load_falls_back_to_all_sources_when_table_empty(fake_registry):
    """老库还没 seed event_news：回退默认全量，升级瞬间不会停采。"""
    db = _factory()()
    plan = load_news_sources(db)

    assert [spec.key for spec, _ in plan] == list(fake_registry)
    db.close()


def test_all_sources_disabled_means_no_collection(fake_registry):
    """有配置但全部关闭时要真的不采（与「表为空」的兜底区分开）。"""
    db = _factory()()
    _add(db, "alpha", enabled=False)
    _add(db, "gamma", enabled=False)
    db.commit()

    assert load_news_sources(db) == []
    db.close()


def test_unknown_provider_is_skipped_not_fatal(fake_registry):
    db = _factory()()
    _add(db, "alpha", priority=1)
    _add(db, "some_removed_vendor", priority=0)
    db.commit()

    assert [spec.key for spec, _ in load_news_sources(db)] == ["alpha"]
    db.close()


def test_source_summary_exposes_disabled_sources_with_implemented_flag(fake_registry):
    db = _factory()()
    _add(db, "alpha", priority=1)
    _add(db, "gone", enabled=False, priority=2)
    db.commit()

    rows = source_summary(db)

    assert [(r["provider"], r["enabled"], r["implemented"]) for r in rows] == [
        ("alpha", True, True),
        ("gone", False, False),
    ]
    # 未采集过时 health 为 unknown，且字段齐全，前端不用判空
    assert rows[0]["health"]["status"] == "unknown"
    assert rows[0]["last_insert_at"] is None
    db.close()


@pytest.fixture(autouse=True)
def _clean_source_health():
    news_source_health.reset()
    yield
    news_source_health.reset()


def test_source_health_alerts_on_consecutive_empty_then_recovers():
    """连续 3 轮抓 0 条要告警，且按 10 轮复报；恢复时补一条 info。"""
    assert news_source_health.record("cls", ok=True, fetched=0, kept=0) is None
    assert news_source_health.record("cls", ok=True, fetched=0, kept=0) is None
    level, message = news_source_health.record("cls", ok=True, fetched=0, kept=0)
    assert level == "warning" and "连续 3 轮抓取 0 条" in message

    # 第 4 轮不刷屏
    assert news_source_health.record("cls", ok=True, fetched=0, kept=0) is None

    level, message = news_source_health.record("cls", ok=True, fetched=12, kept=8)
    assert level == "info" and "恢复" in message
    assert news_source_health.snapshot()["cls"]["status"] == "ok"


def test_source_health_marks_failing_after_repeated_errors():
    assert news_source_health.record("ths", ok=False, fetched=0, kept=0, error="timeout") is None
    level, message = news_source_health.record("ths", ok=False, fetched=0, kept=0, error="timeout")
    assert level == "warning" and "连续 2 轮抓取失败" in message
    state = news_source_health.snapshot()["ths"]
    assert state["status"] == "failing" and state["last_error"] == "timeout"


def test_source_health_alerts_on_stale_feed_and_recovers():
    """抓取正常但内容很旧（中位发布滞后超 3h）要在第 2 轮告警，恢复后回到 ok。"""
    news_source_health.reset()
    assert news_source_health.record(
        "stock_star", ok=True, fetched=10, kept=10, lag_seconds=5 * 3600
    ) is None
    assert news_source_health.snapshot()["stock_star"]["status"] == "ok"
    level, message = news_source_health.record(
        "stock_star", ok=True, fetched=10, kept=10, lag_seconds=5 * 3600
    )
    assert level == "warning" and "滞后" in message
    state = news_source_health.snapshot()["stock_star"]
    assert state["status"] == "stale" and state["last_lag_sec"] == 5 * 3600
    news_source_health.record("stock_star", ok=True, fetched=10, kept=10, lag_seconds=600)
    assert news_source_health.snapshot()["stock_star"]["status"] == "ok"


def test_stock_star_uses_shorter_freshness_window():
    """证券之星列表页回填旧稿：单源窗口收紧到 12h，其余源保持 24h 安全网。"""
    assert NEWS_SOURCE_SPECS["stock_star"].max_age_hours == 12
    assert NEWS_SOURCE_SPECS["cls"].max_age_hours == 24


def test_source_health_lag_not_counted_outside_trading_session():
    """非交易日时段：滞后只记录展示值，不累计告警、不告警。"""
    news_source_health.reset()
    for _ in range(4):
        assert news_source_health.record(
            "stock_star", ok=True, fetched=10, kept=10,
            lag_seconds=5 * 3600, lag_counted=False,
        ) is None
    state = news_source_health.snapshot()["stock_star"]
    assert state["status"] == "ok"
    assert state["consecutive_stale"] == 0
    assert state["last_lag_sec"] == 5 * 3600
    # 回到交易时段：从 0 开始累计，不会因休市的滞后直接告警
    assert news_source_health.record(
        "stock_star", ok=True, fetched=10, kept=10, lag_seconds=5 * 3600
    ) is None
    assert news_source_health.snapshot()["stock_star"]["consecutive_stale"] == 1


def test_trading_session_gate(monkeypatch):
    """交易日闸门：盘中/午休统计滞后，休市/夜间不统计；日历不可用时放行。"""
    from src.modules.market import news_sources
    from src.platform.scheduling import trading_calendar

    monkeypatch.setattr(trading_calendar, "market_status", lambda market: "trading")
    assert news_sources._is_trading_session_now() is True
    monkeypatch.setattr(trading_calendar, "market_status", lambda market: "break")
    assert news_sources._is_trading_session_now() is True
    for status in ("closed", "pre_market", "after_hours", "unknown"):
        monkeypatch.setattr(trading_calendar, "market_status", lambda m, s=status: s)
        assert news_sources._is_trading_session_now() is False

    def boom(market):
        raise RuntimeError("日历不可用")

    monkeypatch.setattr(trading_calendar, "market_status", boom)
    assert news_sources._is_trading_session_now() is True


def test_collect_records_failure_instead_of_swallowing_it():
    """适配器抛异常时仍然返回 []（不影响其它源），但健康度要留下证据。"""

    def _boom(dedup, config):
        raise RuntimeError("upstream changed signature")

    spec = NewsSourceSpec(key="boom", label="boom", description="", config={}, fetch=_boom)
    assert spec.collect(None) == []
    assert spec.collect(None) == []
    state = news_source_health.snapshot()["boom"]
    assert state["status"] == "failing"
    assert "upstream changed signature" in state["last_error"]


def test_source_summary_reports_health_and_last_insert_at():
    db = _factory()()
    _add(db, "alpha", priority=1)
    db.add(
        MarketNews(
            digest="alpha 新闻",
            raw_text="alpha 新闻",
            title_key="alpha 新闻",
            news_md5="alpha-md5",
            sources="alpha",
            news_time=datetime(2026, 11, 6, 10, 0, tzinfo=timezone.utc),
            created_at=datetime(2026, 11, 6, 10, 1, tzinfo=timezone.utc),
            analyzed=1,
        )
    )
    db.commit()
    news_source_health.record("alpha", ok=True, fetched=20, kept=12)
    news_source_health.record_inserted("alpha", 5)

    row = source_summary(db)[0]
    assert row["health"]["status"] == "ok"
    assert row["health"]["last_fetched"] == 20
    assert row["health"]["last_inserted"] == 5
    assert row["last_insert_at"].startswith("2026-11-06T10:01")
    db.close()


def _ingest_factory():
    engine = create_engine("sqlite://")
    for model in (DataSource, MarketNews, MarketNewsDiscard, NewsDigest):
        model.__table__.create(engine)
    return sessionmaker(bind=engine)


def test_priority_decides_which_source_keeps_a_duplicate_event(monkeypatch):
    """同一条事件被两个源报到：priority 靠前的源入库，后到的被同轮判重跳过。

    这就是「顺序可调」的实际意义 —— 排在最前的源等于默认代表来源。
    """
    from src.modules.market import news_sources
    from src.modules.market.news_ingest import (
        ingest_news_sources,
        invalidate_dedup_index,
    )

    def _item(text: str, md5: str, source: str) -> dict:
        return {
            "digest": text,
            "news_time": datetime.now(timezone.utc) - timedelta(minutes=5),
            "news_md5": md5,
            "url": "",
            "sources": source,
        }

    def _make(key: str, text: str, md5: str) -> NewsSourceSpec:
        return NewsSourceSpec(
            key=key,
            label=key,
            description="",
            config={},
            fetch=lambda dedup, cfg, _t=text, _m=md5, _k=key: [_item(_t, _m, _k)],
        )

    monkeypatch.setitem(news_sources.NEWS_SOURCE_SPECS, "cls", _make("cls", "宁德时代业绩预增超预期", "a" * 32))
    monkeypatch.setitem(
        news_sources.NEWS_SOURCE_SPECS, "sina", _make("sina", "宁德时代业绩预增超预期。盘中快讯", "b" * 32)
    )

    db = _ingest_factory()()
    invalidate_dedup_index(db)
    _add(db, "sina", priority=0)  # 新浪排在最前 → 由它做代表
    _add(db, "cls", priority=5)
    db.commit()

    result = ingest_news_sources(db, parallel=False)

    assert len(result["created_ids"]) == 1
    assert result["sources"] == {"sina": 1, "cls": 0}
    assert db.query(MarketNews).one().sources == "sina"
    db.close()


# ---------------------------------------------------------------------------
# 字段归一化
# ---------------------------------------------------------------------------


def test_flash_item_keeps_only_a_share_codes():
    """新浪快讯的 symbols 混着外汇期货代码，不能当关联个股写进库。"""
    items = _flash_news_items(
        [
            _flash(
                title="某公司公告回购",
                content="某公司公告回购股份，金额 1 亿元。",
                symbols=["600000", "000001", "fx_susdinr", "hf_cl", "300750.SZ"],
            )
        ],
        source_tag="sina",
    )

    assert items[0]["relations_stocks"] == [
        {"code": "600000", "name": "600000"},
        {"code": "000001", "name": "000001"},
    ]


def test_flash_item_does_not_repeat_title_already_in_content():
    items = _flash_news_items(
        [_flash(title="央行宣布降准", content="央行宣布降准，释放长期资金约 5000 亿元。")],
        source_tag="cls",
    )

    assert items[0]["digest"] == "央行宣布降准，释放长期资金约 5000 亿元。"
    assert items[0]["raw_text"].startswith("央行宣布降准")


def test_flash_item_prepends_title_when_missing_from_content():
    items = _flash_news_items(
        [_flash(title="比亚迪：10月销量", content="10 月新能源汽车销量 49.02 万辆。")],
        source_tag="eastmoney",
    )

    assert items[0]["digest"] == "比亚迪：10月销量。10 月新能源汽车销量 49.02 万辆。"


def test_flash_item_drops_stale_and_empty_entries():
    """时间解析失败的条目会回退到 1970，绝不能当成新新闻入库。"""
    items = _flash_news_items(
        [
            _flash(title="新文", content="新文正文"),
            _flash(title="", content="", publish_time=datetime.now(timezone.utc)),
            _flash(
                title="太旧",
                content="太旧正文",
                publish_time=datetime(1970, 1, 1, tzinfo=timezone.utc),
            ),
        ],
        source_tag="cls",
    )

    assert len(items) == 1
    assert items[0]["title"] == "新文"


@pytest.fixture(autouse=True)
def _empty_stock_catalog(monkeypatch):
    """预筛测试不读真实清单缓存：公司名兜底单独用假清单验证。"""
    monkeypatch.setattr(stock_names, "_catalog_index", lambda: ({}, None))


# ---------------------------------------------------------------------------
# 相关性闸门
# ---------------------------------------------------------------------------


def test_has_market_signal_accepts_stock_mapping_or_market_words():
    assert has_market_signal({"digest": "央行宣布降准", "relations_stocks": []})
    assert has_market_signal({"digest": "某公司公告", "relations_stocks": [{"code": "600000"}]})
    assert not has_market_signal({"digest": "泽连斯基称对俄发动远程打击", "relations_stocks": []})


def test_has_market_signal_keeps_sector_policy_without_market_words():
    """纯产业政策不带「股票/公告」字样，但产业链直接对应 A 股板块，属漏采。"""
    for text in (
        "山西：坚决扛牢能源保供政治责任 全力推动煤炭有序复产、增产保供",
        "国家核安全局颁发江苏徐圩核能供热发电厂一期工程3号机组建造许可证",
        "高盛预计NAND闪存供需紧张或延续至2027年",
        "英特尔美股盘前涨超3%",
        "巴克莱将苹果目标价从245美元上调至261美元",
    ):
        assert has_market_signal({"digest": text, "relations_stocks": []}), text
    # 纯外交表态仍然丢弃：没有任何可交易映射
    assert not has_market_signal(
        {"digest": "卡塔尔外交部发言人：双方目前正在研究该提议", "relations_stocks": []}
    )


def test_has_market_signal_does_not_match_single_char_metals_in_place_names():
    """「无锡」含「锡」：单字金属名会把地名/化学品文案误判成市场信号。"""
    assert not has_market_signal(
        {"digest": "无锡市发布城市轨道交通第五期建设规划环评公示", "relations_stocks": []}
    )
    assert has_market_signal({"digest": "沪锡主力合约涨超3%", "relations_stocks": []})


def test_has_market_signal_keeps_company_mention_without_market_words(monkeypatch):
    """正文点名清单内上市公司即保留：题材词表追不上「固态电池设备」类新词。"""
    import re

    names = ("楚江新材", "杰瑞股份", "格林美", "新宝股份")
    pattern = re.compile("|".join(sorted(names, key=len, reverse=True)))
    monkeypatch.setattr(
        stock_names,
        "_catalog_index",
        lambda: ({name: "000000" for name in names}, pattern),
    )
    for text in (
        "楚江新材：子公司顶立科技固态电池等静压设备正在研发试制中",
        "【杰瑞股份：截至10月底公司股东总户数56032户，较9月底有所下降】",
        "格林美与联合国工业发展组织签署联合宣言 深化关键矿产合作",
        "新宝股份：广交会期间公司移动空调等新品类受到海外采购商关注",
    ):
        assert has_market_signal({"digest": text, "relations_stocks": []}), text
    assert not has_market_signal(
        {"digest": "泽连斯基称对俄发动远程打击", "relations_stocks": []}
    )


def test_analysis_prompt_restricts_relation_codes_to_a_share_universe():
    """港股/美股/商品代码会被 merge_stocks 剔除，提示词必须要求 A 股传导映射。"""
    from src.modules.market.news_analysis import build_analysis_prompt, build_batch_prompt
    from src.modules.market.news_analysis import NewsSnapshot

    moment = datetime.now(timezone.utc)
    single = build_analysis_prompt(news_time="", news_content="NAND涨价", known_stocks=[])
    batch = build_batch_prompt([NewsSnapshot(id=1, digest="NAND涨价", raw_text="NAND涨价", news_time=moment)])
    for prompt in (single, batch):
        assert "只能输出 A 股 6 位代码或场内基金代码" in prompt
        assert "不得输出港股" in prompt
        # 海外事件要落到 A 股传导链上，而不是原样填 ticker
        assert "传导链" in prompt
        assert "relation_level 不高于 3" in prompt


def test_collect_filters_out_non_market_items_when_market_only():
    """快讯源默认开 market_only：海外政治类不入库，否则分析量翻数倍且结论多被丢弃。"""

    def _fetch(dedup, cfg):
        return [
            {"digest": "沪市前三季度806家公司营收利润双增长", "relations_stocks": []},
            {"digest": "塞尔维亚议会选举部分投票站重新投票", "relations_stocks": []},
        ]

    strict = NewsSourceSpec(
        key="eastmoney", label="", description="", config={"market_only": True}, fetch=_fetch
    )
    assert [item["digest"][:2] for item in strict.collect(None)] == ["沪市"]

    lax = NewsSourceSpec(
        key="eastmoney", label="", description="", config={"market_only": False}, fetch=_fetch
    )
    assert len(lax.collect(None)) == 2


def test_collect_swallows_source_failure():
    def _boom(dedup, cfg):
        raise RuntimeError("上游 502")

    spec = NewsSourceSpec(key="cls", label="", description="", config={}, fetch=_boom)
    assert spec.collect(None) == []


def test_cls_requested_limit_is_clamped_to_upstream_max(monkeypatch):
    """财联社 rn>50 直接返回空列表，表现为源静默停采；调大 limit 必须被夹回 50。"""
    from marketdata import registry

    captured: dict = {}

    class _Vendor:
        def fetch(self, symbols, config):
            captured.update(config)
            return []

    vendors = dict(registry.VENDOR_CLASSES_BY_TYPE["flash_news"])
    vendors["cls"] = _Vendor
    monkeypatch.setitem(registry.VENDOR_CLASSES_BY_TYPE, "flash_news", vendors)

    assert _cls_collect(None, {"limit": 999}) == []
    assert captured["days"] == 50

    _cls_collect(None, {"limit": 30})
    assert captured["days"] == 30
