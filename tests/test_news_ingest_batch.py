"""批量入库、判重索引与「按市场阶段节流采集」的回归测试。"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from src.modules.market import news_flow_scheduler, news_store
from src.modules.market.news_flow_scheduler import (
    INGEST_INTERVAL_BREAK_SEC,
    INGEST_INTERVAL_NIGHT_SEC,
    INGEST_INTERVAL_NON_TRADING_SEC,
    NewsFlowScheduler,
    ingest_min_interval_sec,
    market_phase,
)
from src.modules.market.news_ingest import (
    IngestDedupIndex,
    ingest_news_sources,
    invalidate_dedup_index,
)
from src.modules.market.news_sources import NewsSourceSpec
from src.modules.market.news_store import insert_news, insert_news_batch
from src.platform.persistence.models import MarketNews, MarketNewsDiscard, NewsDigest
from src.platform.persistence.news_keys import TitleIndex

SH = ZoneInfo("Asia/Shanghai")


def _factory():
    engine = create_engine("sqlite://")
    MarketNews.__table__.create(engine)
    MarketNewsDiscard.__table__.create(engine)
    NewsDigest.__table__.create(engine)
    return sessionmaker(bind=engine)


def _fake_plan(groups: dict[str, list[dict]]) -> list[tuple[NewsSourceSpec, dict]]:
    """构造只含指定源与条目的采集计划：入库逻辑不联网，也不依赖 data_sources 表。"""
    return [
        (
            NewsSourceSpec(
                key=key,
                label=key,
                description="",
                config={},
                # 默认参数把当轮的条目绑死，避免闭包共享循环变量。
                fetch=lambda dedup, cfg, _items=items: list(_items),
            ),
            {},
        )
        for key, items in groups.items()
    ]


def _item(
    digest: str, *, minutes_ago: int = 5, md5: str = "", url: str = "") -> dict:
    return {
        "digest": digest,
        "news_time": datetime.now(timezone.utc) - timedelta(minutes=minutes_ago),
        "news_md5": md5 or f"{abs(hash(digest)):032d}"[-32:],
        "url": url,
    }


# ---------------------------------------------------------------------------
# 批量入库：一次预取 + 一次提交，判重口径不变
# ---------------------------------------------------------------------------


def _count_commits(db) -> dict:
    counter = {"n": 0}
    original = db.commit

    def counting():
        counter["n"] += 1
        original()

    db.commit = counting
    return counter


def test_batch_insert_commits_once_and_dedupes_in_batch():
    factory = _factory()
    db = factory()
    commits = _count_commits(db)
    items = [
        _item("宁德时代业绩预增30%", md5="a" * 32),
        _item("宁德时代业绩预增30%", md5="a" * 32),  # 同批完全重复
        _item("比亚迪公告回购股份", md5="b" * 32, url="https://example.com/1"),
        _item("比亚迪公告回购股份(转载)", md5="c" * 32, url="https://example.com/1"),
        _item("央行宣布降准0.5个百分点", md5="d" * 32),
    ]
    created, skipped = insert_news_batch(db, items)

    assert len(created) == 3
    assert commits["n"] == 1
    assert len(skipped) == 2
    assert len({news_id for news_id, _ in created}) == 3
    assert db.query(MarketNews).count() == 3
    db.close()


def test_batch_insert_skips_rows_already_in_db():
    factory = _factory()
    db = factory()
    existing = insert_news(db, _item("宁德时代业绩预增", md5="e" * 32))
    assert existing is not None

    created, skipped = insert_news_batch(
        db,
        [
            _item("宁德时代业绩预增", md5="e" * 32),
            _item("央行宣布降准0.5个百分点", md5="f" * 32),
        ],
    )
    assert len(created) == 1
    assert len(skipped) == 1
    assert db.query(MarketNews).count() == 2
    db.close()


def test_batch_insert_title_window_matches_single_insert():
    """相似标题只在 ±12h 内算重复，与 insert_news 的口径一致。"""
    factory = _factory()
    db = factory()
    first = insert_news(db, _item("同花顺快讯：宁德时代业绩预增超预期", md5="1" * 32, minutes_ago=0))
    # 那条是当天早些时候收进来的：把入库时间也拨回去，否则 13h/24h 前的候选
    # 会被「转载」规则挡住（见 test_batch_insert_blocks_stale_reprint）。
    db.query(MarketNews).filter(MarketNews.id == first.id).update(
        {MarketNews.created_at: datetime.now(timezone.utc) - timedelta(days=1)}
    )
    db.commit()

    near, _ = insert_news_batch(db, [_item("宁德时代业绩预增超预期", md5="2" * 32, minutes_ago=600)])
    far, _ = insert_news_batch(db, [_item("宁德时代业绩预增超预期", md5="3" * 32, minutes_ago=13 * 60)])

    assert near == []  # 10 小时前：同一事件
    assert len(far) == 1  # 13 小时前：视为新事件
    db.close()


def test_batch_insert_blocks_stale_reprint():
    """发布时间比现在早一个窗口以上、却是刚被收进来的 → 转载，判重。"""
    factory = _factory()
    db = factory()
    insert_news(db, _item("利好来了！北京，重磅发布！事关千亿产业", md5="a" * 32, minutes_ago=30))
    created, skipped = insert_news_batch(
        db, [_item("利好来了！北京，重磅发布！事关氢能产业", md5="b" * 32, minutes_ago=19 * 60)]
    )
    assert created == []
    assert len(skipped) == 1
    assert db.query(MarketNews).count() == 1
    db.close()


# ---------------------------------------------------------------------------
# 判重索引：小时分桶后口径不变
# ---------------------------------------------------------------------------


def test_title_index_respects_half_open_window():
    index = TitleIndex(window_hours=12)
    now = datetime.now(timezone.utc)
    index.add("宁德时代业绩预增超预期", now - timedelta(hours=11))

    assert index.has_similar("宁德时代业绩预增超预期", now) is True
    assert index.has_similar("宁德时代业绩预增超预期", now + timedelta(hours=13)) is False
    assert len(index) == 1


def test_ingest_dedup_index_sees_rows_after_invalidation():
    factory = _factory()
    db = factory()
    insert_news(db, _item("央行宣布降准0.5个百分点", md5="9" * 32, url="https://example.com/9"))
    invalidate_dedup_index(db)

    index = IngestDedupIndex(db)
    assert index.has_url("https://example.com/9") is True
    # 判重口径与 insert_news 一致：同一标题同一天视为重复
    assert index.precheck("央行宣布降准0.5个百分点", datetime.now(timezone.utc)) is True
    assert index.precheck("证监会就再融资新规征求意见", datetime.now(timezone.utc)) is False
    db.close()


# ---------------------------------------------------------------------------
# 正文预判重：列表页标题 vs 已入库正文指纹（抓详情前拦截改写标题的同一事件）
# ---------------------------------------------------------------------------


def test_precheck_content_blocks_rewritten_title_same_event():
    """标题被改写、但主体与事件类型相同 → 抓详情前就拦下。"""
    factory = _factory()
    db = factory()
    insert_news(
        db,
        _item(
            "海洋王公告股票交易异常波动10个交易日涨幅偏离值累计超100%，公司称AI+智慧照明业务收入有限",
            md5="1" * 32,
            url="https://example.com/ocean",
        ),
    )
    invalidate_dedup_index(db)

    index = IngestDedupIndex(db)
    # 列表页标题是正文首句的改写：标题判重必然漏（相似度 < 0.85），正文指纹能拦。
    assert index.is_duplicate_content(
        "海洋王公告股票交易异常波动10个交易日涨幅偏离值累计超100",
        datetime.now(timezone.utc),
    ) is True
    assert index.precheck(
        "海洋王公告股票交易异常波动10个交易日涨幅偏离值累计超100",
        datetime.now(timezone.utc),
    ) is True
    db.close()


def test_precheck_content_allows_different_entity_same_template():
    """同模板不同主体（上汽 vs 赛力斯）→ 不能误合并。"""
    factory = _factory()
    db = factory()
    insert_news(db, _item("赛力斯公告10月销量同比下降20%", md5="2" * 32, url="https://example.com/sailis"))
    invalidate_dedup_index(db)

    index = IngestDedupIndex(db)
    assert index.is_duplicate_content("上汽集团公告10月销量同比下降15%", datetime.now(timezone.utc)) is False
    db.close()


def test_precheck_content_allows_same_entity_different_event():
    """同主体但事件类型不同（回购 vs 产销）→ 放行。"""
    factory = _factory()
    db = factory()
    insert_news(db, _item("比亚迪公告11月销量同比增长30%", md5="3" * 32, url="https://example.com/byd"))
    invalidate_dedup_index(db)

    index = IngestDedupIndex(db)
    assert index.is_duplicate_content("比亚迪公告回购股份进展", datetime.now(timezone.utc)) is False
    db.close()


def test_precheck_content_allows_macro_without_entity():
    """宏观/政策类认不出主体 → 一律放行（宁漏勿错）。"""
    factory = _factory()
    db = factory()
    insert_news(
        db,
        _item("央行宣布降准0.5个百分点，释放长期资金约1万亿元", md5="4" * 32, url="https://example.com/pbc"),
    )
    invalidate_dedup_index(db)

    index = IngestDedupIndex(db)
    assert index.is_duplicate_content(
        "央行宣布降准0.5个百分点，释放长期资金约1万亿元",
        datetime.now(timezone.utc),
    ) is False
    # 但标题口径仍然拦住完全同名的条目
    assert index.is_duplicate_title(
        "央行宣布降准0.5个百分点，释放长期资金约1万亿元",
        datetime.now(timezone.utc),
    ) is True
    db.close()


def test_insert_news_clamps_future_timestamp():
    """源站时间超前（时钟漂移/时区误解析）时按当前时刻入库，不霸占「最新」位。"""
    factory = _factory()
    db = factory()
    future = datetime.now(timezone.utc) + timedelta(days=2)
    item = _item("某公司公告重大合同", md5="5" * 32, url="https://example.com/future")
    item["news_time"] = future
    row = insert_news(db, item)
    assert row is not None
    # 内容照常入库，只把时间截到当前时刻（允许 5 分钟容忍）。SQLite 读出为 naive UTC。
    assert news_store._aware(row.news_time) <= datetime.now(timezone.utc) + timedelta(minutes=5)
    assert (row.digest or "").startswith("某公司公告重大合同")
    db.close()


def test_merge_stocks_backfills_name_from_later_group():
    """采集层只给 code（name 用 code 兜底），LLM 后到时补上中文名。"""
    merged = news_store.merge_stocks(
        [{"code": "603399", "name": "603399"}],
        [{"code": "603399", "name": "永杉锂业"}, {"code": "601995", "name": "中金公司"}],
    )
    assert merged == [
        {"code": "603399", "name": "永杉锂业"},
        {"code": "601995", "name": "中金公司"},
    ]


def test_merge_stocks_keeps_first_real_name():
    """双方都有中文名时保留先到的，不让后到的覆盖。"""
    merged = news_store.merge_stocks(
        [{"code": "300502", "name": "新易盛"}],
        [{"code": "300502", "name": "新易盛科技"}],
    )
    assert merged == [{"code": "300502", "name": "新易盛"}]


def test_merge_stocks_drops_non_tradable_codes():
    """美股/港股/商品合约/不存在的代码不能混进 A 股关联标的。"""
    merged = news_store.merge_stocks([
        {"code": "NVDA", "name": "英伟达"},
        {"code": "00700", "name": "腾讯控股"},
        {"code": "ag9999", "name": "白银T+D"},
        {"code": "302132", "name": ""},          # 不在任何合法代码段，属伪造
        {"code": "600030", "name": "中信证券"},
        {"code": "512880", "name": "证券ETF"},   # 场内基金是板块代理，保留
        {"code": "530000", "name": "上证50ETF天弘"},  # 沪市新增 ETF 段
    ])
    assert [x["code"] for x in merged] == ["600030", "512880", "530000"]


def test_merge_stocks_caps_at_ten():
    many = [{"code": f"3005{i:02d}", "name": ""} for i in range(12)]
    assert len(news_store.merge_stocks(many)) == 10


def test_dedup_snapshot_signature_uses_raw_text_after_digest_rewrite():
    """分析把 digest 改写成摘要后，判重仍要按原文（raw_text）判定。

    否则「已分析的旧新闻」挡不住后到的转载：同一事件会被不同来源各收一条。
    """
    factory = _factory()
    db = factory()
    raw_a = (
        "【工信部：加强智能体终端设备进网管理】工信部发布关于加强智能体终端设备进网管理的通知。"
        "其中提到，改进智能体终端进网管理。开展风险评估，完善电信设备进网检测机制，"
        "对预置智能体的终端设备开展适配验证。"
    )
    first = insert_news(
        db, {"digest": raw_a, "raw_text": raw_a, "news_time": datetime.now(timezone.utc) - timedelta(minutes=6),
             "news_md5": "a1" * 16}
    )
    assert first is not None

    # 模拟 LLM 分析完成：digest 被改写成摘要（raw_text 保留原文）
    db.query(MarketNews).filter(MarketNews.id == first.id).update(
        {MarketNews.digest: "11月6日工信部发布通知，加强智能体终端设备进网管理，要求预置智能体的"
                            "手机、平板开展适配验证。"}
    )
    db.commit()

    rewritten = {
        "digest": "【工信部：加强智能体终端设备进网管理】工信部发布关于加强智能体终端设备进网管理的通知，"
                  "要求改进智能体终端进网管理，开展风险评估，完善电信设备进网检测机制。",
        "news_time": datetime.now(timezone.utc) - timedelta(minutes=5),
        "news_md5": "b2" * 16,
        "sources": "eastmoney",
    }
    created, skipped = insert_news_batch(db, [rewritten])
    assert created == []
    assert len(skipped) == 1
    assert db.query(MarketNews).count() == 1
    db.close()


def test_migration_165_cleans_stored_relation_codes():
    """存量行里混入的港股/美股/商品代码要按当前口径清掉，合规行原样保留。"""
    from src.platform.persistence import migrations

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(
            text("CREATE TABLE market_news (id INTEGER PRIMARY KEY, relations_stocks TEXT)")
        )
        conn.execute(
            text("INSERT INTO market_news(id, relations_stocks) VALUES (:id, :stocks)"),
            [
                {
                    "id": 1,
                    "stocks": '[{"code": "600030", "name": "中信证券"}, '
                    '{"code": "512880", "name": "证券ETF"}, '
                    '{"code": "ag9999", "name": "白银T+D"}]',
                },
                {"id": 2, "stocks": '[{"code": "NVDA", "name": "英伟达"}]'},
                {"id": 3, "stocks": '[{"code": "300308", "name": "中际旭创"}]'},
                {"id": 4, "stocks": ""},
                {"id": 5, "stocks": "not-json"},
            ],
        )
        migrations._m165_clean_news_relation_codes(conn)
        rows = dict(
            conn.execute(text("SELECT id, relations_stocks FROM market_news")).all()
        )
        assert [x["code"] for x in json.loads(rows[1])] == ["600030", "512880"]
        assert rows[2] == "[]"
        assert rows[3] == '[{"code": "300308", "name": "中际旭创"}]'
        assert rows[4] == ""
        assert rows[5] == "not-json"  # 解析不了的行不破坏

        # 幂等：再跑一次不应有任何变化
        migrations._m165_clean_news_relation_codes(conn)
        assert dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all()) == rows


def test_migration_166_merges_duplicate_news():
    """存量重复清理：同一事件只留一条，被删行留审计键；模板不同公司/汇总稿不动。"""
    from src.platform.persistence import migrations

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_news ("
            "id INTEGER PRIMARY KEY, digest TEXT, raw_text TEXT, title_key VARCHAR, "
            "relation_level INTEGER, relation_reason TEXT, bullish_level INTEGER, "
            "bullish_level_reason TEXT, relations_stocks TEXT, news_time DATETIME, "
            "analyzed INTEGER, analyze_fail_count INTEGER, news_md5 VARCHAR, "
            "sources VARCHAR, url VARCHAR)"
        ))
        conn.execute(text(
            "CREATE TABLE market_news_discards ("
            "id INTEGER PRIMARY KEY, news_md5 VARCHAR UNIQUE, url VARCHAR, "
            "title_key VARCHAR, news_time DATETIME, digest TEXT, reason VARCHAR, "
            "discarded_at DATETIME)"
        ))
        rows = [
            # 同一事件、改写后标题完全不同：正文判重该合并
            {"id": 1, "md5": "a1", "sources": "cls", "stocks": '[{"code": "002724", "name": "海洋王"}]',
             "body": "海洋王公告，公司股票在2026年10月19日至10月30日的10个交易日内收盘价涨幅偏离值"
                     "累计超过100%，构成严重异常波动；同时提示公司AI+智慧照明相关业务收入规模有限。"},
            {"id": 2, "md5": "a2", "sources": "eastmoney", "stocks": "[]",
             "body": "海洋王11月1日披露股票严重异常波动公告，称AI+智慧照明业务收入规模有限，且澄清"
                     "产品与核电、深海科技概念无关，表示股价已严重偏离基本面。"},
            # 同模板不同公司：不能合并
            {"id": 3, "md5": "b1", "sources": "ths", "stocks": '[{"code": "002353", "name": "埃泰克"}]',
             "body": "埃泰克公告，拟以自有资金回购公司股份，回购金额不低于3000万元且不超过5000万元，"
                     "回购价格不超过每股45元，用于员工持股计划。"},
            {"id": 4, "md5": "b2", "sources": "stock_star", "stocks": '[{"code": "688001", "name": "臻宝科技"}]',
             "body": "臻宝科技公告，拟以自有资金回购公司股份，回购金额不低于3000万元且不超过5000万元，"
                     "回购价格不超过每股45元，用于员工持股计划。"},
            # 多公司汇总稿：既不合并也不删
            {"id": 5, "md5": "c1", "sources": "stock_star", "stocks": "[]",
             "body": "11月2日晚间多家A股公司披露股东增持计划：协创数据控股股东拟增持5亿—10亿元，"
                     "湖北能源获三峡集团拟增持4亿—8亿元，电投水电获国家电投集团增持3亿—5亿元。"},
            {"id": 6, "md5": "c2", "sources": "cls", "stocks": '[{"code": "300857", "name": "协创数据"}]',
             "body": "协创数据公告，控股股东协创智慧计划自公告披露之日起6个月内，通过集中竞价、"
                     "大宗交易等方式增持公司股份，增持金额不低于5亿元、不超过10亿元。"},
            {"id": 7, "md5": "c3", "sources": "ths", "stocks": '[{"code": "300857", "name": "协创数据"}]',
             "body": "协创数据11月2日公告，控股股东协创智慧拟自披露日起6个月内以集中竞价、大宗交易"
                     "方式增持公司股份，增持金额不低于5亿元且不超过10亿元。"},
        ]
        conn.execute(
            text(
                "INSERT INTO market_news"
                "(id, digest, raw_text, title_key, relation_level, relation_reason, bullish_level, "
                "bullish_level_reason, relations_stocks, news_time, analyzed, analyze_fail_count, "
                "news_md5, sources, url) VALUES (:id, :body, :body, '', 5, '', 5, '', :stocks, "
                "'2026-11-02 10:00:00', 1, 0, :md5, :sources, '')"
            ),
            rows,
        )
        migrations._m166_merge_duplicate_news(conn)
        left = {row[0] for row in conn.execute(text("SELECT id FROM market_news"))}
        assert left == {1, 3, 4, 5, 6}
        discards = conn.execute(text(
            "SELECT news_md5, reason FROM market_news_discards ORDER BY news_md5"
        )).all()
        assert [tuple(row) for row in discards] == [
            ("a2", "duplicate_cleanup"), ("c3", "duplicate_cleanup"),
        ]

        # 幂等：重复执行不再删除，也不再新增审计行
        migrations._m166_merge_duplicate_news(conn)
        assert {row[0] for row in conn.execute(text("SELECT id FROM market_news"))} == left
        assert conn.execute(text("SELECT COUNT(*) FROM market_news_discards")).scalar() == 2


def test_migration_167_caps_relation_without_stock():
    """无关联标的的高关联度统一压到 1；有标的的行、未分析的行不动。"""
    from src.platform.persistence import migrations

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_news (id INTEGER PRIMARY KEY, analyzed INTEGER, "
            "relation_level INTEGER, relations_stocks TEXT)"
        ))
        conn.execute(text(
            "INSERT INTO market_news(id, analyzed, relation_level, relations_stocks) VALUES "
            "(1, 1, 7, '[]'), (2, 1, 6, ''), (3, 1, 5, '[{\"code\": \"002724\"}]'), "
            "(4, 0, 7, '[]'), (5, 1, 1, '[]')"
        ))
        migrations._m167_cap_relation_without_stock(conn)
        assert dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all()) == {
            1: 1, 2: 1, 3: 5, 4: 7, 5: 1,
        }
        migrations._m167_cap_relation_without_stock(conn)
        assert dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all()) == {
            1: 1, 2: 1, 3: 5, 4: 7, 5: 1,
        }


def test_migration_168_cleans_delisted_and_measure_stocks(monkeypatch):
    """存量清洗：退市股与度量词误挂剔除，清空后已分析行关联度压到 1。"""
    from src.modules.market import stock_names
    from src.platform.persistence import migrations

    monkeypatch.setattr(
        stock_names,
        "_catalog_code_names",
        lambda: {"600240": "退市华业", "600664": "哈药股份", "875186": "百分点"},
    )

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_news (id INTEGER PRIMARY KEY, digest TEXT, raw_text TEXT, "
            "analyzed INTEGER, relation_level INTEGER, relations_stocks TEXT)"
        ))
        conn.execute(
            text(
                "INSERT INTO market_news(id, digest, raw_text, analyzed, relation_level, relations_stocks) "
                "VALUES (:id, :digest, :digest, :analyzed, :level, :stocks)"
            ),
            [
                # 退市股 + 度量词 + 正常股混在一行：只剔前两个，名字用清单补全
                {"id": 1, "digest": "QFII 三季度跑赢上证 11.82 个百分点", "analyzed": 1,
                 "level": 4,
                 "stocks": '[{"code": "875186", "name": "875186"}, '
                           '{"code": "600240", "name": "华业资本"}, '
                           '{"code": "600664", "name": "600664"}]'},
                # 只剩度量词：清空并压到 1
                {"id": 2, "digest": "下调再贷款利率 0.25 个百分点", "analyzed": 1,
                 "level": 7, "stocks": '[{"code": "875186", "name": "875186"}]'},
                # 未分析行：只清标的，不动关联度
                {"id": 3, "digest": "退市华业摘牌", "analyzed": 0,
                 "level": 3, "stocks": '[{"code": "600240", "name": "退市华业"}]'},
                # 正常股保持原样
                {"id": 4, "digest": "哈药股份翻倍", "analyzed": 1,
                 "level": 5, "stocks": '[{"code": "600664", "name": "哈药股份"}]'},
            ],
        )
        migrations._m168_clean_delisted_and_measure_stocks(conn)

        rows = dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all())
        assert json.loads(rows[1]) == [{"code": "600664", "name": "哈药股份"}]
        assert rows[2] == "[]"
        assert rows[3] == "[]"
        assert json.loads(rows[4]) == [{"code": "600664", "name": "哈药股份"}]
        levels = dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all())
        assert levels == {1: 4, 2: 1, 3: 3, 4: 5}

        # 幂等：再跑一次不应有任何变化
        migrations._m168_clean_delisted_and_measure_stocks(conn)
        assert dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all()) == rows
        assert dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all()) == levels


def test_migration_169_aligns_stock_code_names(monkeypatch):
    """存量清洗：代码属于别家公司的条目按名称改挂，港美股名直接丢弃。"""
    from src.modules.market import stock_names
    from src.platform.persistence import migrations

    monkeypatch.setattr(
        stock_names,
        "_catalog_code_names",
        lambda: {"002179": "中航光电", "600760": "中航沈飞",
                 "600664": "哈药股份", "001872": "招商港口"},
    )
    monkeypatch.setattr(stock_names, "_catalog_name_index", lambda: {"中航沈飞": "600760"})
    monkeypatch.setattr(stock_names, "_catalog_foreign_names", lambda: frozenset({"吉利汽车"}))

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_news (id INTEGER PRIMARY KEY, digest TEXT, raw_text TEXT, "
            "analyzed INTEGER, relation_level INTEGER, relations_stocks TEXT)"
        ))
        conn.execute(
            text(
                "INSERT INTO market_news(id, digest, raw_text, analyzed, relation_level, relations_stocks) "
                "VALUES (:id, :digest, :digest, :analyzed, :level, :stocks)"
            ),
            [
                # 代码错挂：中航沈飞应为 600760，不是 002179；哈药股份补官方名
                {"id": 1, "digest": "军工板块走强，中航沈飞涨停", "analyzed": 1, "level": 4,
                 "stocks": '[{"code": "002179", "name": "中航沈飞"}, '
                           '{"code": "600664", "name": "600664"}]'},
                # 港美股名称挂 A 股代码：清空并压到 1
                {"id": 2, "digest": "吉利汽车 10 月销量创新高", "analyzed": 1, "level": 7,
                 "stocks": '[{"code": "001872", "name": "吉利汽车"}]'},
                # 正常行不动
                {"id": 3, "digest": "哈药股份翻倍", "analyzed": 1, "level": 5,
                 "stocks": '[{"code": "600664", "name": "哈药股份"}]'},
            ],
        )
        migrations._m169_align_stock_code_names(conn)

        rows = dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all())
        assert json.loads(rows[1]) == [
            {"code": "600760", "name": "中航沈飞"},
            {"code": "600664", "name": "哈药股份"},
        ]
        assert rows[2] == "[]"
        assert json.loads(rows[3]) == [{"code": "600664", "name": "哈药股份"}]
        levels = dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all())
        assert levels == {1: 4, 2: 1, 3: 5}

        # 幂等
        migrations._m169_align_stock_code_names(conn)
        assert dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all()) == rows
        assert dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all()) == levels


def test_migration_170_drops_neeq_and_remaps_bse_legacy(monkeypatch):
    """存量清洗：新三板 8xxxxx 剔除，北交所旧代码改挂 920xxx，清空后关联度压到 1。"""
    from src.modules.market import stock_names
    from src.platform.persistence import migrations

    monkeypatch.setattr(
        stock_names,
        "_catalog_code_names",
        lambda: {"920169": "明阳科技", "920002": "先临三维", "600664": "哈药股份"},
    )
    monkeypatch.setattr(stock_names, "_catalog_name_index", lambda: {})
    monkeypatch.setattr(stock_names, "_catalog_foreign_names", lambda: frozenset())
    monkeypatch.setattr(stock_names, "_bse_alias_map", lambda: {"873169": "920169"})

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_news (id INTEGER PRIMARY KEY, digest TEXT, raw_text TEXT, "
            "analyzed INTEGER, relation_level INTEGER, relations_stocks TEXT)"
        ))
        conn.execute(
            text(
                "INSERT INTO market_news(id, digest, raw_text, analyzed, relation_level, relations_stocks) "
                "VALUES (:id, :digest, :digest, :analyzed, :level, :stocks)"
            ),
            [
                # 旧代码改挂 + 新三板剔除 + 正常股保留并补官方名
                {"id": 1, "digest": "明阳科技获北交所批复，粤开证券承销", "analyzed": 1, "level": 4,
                 "stocks": '[{"code": "873169", "name": "明阳科技"}, '
                           '{"code": "830899", "name": "粤开证券"}, '
                           '{"code": "600664", "name": "600664"}]'},
                # 只剩新三板：清空并压到 1
                {"id": 2, "digest": "利雅得挂牌新三板", "analyzed": 1, "level": 7,
                 "stocks": '[{"code": "430542", "name": "利雅得"}]'},
                # 未分析行：只清标的，不动关联度
                {"id": 3, "digest": "先临三维挂牌创新层", "analyzed": 0, "level": 3,
                 "stocks": '[{"code": "830978", "name": "先临三维"}]'},
                # 现行北交所代码保持原样
                {"id": 4, "digest": "先临三维获批", "analyzed": 1, "level": 5,
                 "stocks": '[{"code": "920002", "name": "先临三维"}]'},
            ],
        )
        migrations._m170_drop_neeq_stocks(conn)

        rows = dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all())
        assert json.loads(rows[1]) == [
            {"code": "920169", "name": "明阳科技"},
            {"code": "600664", "name": "哈药股份"},
        ]
        assert rows[2] == "[]"
        assert rows[3] == "[]"
        assert json.loads(rows[4]) == [{"code": "920002", "name": "先临三维"}]
        levels = dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all())
        assert levels == {1: 4, 2: 1, 3: 3, 4: 5}

        # 幂等：再跑一次不应有任何变化
        migrations._m170_drop_neeq_stocks(conn)
        assert dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all()) == rows
        assert dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all()) == levels


def test_ingest_honors_per_source_freshness_window():
    """源规格里的 12h 窗口要真的生效：13h 前的旧稿不成入库，其他源仍按 24h。"""
    factory = _factory()
    db = factory()
    plan = [
        (
            NewsSourceSpec(
                key="stock_star",
                label="stock_star",
                description="",
                config={},
                fetch=lambda dedup, cfg: [
                    _item("证券之星新稿", minutes_ago=30, md5="9" * 32),
                    _item("证券之星旧稿", minutes_ago=13 * 60, md5="8" * 32),
                ],
                max_age_hours=12,
            ),
            {},
        ),
        (
            NewsSourceSpec(
                key="cls",
                label="cls",
                description="",
                config={},
                fetch=lambda dedup, cfg: [_item("同花顺旧稿", minutes_ago=13 * 60, md5="7" * 32)],
            ),
            {},
        ),
    ]
    result = ingest_news_sources(db, parallel=False, plan=plan)
    assert result["sources"] == {"stock_star": 1, "cls": 1}
    digests = {row.digest for row in db.query(MarketNews).all()}
    assert "证券之星旧稿" not in digests
    db.close()


def test_migration_171_drops_unlisted_stocks(monkeypatch):
    """存量清洗：清单里不存在的代码剔除，官方简称补齐；清单不可用时不改数据。"""
    from src.modules.market import stock_names
    from src.platform.persistence import migrations

    monkeypatch.setattr(
        stock_names,
        "_catalog_code_names",
        lambda: {"600664": "哈药股份"},
    )
    monkeypatch.setattr(stock_names, "_catalog_name_index", lambda: {})
    monkeypatch.setattr(stock_names, "_catalog_foreign_names", lambda: frozenset())

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_news (id INTEGER PRIMARY KEY, digest TEXT, raw_text TEXT, "
            "analyzed INTEGER, relation_level INTEGER, relations_stocks TEXT)"
        ))
        conn.execute(
            text(
                "INSERT INTO market_news(id, digest, raw_text, analyzed, relation_level, relations_stocks) "
                "VALUES (:id, :digest, :digest, :analyzed, :level, :stocks)"
            ),
            [
                # 未上市/场外基金剔除，正常股补官方名
                {"id": 1, "digest": "某公司公告", "analyzed": 1, "level": 4,
                 "stocks": '[{"code": "000746", "name": "000746"}, '
                           '{"code": "601986", "name": "601986"}, '
                           '{"code": "600664", "name": "600664"}]'},
                # 只剩未上市代码：清空并压到 1
                {"id": 2, "digest": "某基金分红", "analyzed": 1, "level": 7,
                 "stocks": '[{"code": "000746", "name": "000746"}]'},
                # 正常行不动
                {"id": 3, "digest": "哈药股份翻倍", "analyzed": 1, "level": 5,
                 "stocks": '[{"code": "600664", "name": "哈药股份"}]'},
            ],
        )
        migrations._m171_drop_unlisted_stocks(conn)

        rows = dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all())
        assert json.loads(rows[1]) == [{"code": "600664", "name": "哈药股份"}]
        assert rows[2] == "[]"
        assert json.loads(rows[3]) == [{"code": "600664", "name": "哈药股份"}]
        levels = dict(conn.execute(text("SELECT id, relation_level FROM market_news")).all())
        assert levels == {1: 4, 2: 1, 3: 5}

        # 清单不可用时不得改动存量
        monkeypatch.setattr(stock_names, "_catalog_code_names", lambda: {})
        migrations._m171_drop_unlisted_stocks(conn)
        assert dict(conn.execute(text("SELECT id, relations_stocks FROM market_news")).all()) == rows


def test_migration_172_discards_retry_exhausted_rows():
    """重试耗尽的死行移入 discard 表并保留判重键；已分析与未耗尽的行不动。"""
    from src.platform.persistence import migrations

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_news (id INTEGER PRIMARY KEY, news_md5 TEXT, url TEXT, "
            "title_key TEXT, news_time TEXT, digest TEXT, analyzed INTEGER, "
            "analyze_fail_count INTEGER)"
        ))
        conn.execute(text(
            "CREATE TABLE market_news_discards (id INTEGER PRIMARY KEY, news_md5 TEXT, "
            "url TEXT, title_key TEXT, news_time TEXT, digest TEXT, reason TEXT, "
            "discarded_at TEXT)"
        ))
        conn.execute(
            text(
                "INSERT INTO market_news(id, news_md5, url, title_key, digest, analyzed, analyze_fail_count) "
                "VALUES (:id, :md5, '', '', :digest, :analyzed, :fails)"
            ),
            [
                {"id": 1, "md5": "a" * 32, "digest": "涉台政治新闻", "analyzed": 0, "fails": 3},
                {"id": 2, "md5": "b" * 32, "digest": "参数错误", "analyzed": 0, "fails": 2},
                {"id": 3, "md5": "c" * 32, "digest": "已分析", "analyzed": 1, "fails": 3},
                {"id": 4, "md5": "d" * 32, "digest": "已有判重键", "analyzed": 0, "fails": 3},
            ],
        )
        conn.execute(text(
            "INSERT INTO market_news_discards(news_md5, url, title_key, news_time, digest, reason, discarded_at) "
            "VALUES (:md5, '', '', NULL, '', 'weak_signal', CURRENT_TIMESTAMP)"
        ), [{"md5": "d" * 32}])

        migrations._m172_discard_exhausted_rows(conn)

        left = dict(conn.execute(text("SELECT id, analyzed FROM market_news")).all())
        assert left == {2: 0, 3: 1}
        reasons = dict(conn.execute(
            text("SELECT news_md5, reason FROM market_news_discards")
        ).all())
        assert reasons == {
            "a" * 32: "analyze_retry_exhausted",
            "d" * 32: "weak_signal",   # 已有记录不覆盖
        }
        # 幂等：再跑一次不再产生变化
        migrations._m172_discard_exhausted_rows(conn)
        assert dict(conn.execute(text("SELECT id, analyzed FROM market_news")).all()) == left
        assert dict(conn.execute(text("SELECT news_md5, reason FROM market_news_discards")).all()) == reasons


# ---------------------------------------------------------------------------
# 采集后入队顺序：按发布时间倒序
# ---------------------------------------------------------------------------


def test_ingest_sources_returns_ids_newest_first(monkeypatch):
    factory = _factory()
    db = factory()
    invalidate_dedup_index(db)

    plan = _fake_plan(
        {
            "ths": [_item("同花顺：某公司业绩预增", minutes_ago=30, md5="1" * 32)],
            "wallstreet": [_item("华尔街见闻：央行宣布降准", minutes_ago=5, md5="2" * 32)],
            "stock_star": [_item("证券之星：比亚迪公告回购", minutes_ago=20, md5="3" * 32)],
        }
    )

    result = ingest_news_sources(db, parallel=False, plan=plan)
    assert len(result["created_ids"]) == 3

    rows = db.query(MarketNews).all()
    order = {int(row.id): row.news_time for row in rows}
    stamps = [order[news_id] for news_id in result["created_ids"]]
    assert stamps == sorted(stamps, reverse=True), "最新的新闻必须先进分析队列"
    db.close()


def test_ingest_sources_builds_one_dedup_snapshot_for_all_sources(monkeypatch):
    """一轮采集只建一次判重快照，不再按来源各扫一遍标题窗口。"""
    factory = _factory()
    db = factory()
    invalidate_dedup_index(db)

    plan = _fake_plan(
        {
            "ths": [_item("同花顺：A公司中标大单", minutes_ago=10, md5="1" * 32)],
            "wallstreet": [_item("华尔街见闻：央行宣布降准", minutes_ago=5, md5="2" * 32)],
            "stock_star": [_item("证券之星：B公司公告回购", minutes_ago=20, md5="3" * 32)],
        }
    )

    calls = {"n": 0}
    original = news_store.load_news_dedup_snapshot

    def counting(*args, **kwargs):
        calls["n"] += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(news_store, "load_news_dedup_snapshot", counting)
    result = ingest_news_sources(db, parallel=False, plan=plan)

    assert calls["n"] == 1
    assert len(result["created_ids"]) == 3
    assert result["sources"] == {"ths": 1, "wallstreet": 1, "stock_star": 1}
    db.close()


def test_ingest_sources_dedups_across_sources_in_one_round(monkeypatch):
    """同一轮里两个来源发同一件事，后到的那个不再入库（共用快照要累积）。"""
    factory = _factory()
    db = factory()
    invalidate_dedup_index(db)

    # 入参顺序即入库顺序：ths 在前，同一事件的副本由 ths 入库，wallstreet 被跳过。
    plan = _fake_plan(
        {
            "ths": [_item("宁德时代业绩预增超预期", minutes_ago=10, md5="1" * 32)],
            "wallstreet": [_item("同花顺快讯：宁德时代业绩预增超预期", minutes_ago=12, md5="2" * 32)],
            "stockstar": [],
        }
    )

    result = ingest_news_sources(db, parallel=False, plan=plan)
    assert len(result["created_ids"]) == 1
    db.close()


# ---------------------------------------------------------------------------
# 采集节流：休市 / 午休 / 夜间降频
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "phase,minutes",
    [
        ("trading", 0),
        ("break", INGEST_INTERVAL_BREAK_SEC // 60),
        ("non_trading", INGEST_INTERVAL_NON_TRADING_SEC // 60),
        ("unknown", 0),
    ],
)
def test_ingest_min_interval_by_phase(phase, minutes):
    daytime = datetime(2026, 11, 2, 14, 0, tzinfo=SH)
    assert ingest_min_interval_sec(phase, daytime) == minutes * 60


def test_ingest_min_interval_longer_at_night():
    night = datetime(2026, 11, 2, 3, 0, tzinfo=SH)
    evening = datetime(2026, 11, 2, 20, 0, tzinfo=SH)
    assert ingest_min_interval_sec("after_hours", night) == INGEST_INTERVAL_NIGHT_SEC
    assert ingest_min_interval_sec("after_hours", evening) == 0


def test_market_phase_uses_trading_calendar():
    assert market_phase(datetime(2026, 11, 1, 14, 0, tzinfo=SH)) == "non_trading"  # 周日
    assert market_phase(datetime(2026, 11, 2, 10, 0, tzinfo=SH)) == "trading"
    assert market_phase(datetime(2026, 11, 2, 12, 0, tzinfo=SH)) == "break"


def test_ingest_job_skips_until_interval_elapsed(monkeypatch):
    scheduler = NewsFlowScheduler()
    calls: list[str] = []

    async def fake_run(*, trigger_source: str = "schedule"):
        calls.append(trigger_source)
        return {}

    monkeypatch.setattr(scheduler, "_run_ingest", fake_run)
    monkeypatch.setattr(news_flow_scheduler, "market_phase", lambda now=None: "non_trading")

    scheduler._last_ingest_at = time.monotonic()  # 刚跑过 → 休市期应跳过
    asyncio.run(scheduler._ingest_job())
    assert calls == []

    scheduler._last_ingest_at = time.monotonic() - INGEST_INTERVAL_NON_TRADING_SEC - 1
    asyncio.run(scheduler._ingest_job())
    assert calls == ["schedule"]


def test_ingest_job_runs_every_tick_while_trading(monkeypatch):
    scheduler = NewsFlowScheduler()
    calls: list[str] = []

    async def fake_run(*, trigger_source: str = "schedule"):
        calls.append(trigger_source)
        return {}

    monkeypatch.setattr(scheduler, "_run_ingest", fake_run)
    monkeypatch.setattr(news_flow_scheduler, "market_phase", lambda now=None: "trading")
    scheduler._last_ingest_at = time.monotonic()
    asyncio.run(scheduler._ingest_job())
    assert calls == ["schedule"]


# ---------------------------------------------------------------------------
# 待分析积压索引
# ---------------------------------------------------------------------------


def test_pending_index_migration_creates_index():
    from src.platform.persistence.migrations import _m155_market_news_pending_index

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE market_news (id INTEGER PRIMARY KEY, analyzed INTEGER, news_time DATETIME)"
            )
        )
        _m155_market_news_pending_index(conn)
        _m155_market_news_pending_index(conn)  # 幂等
        names = {row[1] for row in conn.execute(text("PRAGMA index_list(market_news)")).fetchall()}
    assert "ix_market_news_pending" in names


def test_after_hours_ingest_default_schedule_matches_registration():
    """页面「恢复默认」不能把盘后采集从 15 分钟退化成 1 小时。

    代码在 ``NewsFlowScheduler.start()`` 里注册的是 ``minute="*/15",
    hour="15-23,0-8"``；调度目录里的默认表达式必须与之保持一致，否则用户点一次
    「恢复默认」，盘后/夜间采集频率就掉到四分之一，公告高峰当天的新闻要等一小时。
    """
    from src.platform.scheduling.job_manager import SYSTEM_JOB_CATALOG

    spec = next(s for s in SYSTEM_JOB_CATALOG if s.job_id == "news_flow_ingest_after_hours")
    assert spec.default_schedule == "*/15 15-23,0-8 * * *"
