from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.modules.market.news_analysis import (
    _apply_analysis_result,
    build_analysis_prompt,
    mark_analyze_failure,
    normalize_analysis,
)
from src.modules.market.news_digest_job import (
    _select_for_prompt,
    collect_digest_items,
    digest_input_hash,
    normalize_digest_result,
)
from src.modules.market.news_store import (
    FIXED_TOPICS,
    MAX_ANALYZE_FAILS,
    apply_topic_tags,
    discard_news_row,
    enrich_existing_news,
    insert_news,
    is_weak_signal,
    latest_digest,
    latest_digest_input_hash,
    list_unanalyzed,
    news_md5,
    next_refresh_at,
    prune_discards,
    prune_market_news,
    save_digest,
    search_news,
    topic_items,
)
from src.modules.market.ths_news import normalize_ths_item
from src.platform.persistence.models import MarketNews, MarketNewsDiscard, NewsDigest

SH = ZoneInfo("Asia/Shanghai")


@pytest.fixture(autouse=True)
def _no_cross_round_linger(monkeypatch):
    """非交易时段会跨轮攒批 15-30 分钟，测试里一律关闭，避免用例挂住。"""
    from src.modules.market import news_flow_scheduler as nfs

    monkeypatch.setattr(nfs, "batch_linger_sec", lambda *a, **k: 0.0)


def _db():
    engine = create_engine("sqlite://")
    MarketNews.__table__.create(engine)
    MarketNewsDiscard.__table__.create(engine)
    NewsDigest.__table__.create(engine)
    return sessionmaker(bind=engine)()


def test_search_news_filters_digest_and_keeps_unrelated_on_all_topic():
    db = _db()
    insert_news(db, {
        "digest": "半导体设备招标扩大",
        "news_time": datetime(2026, 10, 26, 12, 0, tzinfo=SH),
        "relations_stocks": [{"code": "688981", "name": "中芯国际"}],
        "news_md5": "a" * 32,
    })
    insert_news(db, {
        "digest": "黄金上涨",
        "news_time": datetime(2026, 10, 26, 11, 0, tzinfo=SH),
        "news_md5": "b" * 32,
        "relation_level": 0,
    })
    page = search_news(db, keyword="半导体", page=1, page_size=20)
    assert page["total"] == 1
    assert page["items"][0]["digest"] == "半导体设备招标扩大"
    assert page["items"][0]["relations_stocks"] == [{"code": "688981", "name": "中芯国际"}]
    all_page = search_news(db, keyword="全部新闻", relation_level_only=False)
    assert all_page["total"] == 2


def test_search_news_matches_topic_aliases_and_tags():
    db = _db()
    insert_news(db, {
        "digest": "存储芯片板块走强",
        "news_time": datetime(2026, 10, 26, 12, 0, tzinfo=SH),
        "news_md5": "f" * 32,
    })
    insert_news(db, {
        "digest": "某公司发布三季报",
        "news_time": datetime(2026, 10, 26, 11, 0, tzinfo=SH),
        "news_md5": "g" * 32,
    })
    insert_news(db, {
        "digest": "海外宏观评论",
        "tags": ["美联储"],
        "news_time": datetime(2026, 10, 26, 10, 0, tzinfo=SH),
        "news_md5": "h" * 32,
    })
    assert search_news(db, keyword="半导体")["total"] == 1
    assert search_news(db, keyword="芯片")["total"] == 1
    assert search_news(db, keyword="业绩披露")["items"][0]["digest"] == "某公司发布三季报"
    assert search_news(db, keyword="美联储")["total"] == 1
    assert "半导体" in search_news(db, keyword="半导体")["items"][0]["tags"]


def test_next_refresh_at_follows_seven_to_twenty_three_thirty():
    assert next_refresh_at(datetime(2026, 10, 26, 10, 10, tzinfo=SH)).strftime("%H:%M") == "10:30"
    assert next_refresh_at(datetime(2026, 10, 26, 10, 40, tzinfo=SH)).strftime("%H:%M") == "11:30"
    nxt = next_refresh_at(datetime(2026, 10, 26, 23, 40, tzinfo=SH))
    assert nxt.strftime("%Y-%m-%d %H:%M") == "2026-10-27 07:30"
    assert next_refresh_at(datetime(2026, 10, 26, 3, 10, tzinfo=SH)).strftime("%H:%M") == "07:30"


def test_normalize_digest_result_keeps_only_usable_headlines():
    result = normalize_digest_result({
        "title": "新闻流速览",
        "headlines": [
            {"topic": "产业动向", "keywords": "半导体、创新药", "summary": "设备招标扩大"},
            {"topic": "", "keywords": [], "summary": ""},
        ],
        "highlights": ["国常会研究稳楼市"],
    })
    assert result["headlines"][0]["keywords"] == ["半导体", "创新药"]
    assert result["highlights"] == ["国常会研究稳楼市"]
    assert normalize_digest_result({"headlines": []}) is None


def test_normalize_ths_item_reads_stock_and_ctime():
    item = normalize_ths_item({
        "id": "99",
        "title": "汇川技术中标",
        "digest": "工业自动化订单增加",
        "ctime": 1761468000,
        "tag": "机器人,自动化",
        "url": "https://example.com/n",
        "stock": [{"code": "300124", "name": "汇川技术"}],
    })
    assert item["digest"] == "汇川技术中标。工业自动化订单增加"
    assert item["news_md5"] == news_md5("工业自动化订单增加")
    assert item["news_type"] == "news"
    assert item["relations_stocks"] == [{"code": "300124", "name": "汇川技术"}]
    assert "机器人" in item["tags"]
    assert item["url"] == "https://example.com/n"


def test_normalize_ths_item_skips_title_already_in_body():
    item = normalize_ths_item({
        "title": "央行降准",
        "digest": "央行降准0.5个百分点，释放长期资金",
        "ctime": 1761468000,
    })
    assert item["digest"] == "央行降准0.5个百分点，释放长期资金"


def test_normalize_ths_item_only_research_report_is_report():
    announcement = normalize_ths_item({
        "title": "南方泵业公告",
        "digest": "拟挂牌出售闲置资产",
        "ctime": 1761468000,
    })
    report = normalize_ths_item({
        "title": "券商研报",
        "digest": "上调某公司评级至买入",
        "ctime": 1761468000,
    })
    assert announcement["news_type"] == "news"
    assert report["news_type"] == "report"


def test_insert_news_keeps_raw_text_after_analysis():
    db = _db()
    row = insert_news(db, {
        "digest": "汇川技术中标。工业自动化订单增加",
        "news_time": datetime(2026, 10, 30, 10, 0, tzinfo=SH),
        "news_md5": "k" * 32,
    })
    assert row is not None
    assert row.raw_text == "汇川技术中标。工业自动化订单增加"
    result = normalize_analysis({
        "digest": "汇川技术获自动化大单",
        "tags": ["机器人"],
        "relation_level": 7,
        "bullish_level": 4,
        "relations_stocks": [{"code": "300124", "name": "汇川技术"}],
    }, row.digest)
    assert _apply_analysis_result(row, result) is True
    db.commit()
    db.refresh(row)
    assert row.digest == "汇川技术获自动化大单"
    assert row.raw_text == "汇川技术中标。工业自动化订单增加"
    item = search_news(db, keyword="订单增加")["items"][0]
    assert item["raw_text"] == "汇川技术中标。工业自动化订单增加"


def test_enrich_existing_news_skips_analyzed_rows():
    db = _db()
    row = insert_news(db, {
        "digest": "游戏板块持续走弱",
        "news_time": datetime(2026, 10, 30, 10, 0, tzinfo=SH),
        "news_md5": "j" * 32,
        "relations_stocks": [{"code": "002555", "name": "三七互娱"}],
    })
    assert row is not None
    row.digest = "模型改写后的板块综述"
    row.analyzed = 1
    db.commit()
    assert enrich_existing_news(db, {
        "digest": "游戏板块持续走弱",
        "relations_stocks": [
            {"code": "300315", "name": "掌趣科技"},
            {"code": "300052", "name": "中青宝"},
            {"code": "002624", "name": "完美世界"},
        ],
    }) is False
    db.refresh(row)
    assert row.relations_stocks == [{"code": "002555", "name": "三七互娱"}]


def test_normalize_ths_item_reads_stock_code_camel_case():
    item = normalize_ths_item({
        "title": "南方泵业：拟挂牌出售闲置资产",
        "digest": "南方泵业拟出售宜兴土地",
        "ctime": 1761468000,
        "stock": [{"name": "南方泵业", "stockCode": "300145", "stockMarket": "33"}],
        "url": "https://example.com/nanfang",
    })
    assert item["relations_stocks"] == [{"code": "300145", "name": "南方泵业"}]


def test_enrich_existing_news_fills_empty_stocks():
    db = _db()
    insert_news(db, {
        "digest": "南方泵业拟出售宜兴土地",
        "url": "https://example.com/nanfang",
        "news_time": datetime(2026, 10, 26, 12, 0, tzinfo=SH),
        "news_md5": "c" * 32,
    })
    assert enrich_existing_news(db, {
        "digest": "南方泵业拟出售宜兴土地",
        "url": "https://example.com/nanfang",
        "relations_stocks": [{"code": "300145", "name": "南方泵业"}],
    })
    page = search_news(db, keyword="南方泵业")
    assert page["items"][0]["relations_stocks"] == [{"code": "300145", "name": "南方泵业"}]
    assert page["items"][0]["relation_level"] == 3


def test_search_news_exposes_analysis_status():
    db = _db()
    insert_news(db, {
        "digest": "待分析宏观快讯",
        "news_time": datetime(2026, 10, 26, 12, 0, tzinfo=SH),
        "news_md5": "f" * 32,
        "analyzed": 0,
    })
    insert_news(db, {
        "digest": "已分析半导体快讯",
        "news_time": datetime(2026, 10, 26, 13, 0, tzinfo=SH),
        "news_md5": "a" * 32,
        "analyzed": 1,
        "bullish_level": 3,
        "relations_stocks": [{"code": "688981", "name": "中芯国际"}],
    })
    pending = search_news(db, keyword="待分析")["items"][0]
    done = search_news(db, keyword="已分析")["items"][0]
    assert pending["analyzed"] == 0
    assert pending["analysis_status"] == "pending"
    assert done["analyzed"] == 1
    assert done["analysis_status"] == "done"


def test_normalize_analysis_keeps_stocks_when_relation_level_missing():
    result = normalize_analysis({
        "digest": "南方泵业拟出售闲置资产",
        "tags": ["公告"],
        "relations_stocks": [{"code": "300145", "name": "南方泵业"}],
        "bullish_level": 4,
        "bullish_level_reason": "资产处置有望增厚现金",
        "relation_reason": "公告主体即为该公司",
    }, "南方泵业拟出售闲置资产")
    assert result["relations_stocks"] == [{"code": "300145", "name": "南方泵业"}]
    assert result["relation_level"] == 3
    assert result["bullish_level"] == 4
    assert "现金" in result["bullish_level_reason"]


def test_normalize_analysis_caps_fanout_and_relation():
    """板块级关联：多只股票保留完整列表、relation_level 不降级（截断只是防极端）。"""
    stocks = [
        {"code": "601398", "name": "工商银行"},
        {"code": "601288", "name": "农业银行"},
        {"code": "601939", "name": "建设银行"},
        {"code": "601988", "name": "中国银行"},
        {"code": "600036", "name": "招商银行"},
    ]
    result = normalize_analysis({
        "digest": "银行板块普涨",
        "tags": ["银行"],
        "relation_level": 8,
        "bullish_level": 5,
        "relations_stocks": stocks,
    }, "银行板块普涨")
    # 5 只 ≤ MAX_RELATIONS_STOCKS(8)，不截断、不降级
    assert len(result["relations_stocks"]) == 5
    assert result["relation_level"] == 8
    assert result["relations_stocks"][0]["code"] == "601398"


def test_normalize_analysis_backfills_named_stock_when_llm_returns_none(monkeypatch):
    """LLM 漏抽正文点名的个股时，用本地清单确定性回填，保住强信号的执行性。"""
    from src.modules.market import news_analysis

    monkeypatch.setattr(
        news_analysis,
        "backfill_stocks_from_text",
        lambda text, stocks: [{"code": "300152", "name": "*ST动力"}],
    )
    result = normalize_analysis({
        "digest": "*ST动力第七次终止上市风险提示",
        "tags": ["退市风险"],
        "relation_level": 7,
        "bullish_level": -9,
        "relations_stocks": [],
    }, "*ST动力公告，公司股票存在被终止上市的风险，这是第七次风险提示。")
    assert result["relations_stocks"] == [{"code": "300152", "name": "*ST动力"}]
    assert result["relation_level"] == 7
    assert result["bullish_level"] == -9


def test_normalize_analysis_caps_relation_without_any_stock(monkeypatch):
    """无标的却给 rel=7 = 宣称「和某只股票高度相关但说不出是哪只」。

    宏观/海外类新闻允许 rel=1（指数/传导级），但不能保留个股级关联度；
    bullish 与板块 tags 必须原样保住。
    """
    from src.modules.market import news_analysis

    monkeypatch.setattr(news_analysis, "backfill_stocks_from_text", lambda text, stocks: [])
    result = normalize_analysis({
        "digest": "谷歌据悉洽商参与美国“金穹”导弹防御计划",
        "tags": ["军工", "卫星"],
        "relation_level": 7,
        "bullish_level": 3,
        "relations_stocks": [],
        "relation_reason": "利好军工",
    }, "谷歌正与美国国防部洽谈数据安全合作，支持1850亿美元的导弹防御项目。")
    assert result["relations_stocks"] == []
    assert result["relation_level"] == 1
    assert result["bullish_level"] == 3
    assert "军工" in result["tags"]


def test_merge_known_caps_relation_without_stock():
    from src.modules.market.news_analysis import _merge_known

    result = _merge_known(
        {"digest": "x", "tags": [], "relation_level": 6, "bullish_level": -4,
         "relations_stocks": [], "relation_reason": "", "bullish_level_reason": ""},
        [],
    )
    assert result["relation_level"] == 1
    assert result["bullish_level"] == -4


def test_backfill_stocks_from_text_matches_longest_name():
    from src.modules.market.stock_names import backfill_stocks_from_text

    catalog = {"中金": "601995", "中金公司": "601995", "*ST动力": "300152", "东芯股份": "688110"}
    rows = backfill_stocks_from_text(
        "*ST动力公告退市风险，中金公司发布研报，东芯股份拟增发", [], catalog=catalog
    )
    assert rows == [
        {"code": "300152", "name": "*ST动力"},
        {"code": "601995", "name": "中金公司"},
        {"code": "688110", "name": "东芯股份"},
    ]


def test_backfill_stocks_from_text_requires_action_subject():
    """简称必须作为动作主体出现，否则会误挂背景公司/泛称。"""
    from src.modules.market.stock_names import backfill_stocks_from_text

    catalog = {"中国银行": "601988", "百分点": "875186", "甘李药业": "603087"}

    # 「中国银行间市场交易商协会发布通知」→ 中国银行只是更长机构名的前缀
    assert backfill_stocks_from_text("中国银行间市场交易商协会发布通知", [], catalog=catalog) == []
    # 「上涨 0.25 个百分点」→ 量词不是股票
    assert backfill_stocks_from_text("澳联储上调利率0.25个百分点", [], catalog=catalog) == []
    # 被投企业名单不是新闻主体
    assert backfill_stocks_from_text("启明创投募集2亿美元，投向甘李药业等企业", [], catalog=catalog) == []
    # 真正的主体仍然认得出来（含日期、括号代码填充）
    assert backfill_stocks_from_text(
        "中国银行（601988.SH）公告，拟回购股份", [], catalog=catalog
    ) == [{"code": "601988", "name": "中国银行"}]


def test_backfill_stocks_from_text_drops_ambiguous_names():
    from src.modules.market.stock_names import _build_index

    mapping, pattern = _build_index([
        {"name": "东芯股份", "symbol": "688110", "market": "CN", "asset_type": "stock"},
        {"name": "东芯股份", "symbol": "688111", "market": "CN", "asset_type": "stock"},
        {"name": "*ST动力", "symbol": "300152", "market": "CN", "asset_type": "stock"},
    ])
    assert "东芯股份" not in mapping
    assert mapping["*ST动力"] == "300152"
    assert pattern is not None


def test_backfill_stocks_from_text_keeps_existing_and_caps():
    from src.modules.market.stock_names import backfill_stocks_from_text

    existing = [{"code": "688110", "name": "东芯股份"}]
    catalog = {"*ST动力": "300152"}
    rows = backfill_stocks_from_text("东芯股份与*ST动力公告", existing, catalog=catalog)
    assert rows == [
        {"code": "688110", "name": "东芯股份"},
        {"code": "300152", "name": "*ST动力"},
    ]
    capped = backfill_stocks_from_text(
        "*ST动力公告", [{"code": f"3005{i:02d}", "name": ""} for i in range(3)], catalog=catalog
    )
    assert len(capped) == 3


def test_normalize_analysis_zeros_bullish_without_relation():
    """relation=0 + bullish 弱信号(<MIN_SIGNAL_STRENGTH) → 真中性清零。"""
    result = normalize_analysis({
        "digest": "纯国际政治快讯",
        "tags": ["政治"],
        "relation_level": 0,
        "bullish_level": 1,  # 弱信号（<MIN_SIGNAL_STRENGTH=2）
        "relations_stocks": [],
    }, "纯国际政治快讯")
    assert result["relation_level"] == 0
    assert result["bullish_level"] == 0
    assert result["relations_stocks"] == []


def test_normalize_analysis_preserves_bullish_for_macro_signal():
    """relation=0 + bullish 强信号(≥MIN_SIGNAL_STRENGTH) → 宏观级关联，保留 bullish。

    这是量化机构级修复：LLM 明确给了 bullish 但没关联个股的宏观/指数级信号
    （如"央行降准"、"黄金大涨"），不应被强制清零丢进 discard。
    """
    result = normalize_analysis({
        "digest": "央行宣布降准 0.5%，释放长期资金约 1 万亿元",
        "tags": ["货币政策"],
        "relation_level": 0,  # LLM 没关联个股（央行降准影响全市场）
        "bullish_level": 5,    # 但明确给了利多
        "relations_stocks": [],
    }, "央行宣布降准 0.5%，释放长期资金约 1 万亿元")
    # 新逻辑：relation=0 + bullish≥2 → 设 relation=1（宏观级），保留 bullish
    assert result["relation_level"] == 1
    assert result["bullish_level"] == 5
    assert result["relations_stocks"] == []


def test_apply_analysis_result_keeps_pending_when_parse_fails():
    row = MarketNews(digest="待分析", analyzed=0, relation_level=0, bullish_level=0)
    assert _apply_analysis_result(row, None) is False
    assert row.analyzed == 0


def test_apply_analysis_result_marks_analyzed_on_success():
    row = MarketNews(digest="原文", analyzed=0, relation_level=0, bullish_level=0)
    result = normalize_analysis({
        "digest": "半导体设备招标扩大",
        "tags": ["半导体"],
        "relation_level": 6,
        "bullish_level": 3,
        "bullish_level_reason": "招标扩大利好设备商",
        "relation_reason": "点名中芯国际产业链",
        "relations_stocks": [{"code": "688981", "name": "中芯国际"}],
    }, "原文")
    assert _apply_analysis_result(row, result) is True
    assert row.analyzed == 1
    assert row.digest == "半导体设备招标扩大"
    assert row.bullish_level_reason == "招标扩大利好设备商"
    assert row.relation_reason == "点名中芯国际产业链"
    assert "半导体" in (row.tags or [])


def test_build_analysis_prompt_embeds_alphlom_policy_and_known_stocks():
    prompt = build_analysis_prompt(
        news_time="2026-10-27T10:00:00+08:00",
        news_content="digest: 工业母机招标扩大",
        known_stocks=[{"code": "300124", "name": "汇川技术"}],
    )
    assert "十五五" in prompt
    assert "工业母机" in prompt
    assert "bullish_level_reason" in prompt
    assert "relation_reason" in prompt
    assert "最多 8 只" in prompt
    assert "汇川技术" in prompt
    assert "2026-10-27" in prompt
    assert "$prompt_155th" not in prompt
    assert "$news_content" not in prompt


def test_save_and_read_latest_digest():
    db = _db()
    saved = save_digest(
        db,
        headlines=[{"topic": "产业动向", "keywords": ["半导体"], "summary": "招标扩大"}],
        highlights=[],
        title="新闻流速览",
        window_start=datetime(2026, 10, 26, 9, 0, tzinfo=SH),
        window_end=datetime(2026, 10, 26, 10, 0, tzinfo=SH),
        news_count=12,
        model="glm-4",
        trigger_type="auto",
        generated_at=datetime(2026, 10, 26, 10, 30, tzinfo=SH),
    )
    latest = latest_digest(db)
    assert saved["news_count"] == 12
    assert latest["model"] == "glm-4"
    assert latest["headlines"][0]["topic"] == "产业动向"


def test_analyze_queue_stores_news_ids_and_skips_when_full():
    import asyncio
    from unittest.mock import patch

    from src.modules.market.news_flow_scheduler import NewsFlowScheduler

    async def _run():
        sched = NewsFlowScheduler()
        # 用小队列测满载跳过，避免填满 200。
        sched._analyze_queue = asyncio.Queue(maxsize=3)
        calls: list[int] = []

        async def fake_analyze(_client, news_ids, **_kwargs):
            calls.extend(int(x) for x in news_ids)
            await asyncio.sleep(0.02)
            return [int(x) for x in news_ids]

        with patch(
            "src.modules.market.news_flow_scheduler.analyze_many",
            side_effect=fake_analyze,
        ):
            worker = asyncio.create_task(sched._analyze_worker(0))
            try:
                enqueued, skipped, _preempted = sched._enqueue_news_ids(
                    [11, 12, 13, 14], log_label="test"
                )
                assert enqueued == 3
                assert skipped == 1
                # 重复 id 不占位
                enqueued2, skipped2, _ = sched._enqueue_news_ids(
                    [11, 15], log_label="dup"
                )
                assert enqueued2 == 0
                assert skipped2 >= 1
                await sched._analyze_queue.join()
                assert set(calls) == {11, 12, 13}
                assert 14 not in calls
            finally:
                worker.cancel()
                try:
                    await worker
                except asyncio.CancelledError:
                    pass

    asyncio.run(_run())


def test_apply_topic_tags_skips_full_table_without_rows():
    db = _db()
    row = insert_news(db, {
        "digest": "黄金上涨",
        "news_time": datetime(2026, 10, 26, 12, 0, tzinfo=SH),
        "news_md5": "t" * 32,
    })
    assert row is not None
    row.digest = "半导体设备招标扩大"
    db.commit()
    assert apply_topic_tags(db) == 0
    stale = db.query(MarketNews).first()
    assert "半导体" not in (stale.tags or [])
    assert apply_topic_tags(db, [stale]) == 1
    assert "半导体" in (db.query(MarketNews).first().tags or [])


def test_search_news_exposes_analysis_reasons():
    db = _db()
    row = insert_news(db, {
        "digest": "南方泵业拟出售闲置资产",
        "news_time": datetime(2026, 10, 26, 12, 0, tzinfo=SH),
        "news_md5": "r" * 32,
        "analyzed": 1,
        "bullish_level": 4,
        "relations_stocks": [{"code": "300145", "name": "南方泵业"}],
    })
    assert row is not None
    row.bullish_level_reason = "资产处置增厚现金"
    row.relation_reason = "公告主体即为该公司"
    db.commit()
    item = search_news(db, keyword="南方泵业")["items"][0]
    assert item["bullish_level_reason"] == "资产处置增厚现金"
    assert item["relation_reason"] == "公告主体即为该公司"


def test_prune_market_news_drops_old_rows():
    db = _db()
    insert_news(db, {
        "digest": "四十天前旧闻",
        "news_time": datetime.now(timezone.utc) - timedelta(days=40),
        "news_md5": "o" * 32,
    })
    insert_news(db, {
        "digest": "两小时近闻",
        "news_time": datetime.now(timezone.utc) - timedelta(hours=2),
        "news_md5": "n" * 32,
    })
    deleted = prune_market_news(db, keep_days=30)
    assert deleted == 1
    rows = db.query(MarketNews).all()
    assert len(rows) == 1
    assert rows[0].digest == "两小时近闻"


def test_news_flow_scheduler_has_no_startup_backfill():
    from src.modules.market.news_flow_scheduler import NewsFlowScheduler

    assert not hasattr(NewsFlowScheduler, "_backfill_job")


def test_select_for_prompt_prefers_analyzed_over_pending():
    items = [
        {"digest": "待分析快讯", "analyzed": 0, "relation_level": 9},
        {"digest": "已分析弱关联", "analyzed": 1, "relation_level": 1},
        {"digest": "已分析强关联", "analyzed": 1, "relation_level": 7},
    ]
    picked = _select_for_prompt(items)
    assert [item["digest"] for item in picked] == [
        "已分析强关联",
        "已分析弱关联",
        "待分析快讯",
    ]


def test_collect_digest_items_uses_analyzed_only_when_enough():
    db = _db()
    now = datetime(2026, 10, 30, 10, 0, tzinfo=timezone.utc)
    for index in range(5):
        insert_news(db, {
            "digest": f"已分析{index}",
            "news_time": now - timedelta(minutes=10 + index),
            "news_md5": str(index) * 32,
            "analyzed": 1,
            "relation_level": 3,
            "bullish_level": 2,
        })
    insert_news(db, {
        "digest": "未分析不应入池",
        "news_time": now - timedelta(minutes=5),
        "news_md5": "p" * 32,
        "analyzed": 0,
    })
    hours, items = collect_digest_items(db, now)
    assert hours == 1
    assert {item["digest"] for item in items} == {f"已分析{index}" for index in range(5)}


def test_collect_digest_items_fills_with_pending_when_analyzed_short():
    db = _db()
    now = datetime(2026, 10, 30, 10, 0, tzinfo=timezone.utc)
    insert_news(db, {
        "digest": "已分析一条",
        "news_time": now - timedelta(minutes=8),
        "news_md5": "a" * 32,
        "analyzed": 1,
        "relation_level": 3,
        "bullish_level": 2,
    })
    for index in range(4):
        insert_news(db, {
            "digest": f"待分析{index}",
            "news_time": now - timedelta(minutes=6 + index),
            "news_md5": chr(ord("b") + index) * 32,
            "analyzed": 0,
        })
    hours, items = collect_digest_items(db, now)
    assert hours == 1
    digests = {item["digest"] for item in items}
    assert "已分析一条" in digests
    assert len(items) >= 5


def test_list_unanalyzed_skips_exhausted_retries():
    db = _db()
    pending = insert_news(db, {
        "digest": "尚可重试",
        "news_time": datetime(2026, 10, 30, 10, 0, tzinfo=SH),
        "news_md5": "u" * 32,
    })
    exhausted = insert_news(db, {
        "digest": "多次失败",
        "news_time": datetime(2026, 10, 30, 9, 0, tzinfo=SH),
        "news_md5": "v" * 32,
    })
    assert pending is not None and exhausted is not None
    exhausted.analyze_fail_count = MAX_ANALYZE_FAILS
    db.commit()
    rows = list_unanalyzed(db, limit=10)
    assert [row.digest for row in rows] == ["尚可重试"]


def test_search_news_marks_exhausted_rows_as_failed():
    db = _db()
    row = insert_news(db, {
        "digest": "多次解析失败的快讯",
        "news_time": datetime(2026, 10, 30, 9, 0, tzinfo=SH),
        "news_md5": "w" * 32,
    })
    assert row is not None
    row.analyze_fail_count = MAX_ANALYZE_FAILS
    db.commit()
    item = search_news(db, keyword="多次解析失败")["items"][0]
    assert item["analysis_status"] == "failed"
    assert item["analyze_fail_count"] == MAX_ANALYZE_FAILS


def _stub_track_job_run():
    from contextlib import contextmanager

    @contextmanager
    def _track(*_args, **_kwargs):
        yield {}

    return _track


def test_ingest_now_enqueues_then_enforces_cooldown():
    import asyncio
    from unittest.mock import patch

    from src.modules.market.news_flow_scheduler import NewsFlowScheduler

    async def _run():
        sched = NewsFlowScheduler()
        fake_result = {"sources": {"cls": 2}, "enabled": ["cls"], "created_ids": [101, 102]}
        with patch(
            "src.modules.market.news_flow_scheduler.ingest_news_sources",
            return_value=fake_result,
        ), patch(
            "src.modules.market.news_flow_scheduler.track_job_run",
            _stub_track_job_run(),
        ):
            first = await sched.ingest_now()
            second = await sched.ingest_now()
        assert first["status"] == "ok"
        assert first["created"] == 2
        assert first["enqueued"] == 2
        assert sched._analyze_queue.qsize() == 2
        assert second["status"] == "cooldown"
        assert second["retry_after"] > 0

    asyncio.run(_run())


def test_ingest_now_reports_busy_and_failure():
    import asyncio
    from unittest.mock import patch

    from src.modules.market.news_flow_scheduler import NewsFlowScheduler

    async def _run():
        busy = NewsFlowScheduler()
        busy._ingesting = True
        assert (await busy.ingest_now())["status"] == "busy"

        broken = NewsFlowScheduler()
        with patch(
            "src.modules.market.news_flow_scheduler.ingest_news_sources",
            side_effect=RuntimeError("源站超时"),
        ), patch(
            "src.modules.market.news_flow_scheduler.track_job_run",
            _stub_track_job_run(),
        ):
            failed = await broken.ingest_now()
        assert failed["status"] == "failed"
        assert broken._manual_ingest_until == 0.0
        assert broken._ingesting is False

    asyncio.run(_run())


def test_analyze_worker_throttles_repeated_client_failures(caplog):
    """未配置模型时每个 id 都会失败，但同类告警只打一次，避免日志表写风暴。"""
    import asyncio
    from unittest.mock import patch

    from src.modules.market.news_flow_scheduler import NewsFlowScheduler

    async def _run():
        sched = NewsFlowScheduler()
        analyzed: list[int] = []

        async def fake_analyze(_client, news_ids, **_kwargs):
            analyzed.extend(int(x) for x in news_ids)
            raise RuntimeError("Missing credentials")

        with patch(
            "src.modules.market.news_flow_scheduler._load_analysis_client",
            side_effect=RuntimeError("Missing credentials"),
        ), patch(
            "src.modules.market.news_flow_scheduler.analyze_many",
            side_effect=fake_analyze,
        ), patch(
            "src.modules.market.news_flow_scheduler.track_job_run",
            _stub_track_job_run(),
        ):
            worker = asyncio.create_task(sched._analyze_worker(0))
            try:
                sched._enqueue_news_ids([1, 2, 3], log_label="test")
                await sched._analyze_queue.join()
            finally:
                worker.cancel()
                try:
                    await worker
                except asyncio.CancelledError:
                    pass
        # 队列照常消费，不被退避卡住
        assert analyzed == [1, 2, 3]

    with caplog.at_level("WARNING"):
        asyncio.run(_run())
    client_warnings = [
        record for record in caplog.records
        if "模型客户端不可用" in record.getMessage()
    ]
    assert len(client_warnings) == 1


def test_analyze_worker_reloads_client_until_model_configured():
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import patch

    from src.modules.market.news_flow_scheduler import NewsFlowScheduler

    async def _run():
        sched = NewsFlowScheduler()
        clients = [SimpleNamespace(model=None), SimpleNamespace(model="glm-4")]
        loads: list[int] = []
        seen: list[str | None] = []

        def fake_load():
            loads.append(1)
            return clients[min(len(loads) - 1, 1)]

        async def fake_analyze(client, news_ids, **_kwargs):
            seen.append(getattr(client, "model", None))
            return [int(x) for x in news_ids]

        with patch(
            "src.modules.market.news_flow_scheduler._load_analysis_client",
            side_effect=fake_load,
        ), patch(
            "src.modules.market.news_flow_scheduler.analyze_many",
            side_effect=fake_analyze,
        ):
            worker = asyncio.create_task(sched._analyze_worker(0))
            try:
                # 逐条入队并等消费完：每次迭代一个 id，验证「模型为空时下一条重取」
                for news_id in (1, 2, 3):
                    sched._enqueue_news_ids([news_id], log_label="test")
                    await sched._analyze_queue.join()
            finally:
                worker.cancel()
                try:
                    await worker
                except asyncio.CancelledError:
                    pass
        assert seen == [None, "glm-4", "glm-4"]
        assert len(loads) == 2

    asyncio.run(_run())


def test_collect_digest_items_excludes_failed_from_pending_pool():
    db = _db()
    now = datetime(2026, 10, 30, 10, 0, tzinfo=timezone.utc)
    insert_news(db, {
        "digest": "已分析一条",
        "news_time": now - timedelta(minutes=8),
        "news_md5": "1" * 32,
        "analyzed": 1,
        "relation_level": 3,
        "bullish_level": 2,
    })
    for index in range(4):
        insert_news(db, {
            "digest": f"待分析{index}",
            "news_time": now - timedelta(minutes=6 + index),
            "news_md5": str(index + 2) * 32,
        })
    failed = insert_news(db, {
        "digest": "多次失败不应进速览",
        "news_time": now - timedelta(minutes=3),
        "news_md5": "9" * 32,
    })
    assert failed is not None
    failed.analyze_fail_count = MAX_ANALYZE_FAILS
    db.commit()
    hours, items = collect_digest_items(db, now)
    digests = {item["digest"] for item in items}
    assert hours == 1
    assert "多次失败不应进速览" not in digests
    assert len(items) == 5


def test_mark_analyze_failure_increments_until_cap():
    row = MarketNews(digest="失败样本", analyzed=0, analyze_fail_count=0)
    assert mark_analyze_failure(row) == 1
    assert mark_analyze_failure(row) == 2
    assert mark_analyze_failure(row) == 3
    assert row.analyzed == 0


def test_digest_input_hash_stable_and_changes_with_items():
    first = digest_input_hash([
        {"id": "1", "digest": "半导体招标", "analyzed": 1, "relation_level": 6, "bullish_level": 3},
    ])
    same = digest_input_hash([
        {"id": "1", "digest": "半导体招标", "analyzed": 1, "relation_level": 6, "bullish_level": 3},
    ])
    changed = digest_input_hash([
        {"id": "1", "digest": "半导体招标扩大", "analyzed": 1, "relation_level": 6, "bullish_level": 3},
    ])
    assert first == same
    assert first != changed


def test_save_digest_records_input_hash():
    db = _db()
    saved = save_digest(
        db,
        headlines=[{"topic": "产业动向", "keywords": ["半导体"], "summary": "招标扩大"}],
        highlights=[],
        title="新闻流速览",
        window_start=datetime(2026, 10, 26, 9, 30, tzinfo=SH),
        window_end=datetime(2026, 10, 26, 10, 30, tzinfo=SH),
        news_count=5,
        model="glm-4",
        trigger_type="auto",
        generated_at=datetime(2026, 10, 26, 10, 30, tzinfo=SH),
        input_hash="abc123",
    )
    assert saved["input_hash"] == "abc123"
    assert latest_digest_input_hash(db) == "abc123"


def test_topic_items_appends_frequent_recent_tags():
    db = _db()
    now = datetime.now(timezone.utc)
    insert_news(db, {
        "digest": "某公司固态电池量产",
        "tags": ["固态电池"],
        "news_time": now - timedelta(hours=2),
        "news_md5": "x" * 32,
    })
    insert_news(db, {
        "digest": "另一家固态电池产能扩张",
        "tags": ["固态电池"],
        "news_time": now - timedelta(hours=1),
        "news_md5": "y" * 32,
    })
    keys = [item["key"] for item in topic_items(db)]
    assert keys[0] == "全部新闻"
    assert "固态电池" in keys


def test_topic_items_skips_aliases_generic_and_earnings_tags():
    db = _db()
    now = datetime.now(timezone.utc)
    noisy = ["三季报", "光模块", "业绩下滑", "净利润下滑", "A股", "美股", "股价下跌", "地缘政治"]
    for index in range(2):
        insert_news(db, {
            "digest": f"综合快讯{index}",
            "tags": noisy,
            "news_time": now - timedelta(hours=index + 1),
            "news_md5": str(index) * 32,
        })
    dynamic = [item["key"] for item in topic_items(db) if item["key"] not in FIXED_TOPICS]
    assert dynamic == ["地缘政治"]


def test_search_news_hides_analyzed_without_sentiment_but_keeps_pending():
    db = _db()
    now = datetime(2026, 10, 30, 10, 0, tzinfo=SH)
    insert_news(db, {
        "digest": "中国向古巴捐赠生活物资",
        "news_time": now,
        "news_md5": "q" * 32,
        "analyzed": 1,
        "relation_level": 0,
    })
    insert_news(db, {
        "digest": "日本央行维持利率不变",
        "news_time": now - timedelta(minutes=1),
        "news_md5": "r" * 32,
        "analyzed": 1,
        "relation_level": 5,
        "bullish_level": 0,
        "relations_stocks": [{"code": "EWJ", "name": "iShares MSCI日本ETF"}],
    })
    insert_news(db, {
        "digest": "汇川技术中标30亿元电驱定点",
        "news_time": now - timedelta(minutes=2),
        "news_md5": "t" * 32,
        "analyzed": 1,
        "relation_level": 7,
        "bullish_level": 7,
        "relations_stocks": [{"code": "300124", "name": "汇川技术"}],
    })
    insert_news(db, {
        "digest": "尚未分析的外交快讯",
        "news_time": now - timedelta(minutes=3),
        "news_md5": "s" * 32,
        "analyzed": 0,
        "relation_level": 0,
    })
    page = search_news(db, keyword="全部新闻")
    digests = [item["digest"] for item in page["items"]]
    assert page["total"] == 2
    assert "中国向古巴捐赠生活物资" not in digests
    assert "日本央行维持利率不变" not in digests
    assert "汇川技术中标30亿元电驱定点" in digests
    assert "尚未分析的外交快讯" in digests
    assert db.query(MarketNews).count() == 4


def test_collect_digest_items_skips_analyzed_irrelevant():
    db = _db()
    now = datetime(2026, 10, 30, 10, 0, tzinfo=timezone.utc)
    for index in range(5):
        insert_news(db, {
            "digest": f"有关联{index}",
            "news_time": now - timedelta(minutes=10 + index),
            "news_md5": str(index) * 32,
            "analyzed": 1,
            "relation_level": 3,
            "bullish_level": 2,
        })
    insert_news(db, {
        "digest": "党建宣讲无关联",
        "news_time": now - timedelta(minutes=2),
        "news_md5": "z" * 32,
        "analyzed": 1,
        "relation_level": 0,
    })
    insert_news(db, {
        "digest": "大盘午评涨跌互现",
        "news_time": now - timedelta(minutes=3),
        "news_md5": "y" * 32,
        "analyzed": 1,
        "relation_level": 4,
        "bullish_level": 0,
    })
    _, items = collect_digest_items(db, now)
    digests = {item["digest"] for item in items}
    assert "党建宣讲无关联" not in digests
    assert "大盘午评涨跌互现" not in digests
    assert len(items) == 5


def test_analyze_row_deletes_neutral_news_and_blocks_reingest():
    import asyncio
    from unittest.mock import patch

    from src.modules.market import news_analysis

    engine = create_engine("sqlite://")
    MarketNews.__table__.create(engine)
    MarketNewsDiscard.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    db = factory()
    item = {
        "digest": "ETF两市成交额缩量",
        "url": "https://example.com/etf",
        "news_time": datetime(2026, 10, 30, 10, 0, tzinfo=SH),
        "news_md5": "e" * 32,
    }
    row = insert_news(db, item)
    assert row is not None
    news_id = row.id
    neutral = normalize_analysis({
        "digest": "ETF成交额统计，无方向",
        "tags": ["ETF"],
        "relation_level": 3,
        "bullish_level": 0,
        "relations_stocks": [{"code": "510300", "name": "沪深300ETF"}],
    }, item["digest"])

    async def fake_analyze_one(_client, _row):
        return neutral

    with patch.object(news_analysis, "SessionLocal", factory), patch.object(
        news_analysis, "analyze_one", side_effect=fake_analyze_one
    ):
        assert asyncio.run(news_analysis._analyze_row_by_id(object(), news_id)) is True

    db.expire_all()
    assert db.query(MarketNews).count() == 0
    discard = db.query(MarketNewsDiscard).one()
    assert discard.news_md5 == "e" * 32
    assert discard.url == "https://example.com/etf"
    assert insert_news(db, item) is None
    assert insert_news(db, {**item, "news_md5": "f" * 32}) is None


def test_news_title_key_matches_ths_and_stockstar_formats():
    from src.platform.persistence.news_keys import news_title_key

    ths = news_title_key("佑驾创新与腾讯云达成战略合作。双方将在智能驾驶领域合作")
    star = news_title_key("佑驾创新与腾讯云达成战略合作。（原标题：佑驾创新与腾讯云达成战略合作） 人民财讯10月30日电")
    assert ths == star == "佑驾创新与腾讯云达成战略合作"
    # 首句过短时累积后续句子：只返回空串会让这类标题党彻底退出跨来源判重
    # （实测「利好来了！北京，重磅发布！事关氢能产业」同一事件被分析了两次）。
    assert news_title_key("暴雷！新易盛三季度净利润增长") == "暴雷新易盛三季度净利润增长"
    assert news_title_key("利好来了！北京，重磅发布！事关氢能产业。") == "利好来了北京重磅发布事关氢能产业"
    # 全文都凑不出 8 字才真的没有键
    assert news_title_key("暴雷") == ""
    assert news_title_key("A股开盘：三大指数集体低开。上证指数低开1.25%") == "A股开盘三大指数集体低开"


def test_news_title_key_extends_short_lead_but_keeps_them_distinguishable():
    """累积出的键要带上区分信息，避免把同城不同政策并成一条。"""
    from src.platform.persistence.news_keys import news_title_key, titles_similar

    hydrogen = news_title_key("利好来了！北京，重磅发布！事关氢能产业。（原标题：利好来了！北京，重磅发布！事关千亿产业）")
    hydrogen2 = news_title_key("利好来了！北京，重磅发布！事关千亿产业。（原标题：利好来了！北京，重磅发布！事关千亿产业）")
    space = news_title_key("利好来了！北京，重磅发布！事关商业航天。")
    assert titles_similar(hydrogen, hydrogen2)
    assert not titles_similar(hydrogen, space)


def test_titles_similar_matches_real_duplicates_but_not_different_events():
    from src.platform.persistence.news_keys import news_title_key, titles_similar

    same_pairs = [
        ("日本央行将政策利率维持在1.25%不变，符合市场预期", "日本央行将政策利率维持在1.25%不变"),
        ("广期所多晶硅主力合约大跌6%，报34100元/吨", "广期所多晶硅主力合约大跌5%，报34460元/吨"),
        ("4只中证港股通消费主题指数ETF涨超3%", "4只国证港股通消费主题指数ETF涨超3%"),
    ]
    different_pairs = [
        ("现货白银跌超1%，现报51.38美元/盎司", "COMEX白银期货跌超1%，现报51.8美元/盎司"),
        ("广期所多晶硅主力合约大跌5%，报34460元/吨", "上期所沪锡主力合约大跌5%，报363170元/吨"),
        ("ETF开盘：交通运输ETF领涨3.10%，创业板人工智能ETF领跌", "ETF午评：酒ETF领涨3.65%，创业板人工智能ETF领跌3.2%"),
        ("期市早盘开盘，国内期货主力合约多数下跌", "股指期货早盘收盘，主力合约多数下跌"),
    ]
    for a, b in same_pairs:
        assert titles_similar(news_title_key(a), news_title_key(b)), (a, b)
    for a, b in different_pairs:
        assert not titles_similar(news_title_key(a), news_title_key(b)), (a, b)


def test_insert_news_batch_dedupes_rewritten_title_across_sources():
    """多家改写同一事件：首句完全不同，标题判重放行，正文判重必须拦住。"""
    from src.modules.market.news_store import insert_news_batch
    from src.platform.persistence.news_keys import news_title_key, titles_similar

    published = datetime(2026, 11, 1, 7, 50, tzinfo=SH)
    first = (
        "海洋王公告，公司股票在2026年10月19日至10月30日的10个交易日内收盘价涨幅偏离值"
        "累计超过100%，构成严重异常波动；同时提示公司AI+智慧照明相关业务收入规模有限。"
    )
    second = (
        "海洋王(002724.SZ)公告，股票连续10个交易日收盘价涨幅偏离值累计超100%，属严重异常"
        "波动。公司澄清AI+智慧照明相关业务收入规模有限，对整体业绩尚不构成重大影响。"
    )
    # 前提：旧逻辑（只比首句）对这两条是无能为力的
    assert not titles_similar(news_title_key(first), news_title_key(second))

    db = _db()
    created, skipped = insert_news_batch(db, [
        {"digest": first, "news_time": published, "news_md5": "a" * 32, "sources": "cls"},
        {
            "digest": second,
            "news_time": published + timedelta(minutes=5),
            "news_md5": "b" * 32,
            "url": "https://finance.eastmoney.com/x.html",
            "sources": "eastmoney",
        },
    ])

    assert len(created) == 1, "同一事件只应入库一条"
    assert len(skipped) == 1
    assert db.query(MarketNews).count() == 1


def test_news_entities_recognizes_st_prefix_codes_and_ignores_macro_text():
    """主体抽取只认高置信写法：抽错的代价是把两家公司的新闻合并掉。"""
    from src.platform.persistence.news_keys import news_entities

    samples = {
        "海洋王(002724.SZ)公告，股票连续10个交易日收盘价涨幅偏离值累计超100%": {"海洋王", "002724"},
        # ST / *ST 前缀含字母和星号，早期正则只认汉字，这两类全被漏掉
        "ST合纵11月1日公告，公司于10月30日收到证监会立案告知书": {"ST合纵"},
        "10月30日晚，*ST实达公告拟以现金收购福建省电子信息集团等7名股东持有的凯特科技股权": {"*ST实达"},
        # 句首日期 / 媒体署名要先剥掉
        "2026年11月1日，奥精医疗公告收到证监会《立案告知书》": {"奥精医疗"},
        "财联社11月1日报道，奥精医疗(688613.SH)公告因涉嫌定期报告等财务数据虚假记载被立案调查": {
            "奥精医疗",
            "688613",
        },
        "11月1日，高争民爆披露重大资产重组预案，拟以发行股份方式购买紫源铜业51%股权": {"高争民爆"},
    }
    for text, expected in samples.items():
        assert expected <= news_entities(text), (text, sorted(news_entities(text)))

    # 宏观政策/海外新闻没有明确主体，不能硬凑一个出来
    for text in (
        "央行、金融监管总局、证监会将于11月2日召开会议，研究支持资本市场工具使用",
        "证券时报获悉，11月2日央行、证监会将召集证券公司、基金公司开会",
        "韩国10月出口额同比增长93.7%达创纪录的1153亿美元",
    ):
        assert news_entities(text) == frozenset(), (text, sorted(news_entities(text)))


def test_contents_duplicate_keeps_incremental_market_snapshots():
    """同一标的的增量行情（跌幅 3%→7%、油价涨跌反转）不是重复，合并会吞掉信息。"""
    from src.platform.persistence.news_keys import content_signature, contents_duplicate

    def judge(a: str, b: str) -> bool:
        return contents_duplicate(content_signature(a), content_signature(b))

    assert not judge(
        "11月6日盘中，日经225指数跌幅扩大至7%，报56763.59点，亚太市场出现系统性急跌。",
        "北京时间11月6日凌晨，日经225指数跌幅扩大至6%，现报57328.67点，显示日本股市走弱。",
    )
    assert not judge(
        "11月6日财联社报道，布伦特原油期货盘中涨幅扩大至1%，报99.585美元/桶。",
        "11月6日布伦特原油期货跌幅扩大至1%，报97.307美元/桶，油价短线走弱。",
    )
    assert not judge(
        "日经225指数盘中跌幅扩大至4%，报58377.21点，显示亚太股市情绪明显走弱。",
        "日经225指数跌幅扩大至3%，报58850.67点，显示亚太股市情绪走弱。",
    )
    # 数值完全一致的两条仍是同一事件（应当合并）
    assert judge(
        "11月6日财联社报道，布伦特原油期货盘中涨幅扩大至1%，报99.585美元/桶，油价走强。",
        "财联社11月6日消息，布伦特原油期货盘中涨幅扩大至1%，报99.585美元/桶，油价走强。",
    )
    # 正文里的区间数字（4亿至6亿元）不能被当成矛盾
    assert judge(
        "东芯股份公告，控股股东东方恒信此前披露增持计划，拟自4亿元至6亿元首次增持公司19万股，"
        "占总股本0.0289%，增持金额1026.75万元。",
        "东芯股份(688110.SH)公告称，控股股东东方恒信按4亿至6亿元增持计划，于11月5日首次增持"
        "公司A股19万股，占总股本0.0289%，金额1026.75万元。",
    )


def test_contents_duplicate_respects_entity_boundary():
    """正文相似度必须叠加主体约束，否则「同模板不同公司」会被误合并。"""
    from src.platform.persistence.news_keys import content_signature, contents_duplicate

    def judge(a: str, b: str) -> bool:
        return contents_duplicate(content_signature(a), content_signature(b))

    # 同一事件、改写后首句完全不同 → 靠正文判定
    assert judge(
        "海洋王公告，公司股票在2026年10月19日至10月30日的10个交易日内收盘价涨幅偏离值"
        "累计超过100%，构成严重异常波动；同时提示公司AI+智慧照明相关业务收入规模有限。",
        "海洋王(002724.SZ)公告，股票连续10个交易日收盘价涨幅偏离值累计超100%，属严重异常"
        "波动。公司澄清AI+智慧照明相关业务收入规模有限，对整体业绩尚不构成重大影响。",
    )
    # 两条都是「XX公告10月销量同比下降X%」模板，相似度 0.29，但主体不同 → 必须放行
    assert not judge(
        "赛力斯公告2026年10月汽车销量27037辆，同比下降50.29%，产量同比下降52.34%，其中"
        "新能源汽车销量24921辆，同比下降51.57%，本年累计销量同比下降21.48%。",
        "上汽集团公告，2026年10月整车销量43万辆，同比下降5.28%，1-10月累计357.71万辆，"
        "同比下降1.92%；10月新能源汽车销量25.86万辆，同比增长25.12%。",
    )
    # 同一主体 + 同一事件类型：文本相似度只有 0.18 也是同一件事。
    # 「海洋王异常波动」这组四条两两相似度 0.18~0.43，单靠阈值要放到 0.18 才能抓全，
    # 而那个区间会把同公司不同类型的公告卷进来，所以用事件类型补足。
    assert judge(
        "海洋王11月1日披露股票严重异常波动公告，称AI+智慧照明业务收入规模有限，且澄清"
        "产品与核电、深海科技概念无关，表示股价已严重偏离基本面，存在回落风险。",
        "海洋王公告，公司股票在2026年10月19日至10月30日的10个交易日内收盘价涨幅偏离值"
        "累计超过100%，构成严重异常波动；同时提示公司AI+智慧照明相关业务收入规模有限。",
    )
    # 同主体但事件类型不同（回购 vs 中标），不能因为都提到公司名就合并
    assert not judge(
        "亨通光电公告称，董事长崔巍提议以不低于1亿元且不超过2亿元的自有或自筹资金回购公司股份",
        "亨通光电中标中国移动2026年光缆集采项目，中标金额约12.6亿元，占上年营收的3.1%",
    )
    # 无主体的宏观新闻：相似度 0.53 才合并，不同事件（0.01）放行
    assert judge(
        "证券时报获悉，11月2日央行、证监会将召集证券公司、基金公司开会，研究推动支持资本"
        "市场工具使用；同日央行、金融监管总局、证监会还将召集银行开会，研究优化股票回购"
        "增持再贷款政策，释放稳市场信号。",
        "券商中国报道，11月2日人民银行、证监会将召集券商、基金公司会议研究支持资本市场"
        "工具使用，同日央行、金融监管总局、证监会召集银行会议研究优化股票回购增持再贷款"
        "政策。",
    )
    assert not judge(
        "央行、金融监管总局、证监会将于11月2日召开会议，研究支持资本市场工具使用",
        "韩国10月出口额同比增长93.7%达创纪录的1153亿美元，其中半导体出口同比激增259%",
    )


def test_contents_duplicate_rejects_same_template_different_subject():
    """模板文本几乎逐字相同、但主体不同（不同公司回购、不同主题 ETF）不能合并。"""
    from src.platform.persistence.news_keys import content_signature, contents_duplicate

    def judge(a: str, b: str) -> bool:
        return contents_duplicate(content_signature(a), content_signature(b))

    # 两家不同公司的回购公告，措辞、金额、价格上限完全一样
    assert not judge(
        "埃泰克公告，拟以自有资金回购公司股份，回购金额不低于3000万元且不超过5000万元，"
        "回购价格不超过每股45元，用于员工持股计划。",
        "臻宝科技公告，拟以自有资金回购公司股份，回购金额不低于3000万元且不超过5000万元，"
        "回购价格不超过每股45元，用于员工持股计划。",
    )
    # 不同主题的 ETF 快讯：数字相同、句式相同，但主体和板块不同
    assert not judge(
        "半导体ETF盘中成交额突破12亿元，份额增长3.2亿份，反映资金持续流入芯片板块。",
        "军工ETF盘中成交额突破12亿元，份额增长3.2亿份，反映资金持续流入国防板块。",
    )
    # 同一家公司同一事件类型（回购）→ 仍应合并
    assert judge(
        "埃泰克11月6日披露回购方案，回购金额不低于3000万元且不超过5000万元。",
        "埃泰克公告，拟回购公司股份，回购金额3000万元至5000万元，用于员工持股计划。",
    )


def test_insert_news_skips_similar_title_within_window():
    db = _db()
    published = datetime(2026, 10, 30, 10, 0, tzinfo=SH)
    assert insert_news(db, {
        "digest": "日本央行将政策利率维持在1.25%不变，符合市场预期。此前一次会议加息25个基点",
        "news_time": published,
        "news_md5": "7" * 32,
        "sources": "ths",
    }) is not None
    assert insert_news(db, {
        "digest": "日本央行将政策利率维持在1.25%不变。（原标题：日本央行将政策利率维持在1.25%不变）",
        "news_time": published + timedelta(minutes=20),
        "news_md5": "8" * 32,
        "sources": "stock_star",
    }) is None
    assert insert_news(db, {
        "digest": "上期所沪锡主力合约大跌5%，报363170元/吨。",
        "news_time": published + timedelta(minutes=30),
        "news_md5": "9" * 32,
    }) is not None
    assert db.query(MarketNews).count() == 2


def test_insert_news_skips_cross_source_duplicate_title():
    db = _db()
    published = datetime(2026, 10, 30, 10, 0, tzinfo=SH)
    first = insert_news(db, {
        "digest": "佑驾创新与腾讯云达成战略合作。双方将在智能驾驶领域合作",
        "news_time": published,
        "news_md5": "1" * 32,
        "sources": "ths",
    })
    second = insert_news(db, {
        "digest": "佑驾创新与腾讯云达成战略合作。（原标题：佑驾创新与腾讯云达成战略合作） 人民财讯10月30日电",
        "news_time": published + timedelta(minutes=40),
        "news_md5": "2" * 32,
        "url": "https://stock.stockstar.com/x.shtml",
        "sources": "stock_star",
    })
    assert first is not None
    assert first.title_key == "佑驾创新与腾讯云达成战略合作"
    assert second is None
    assert db.query(MarketNews).count() == 1


def test_insert_news_keeps_daily_template_titles_a_day_apart():
    db = _db()
    today = datetime.now(SH).replace(microsecond=0)
    yesterday = insert_news(db, {
        "digest": "A股开盘：三大指数集体低开。上证指数低开1.25%",
        "news_time": today - timedelta(days=1),
        "news_md5": "3" * 32,
    })
    assert yesterday is not None
    # 昨天那条是昨天收进来的：入库时间也要拨回去，否则会被当成「今天才转载的旧文」。
    db.query(MarketNews).filter(MarketNews.id == yesterday.id).update(
        {MarketNews.created_at: today - timedelta(days=1)}
    )
    db.commit()
    assert insert_news(db, {
        "digest": "A股开盘：三大指数集体低开。上证指数低开0.40%",
        "news_time": today,
        "news_md5": "4" * 32,
    }) is not None


def test_insert_news_blocks_reprint_ingested_long_after_publication():
    """转载：隔十几小时才被另一个来源收进来，发布时间差远超窗口但仍是同一件事。"""
    db = _db()
    now = datetime.now(SH).replace(microsecond=0)
    assert insert_news(db, {
        "digest": "利好来了！北京，重磅发布！事关千亿产业。（原标题：利好来了！北京，重磅发布！事关千亿产业）",
        "news_time": now - timedelta(hours=1),
        "news_md5": "1" * 32,
    }) is not None
    # 19 小时前发布的同一件事、刚被另一来源转载进来 → 判重
    assert insert_news(db, {
        "digest": "利好来了！北京，重磅发布！事关氢能产业。（原标题：利好来了！北京，重磅发布！事关千亿产业）",
        "news_time": now - timedelta(hours=19),
        "news_md5": "2" * 32,
    }) is None
    assert db.query(MarketNews).count() == 1


def test_discarded_title_blocks_other_source_copy():
    db = _db()
    published = datetime(2026, 10, 30, 10, 0, tzinfo=SH)
    row = insert_news(db, {
        "digest": "中钢协重点企业超低排放改造后吨钢用能成本降低。数据显示",
        "news_time": published,
        "news_md5": "5" * 32,
        "sources": "ths",
    })
    assert row is not None
    row.analyzed = 1
    discard_news_row(db, row)
    db.commit()
    assert insert_news(db, {
        "digest": "中钢协重点企业超低排放改造后吨钢用能成本降低。（原标题：中钢协重点企业超低排放改造后吨钢用能成本降低）",
        "news_time": published + timedelta(hours=2),
        "news_md5": "6" * 32,
        "sources": "stock_star",
    }) is None


def test_is_weak_signal_treats_plus_minus_one_as_neutral():
    assert is_weak_signal(0) is True
    assert is_weak_signal(1) is True
    assert is_weak_signal(-1) is True
    assert is_weak_signal(None) is True
    assert is_weak_signal(2) is False
    assert is_weak_signal(-2) is False


def test_analyze_row_deletes_weak_signal_news():
    import asyncio
    from unittest.mock import patch

    from src.modules.market import news_analysis

    engine = create_engine("sqlite://")
    MarketNews.__table__.create(engine)
    MarketNewsDiscard.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    db = factory()
    row = insert_news(db, {
        "digest": "企查查显示某公司设立全资子公司",
        "news_time": datetime(2026, 10, 30, 10, 0, tzinfo=SH),
        "news_md5": "w" * 32,
    })
    assert row is not None
    news_id = row.id
    weak = normalize_analysis({
        "digest": "常规设立子公司，影响有限",
        "tags": ["对外投资"],
        "relation_level": 3,
        "bullish_level": 1,
        "relations_stocks": [{"code": "301000", "name": "长联科技"}],
    }, "企查查显示某公司设立全资子公司")

    async def fake_analyze_one(_client, _row):
        return weak

    with patch.object(news_analysis, "SessionLocal", factory), patch.object(
        news_analysis, "analyze_one", side_effect=fake_analyze_one
    ):
        assert asyncio.run(news_analysis._analyze_row_by_id(object(), news_id)) is True

    db.expire_all()
    assert db.query(MarketNews).count() == 0
    assert db.query(MarketNewsDiscard).count() == 1


def test_search_news_hides_analyzed_weak_signal():
    db = _db()
    now = datetime(2026, 10, 30, 10, 0, tzinfo=SH)
    insert_news(db, {
        "digest": "两融参与人数小幅增加",
        "news_time": now,
        "news_md5": "p" * 32,
        "analyzed": 1,
        "relation_level": 3,
        "bullish_level": 1,
    })
    insert_news(db, {
        "digest": "券商获大额定增认购",
        "news_time": now - timedelta(minutes=1),
        "news_md5": "q" * 32,
        "analyzed": 1,
        "relation_level": 6,
        "bullish_level": 2,
    })
    digests = [item["digest"] for item in search_news(db, keyword="全部新闻")["items"]]
    assert digests == ["券商获大额定增认购"]


def test_prune_discards_drops_expired_rows():
    db = _db()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    db.add_all([
        MarketNewsDiscard(news_md5="o" * 32, url="", discarded_at=now - timedelta(hours=72)),
        MarketNewsDiscard(news_md5="n" * 32, url="", discarded_at=now - timedelta(hours=1)),
    ])
    db.commit()
    assert prune_discards(db) == 1
    assert [row.news_md5 for row in db.query(MarketNewsDiscard).all()] == ["n" * 32]


def test_topic_items_ignores_tags_from_irrelevant_news():
    db = _db()
    now = datetime.now(timezone.utc)
    for index in range(2):
        insert_news(db, {
            "digest": f"无关联快讯{index}",
            "tags": ["人道主义援助"],
            "news_time": now - timedelta(hours=index + 1),
            "news_md5": chr(ord("k") + index) * 32,
            "analyzed": 1,
            "relation_level": 0,
        })
    keys = [item["key"] for item in topic_items(db)]
    assert "人道主义援助" not in keys


def _fake_catalog(monkeypatch, names: dict[str, str]) -> None:
    from src.modules.market import stock_names

    monkeypatch.setattr(stock_names, "_catalog_code_names", lambda: dict(names))
    # 清单新鲜度由文件年龄决定：测试与机器上的缓存无关，统一按「刚刷新」处理。
    monkeypatch.setattr(stock_names, "_catalog_age_seconds", lambda: 0.0)


def test_catalog_available_respects_staleness(monkeypatch):
    """清单过期 10 天后不再作为剔除依据，否则新上市股票会被误杀。"""
    from src.modules.market import stock_names

    monkeypatch.setattr(stock_names, "_catalog_code_names", lambda: {"600030": "中信证券"})
    monkeypatch.setattr(stock_names, "_catalog_age_seconds", lambda: 0.0)
    assert stock_names.catalog_available() is True

    monkeypatch.setattr(stock_names, "_catalog_age_seconds", lambda: 86400 * 11)
    assert stock_names.catalog_available() is False

    # 读取失败按可用处理：不能因为读不到年龄就把关联标的清空
    monkeypatch.setattr(stock_names, "_catalog_age_seconds", lambda: None)
    assert stock_names.catalog_available() is True

    monkeypatch.setattr(stock_names, "_catalog_code_names", lambda: {})
    assert stock_names.catalog_available() is False


def test_refresh_listener_invalidates_catalog_snapshot(monkeypatch):
    """清单刷新后必须失效 lru_cache 快照，否则进程内一直用旧清单。"""
    from src.modules.market import stock_names
    from src.platform.marketdata import stock_list

    calls = {"n": 0}

    def fake_load(*, allow_stale=False):
        calls["n"] += 1
        return [{"symbol": "600030", "name": "中信证券", "market": "CN", "asset_type": "stock"}]

    monkeypatch.setattr(stock_list, "_load_cache", fake_load)
    stock_names.invalidate_catalog()

    stock_names._catalog_code_names()
    stock_names._catalog_code_names()
    assert calls["n"] == 1  # lru_cache 生效，不重复读文件

    stock_names.invalidate_catalog()  # 即刷新成功后触发的回调
    assert stock_names._catalog_code_names() == {"600030": "中信证券"}
    assert calls["n"] == 2  # 失效后重新加载

    stock_names.invalidate_catalog()



def test_merge_stocks_drops_delisted_and_fills_official_name(monkeypatch):
    """退市股一律不挂（LLM 写退市前老名字也要拦），代码兜底名用清单补全。"""
    from src.modules.market import news_store

    _fake_catalog(monkeypatch, {"600240": "退市华业", "600030": "中信证券", "875186": "百分点"})

    merged = news_store.merge_stocks([
        {"code": "600240", "name": "华业资本"},   # LLM 用了退市前的旧名
        {"code": "600240", "name": "退市华业"},
        {"code": "600030", "name": "600030"},     # 采集层只有代码
    ])
    assert merged == [{"code": "600030", "name": "中信证券"}]


def test_prune_measure_word_stocks_only_when_all_mentions_are_metric(monkeypatch):
    from src.modules.market import stock_names

    _fake_catalog(monkeypatch, {"875186": "百分点"})
    prune = stock_names.prune_measure_word_stocks

    stock = [{"code": "875186", "name": "875186"}]
    assert prune(stock, "央行降准0.5个百分点") == []
    # 真实点名（「百分点科技」）保留
    assert prune(stock, "百分点科技公告拟回购股份") == [{"code": "875186", "name": "875186"}]
    # 混合出现只要有一次不是度量短语就保留
    assert prune(stock, "上涨2个百分点，百分点科技公告回购") == [{"code": "875186", "name": "875186"}]


def test_align_stocks_remaps_wrong_code_by_name(monkeypatch):
    """LLM 的代码来自记忆、名称来自正文：名称能唯一对上清单时以名称为准。"""
    from src.modules.market import stock_names

    monkeypatch.setattr(
        stock_names,
        "_catalog_code_names",
        lambda: {"002179": "中航光电", "600760": "中航沈飞",
                 "300571": "平治信息", "300525": "博思软件"},
    )
    monkeypatch.setattr(
        stock_names,
        "_catalog_name_index",
        lambda: {"中航沈飞": "600760", "博思软件": "300525"},
    )
    monkeypatch.setattr(stock_names, "_catalog_foreign_names", lambda: frozenset())

    aligned = stock_names.align_stocks([
        {"code": "002179", "name": "中航沈飞"},            # 中航光电的代码，挂错公司
        {"code": "300571", "name": "博思软件"},            # 平治信息的代码，挂错公司
        {"code": "600760", "name": "中航沈飞所属板块军工龙头"},  # 描述后缀
    ])

    assert aligned == [
        {"code": "600760", "name": "中航沈飞"},   # 改挂并去重
        {"code": "300525", "name": "博思软件"},
    ]


def test_align_stocks_drops_foreign_name_but_keeps_same_named_etf(monkeypatch):
    from src.modules.market import stock_names

    monkeypatch.setattr(
        stock_names,
        "_catalog_code_names",
        lambda: {"001872": "招商港口", "513130": "恒生科技ETF华泰柏瑞"},
    )
    monkeypatch.setattr(stock_names, "_catalog_name_index", lambda: {})
    # 港股的「恒生科技ETF」是 ETF，已被排除在 foreign 集合外
    monkeypatch.setattr(stock_names, "_catalog_foreign_names", lambda: frozenset({"吉利汽车"}))

    aligned = stock_names.align_stocks([
        {"code": "001872", "name": "吉利汽车"},
        {"code": "513130", "name": "恒生科技ETF"},
    ])

    assert aligned == [{"code": "513130", "name": "恒生科技ETF华泰柏瑞"}]


def test_is_tradable_code_rejects_neeq_and_accepts_920(monkeypatch):
    """43/83/87 段混编新三板：只有现行北交所 920xxx 才算可交易。"""
    from src.modules.market import news_store

    assert news_store.is_tradable_code("920169") is True
    assert news_store.is_tradable_code("830899") is False   # 新三板
    assert news_store.is_tradable_code("430542") is False   # 新三板
    assert news_store.is_tradable_code("873169") is False   # 北交所旧代码


def test_bse_alias_maps_switched_legacy_code_to_920(monkeypatch):
    """「(已切换)」旧代码按去标记后的简称映射到现行 920xxx；无对应则不改挂。"""
    from src.modules.market import stock_names

    items = (
        # 现行代码与旧代码同名：可以配对
        {"symbol": "920169", "name": "明阳科技", "market": "CN", "asset_type": "stock"},
        {"symbol": "873169", "name": "明阳科技(已切换)", "market": "CN", "asset_type": "stock"},
        # 旧代码无现行对应：不映射
        {"symbol": "830899", "name": "粤开证券(已切换)", "market": "CN", "asset_type": "stock"},
        # 不带「已切换」的 8xxxxx 是新三板，不参与配对
        {"symbol": "830978", "name": "先临三维", "market": "CN", "asset_type": "stock"},
        {"symbol": "920002", "name": "先临三维", "market": "CN", "asset_type": "stock"},
    )
    monkeypatch.setattr(stock_names, "_catalog_items", lambda: items)
    stock_names._bse_alias_map.cache_clear()
    try:
        assert stock_names.bse_alias_code("873169") == "920169"
        assert stock_names.bse_alias_code("830899") == ""
        assert stock_names.bse_alias_code("830978") == ""   # 新三板不能借同名蹭到 920
        assert stock_names.bse_alias_code("920169") == ""
    finally:
        stock_names._bse_alias_map.cache_clear()


def test_merge_stocks_remaps_bse_legacy_and_drops_neeq(monkeypatch):
    """北交所旧代码换现行 920xxx；新三板 8xxxxx 一律不挂。"""
    from src.modules.market import news_store, stock_names

    _fake_catalog(monkeypatch, {"920169": "明阳科技", "920002": "先临三维"})
    monkeypatch.setattr(stock_names, "_bse_alias_map", lambda: {"873169": "920169"})

    merged = news_store.merge_stocks([
        {"code": "873169", "name": "明阳科技"},   # 旧代码 → 920169
        {"code": "830899", "name": "粤开证券"},   # 新三板 → 丢弃
        {"code": "430542", "name": "利雅得"},     # 新三板 → 丢弃
        {"code": "920002", "name": "920002"},     # 现行代码，补官方名
    ])
    assert merged == [
        {"code": "920169", "name": "明阳科技"},
        {"code": "920002", "name": "先临三维"},
    ]


def test_merge_stocks_drops_code_absent_from_catalog(monkeypatch):
    """清单里没有的代码（场外基金/未上市/幻觉）不能挂；清单缺失时不得因此删标的。"""
    from src.modules.market import news_store

    _fake_catalog(monkeypatch, {"600030": "中信证券"})
    merged = news_store.merge_stocks([
        {"code": "000746", "name": "000746"},   # 场外基金，不在交易所清单
        {"code": "601986", "name": "601986"},   # 伪造/未上市
        {"code": "600030", "name": "中信证券"},
    ])
    assert merged == [{"code": "600030", "name": "中信证券"}]

    # 清单整体不可用时放行，避免把关联标的全部清空
    _fake_catalog(monkeypatch, {})
    assert news_store.merge_stocks([{"code": "600030", "name": "中信证券"}]) == [
        {"code": "600030", "name": "中信证券"}
    ]


def test_normalize_analysis_repoints_wrong_code(monkeypatch):
    from src.modules.market import stock_names

    monkeypatch.setattr(
        stock_names,
        "_catalog_code_names",
        lambda: {"002179": "中航光电", "600760": "中航沈飞"},
    )
    monkeypatch.setattr(stock_names, "_catalog_name_index", lambda: {"中航沈飞": "600760"})
    monkeypatch.setattr(stock_names, "_catalog_foreign_names", lambda: frozenset())
    monkeypatch.setattr(
        "src.modules.market.news_analysis.backfill_stocks_from_text",
        lambda text, stocks: stocks,
    )

    result = normalize_analysis({
        "digest": "军工板块走强，中航沈飞涨停",
        "tags": ["军工"],
        "relation_level": 6,
        "bullish_level": 5,
        "relations_stocks": [{"code": "002179", "name": "中航沈飞"}],
    }, "军工板块走强，中航沈飞涨停")

    assert result["relations_stocks"] == [{"code": "600760", "name": "中航沈飞"}]
    assert result["relation_level"] == 6

def test_normalize_analysis_drops_measure_word_stock(monkeypatch):
    """正文只有「个百分点」时，875186 不是公司；其余可交易标的与关联度保留。"""
    _fake_catalog(monkeypatch, {"875186": "百分点", "510300": "沪深300ETF"})
    monkeypatch.setattr(
        "src.modules.market.news_analysis.backfill_stocks_from_text",
        lambda text, stocks: stocks,
    )

    digest = "央行下调股票回购增持再贷款利率0.25个百分点至1%"
    result = normalize_analysis({
        "digest": digest,
        "tags": ["货币政策"],
        "relation_level": 8,
        "bullish_level": 3,
        "relations_stocks": [
            {"code": "875186", "name": "875186"},
            {"code": "510300", "name": "沪深300ETF"},
        ],
    }, digest)

    assert [item["code"] for item in result["relations_stocks"]] == ["510300"]
    assert result["relation_level"] == 8

    only_measure = normalize_analysis({
        "digest": digest,
        "tags": ["货币政策"],
        "relation_level": 8,
        "bullish_level": 3,
        "relations_stocks": [{"code": "875186", "name": "875186"}],
    }, digest)
    assert only_measure["relations_stocks"] == []
    assert only_measure["relation_level"] == 1
    assert only_measure["bullish_level"] == 3


