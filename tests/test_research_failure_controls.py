"""盘中连续失败静默与输出质量冷却的最小单测。"""

from types import SimpleNamespace


def test_intraday_failure_streak_bump_and_reset(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from src.modules.research.orchestration import service

    assert service._bump_intraday_failure_streak() == 1
    assert service._bump_intraday_failure_streak() == 2
    service._reset_intraday_failure_streak()
    assert service._bump_intraday_failure_streak() == 1


def test_failure_alert_only_at_threshold_crossing(monkeypatch):
    """连续失败只在跨过阈值的那一轮告警，持续故障不重复推送。"""
    from src.modules.research.orchestration import service

    monkeypatch.setattr(service, "INTRADAY_FAILURE_ALERT_THRESHOLD", 3)
    assert [service._should_alert_failure_streak(n) for n in (1, 2, 3, 4, 5)] == [
        False, False, True, False, False
    ]


def test_intraday_failure_brief_mentions_count_and_reason():
    from src.modules.research.orchestration import service

    agent = SimpleNamespace(display_name="盘中监测")
    research = SimpleNamespace(completion="timeout", reason="deadline exceeded")
    prepared = SimpleNamespace(securities=[object(), object()])
    zh = service._intraday_failure_brief(agent, research, prepared, "zh-CN")
    assert "盘中监测" in zh and "timeout" in zh and "deadline exceeded" in zh and "2 只" in zh
    en = service._intraday_failure_brief(agent, research, prepared, "en-US")
    assert "timeout" in en and "2 target(s)" in en


def test_gateway_reply_keeps_api_model_and_candidate_label():
    from src.modules.research.orchestration.gateway import ResearchModelGateway

    reply = SimpleNamespace(
        model="actual-model",
        usage=None,
        choices=[SimpleNamespace(finish_reason="stop", message=SimpleNamespace(content="{}", tool_calls=[]))],
    )
    out = ResearchModelGateway._reply(reply, "qa-primary")
    assert out.model == "actual-model"
    assert out.candidate_label == "qa-primary"


def test_engine_reports_quality_failure_by_candidate_label():
    from pan_investment_research.engine import InvestmentResearch

    labels = []
    engine = InvestmentResearch.__new__(InvestmentResearch)
    engine._on_quality_failure = labels.append
    engine._note_quality_failure(SimpleNamespace(candidate_label="svc/model-a", model="model-a"))
    assert labels == ["svc/model-a"]
    engine._on_quality_failure = None
    engine._note_quality_failure(SimpleNamespace(candidate_label="svc/model-a", model="model-a"))
    assert labels == ["svc/model-a"]
