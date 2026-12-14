"""输出质量驱动的模型切换：空输出/不可解析 → 冷却当前模型 → 自动换池内备选。"""

import asyncio

import pytest

from src.modules.market import news_analysis
from src.platform.ai import ai_failover


@pytest.fixture(autouse=True)
def _clear_cooldown():
    ai_failover.clear_ai_failover_state()
    yield
    ai_failover.clear_ai_failover_state()


class _FakeFailoverClient:
    model = "model-a"
    used_model_label = "svc/model-a"


def test_cooldown_model_label_marks_only_target_candidate():
    ai_failover.cooldown_model_label("svc/model-a", 60)
    assert ai_failover._is_cooling("svc/model-a")
    assert not ai_failover._is_cooling("svc/model-b")
    snapshot = ai_failover.failover_cooldown_snapshot()
    assert snapshot and snapshot[0]["label"] == "svc/model-a"


def test_empty_output_cools_model_and_retries(monkeypatch):
    calls = []

    async def fake_complete(client, prompt, *, item_count=1):
        calls.append(client.used_model_label)
        return "" if len(calls) == 1 else '{"digest": "ok"}'

    monkeypatch.setattr(news_analysis, "_complete_analysis", fake_complete)
    text = asyncio.run(news_analysis._complete_with_timeout(_FakeFailoverClient(), "p"))
    assert text == '{"digest": "ok"}'
    assert len(calls) == 2
    assert ai_failover._is_cooling("svc/model-a")


def test_empty_output_without_failover_client_keeps_single_call(monkeypatch):
    class _PlainClient:
        model = "m"

    calls = []

    async def fake_complete(client, prompt, *, item_count=1):
        calls.append(1)
        return ""

    monkeypatch.setattr(news_analysis, "_complete_analysis", fake_complete)
    text = asyncio.run(news_analysis._complete_with_timeout(_PlainClient(), "p"))
    assert text == ""
    assert len(calls) == 1
