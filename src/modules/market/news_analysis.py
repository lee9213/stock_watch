"""新闻 LLM 分析：摘要、关联度、利好度、关联股票。

提示词对齐 AlphaLom `prompt_news_analysis.md` + `prompt_155th`，并保留原文已标注股票。
支持批量分析（一次调用多条，省掉重复的固定指令 token）。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from string import Template

from src.platform.persistence.database import SessionLocal
from src.platform.persistence.models import MarketNews
from src.modules.market.news_store import (
    MAX_ANALYZE_FAILS,
    MIN_SIGNAL_STRENGTH,
    attach_topic_tags,
    discard_news_row,
    is_weak_signal,
    merge_stocks,
)
from src.modules.market.stock_names import (
    align_stocks,
    backfill_stocks_from_text,
    prune_measure_word_stocks,
)

logger = logging.getLogger(__name__)

_PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"
# 关联股票上限：merge_stocks 已做去重并在 10 只封顶，这里设 8 留余量给 enrich 回填。
# 板块综述（多只股票同事件）恰恰是高价值信号——不截断、不降级 relation_level。
MAX_RELATIONS_STOCKS = 8
def _env_int_clamped(name: str, default: int, lo: int, hi: int) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return max(lo, min(hi, int(raw)))
    except ValueError:
        return default


# 分析队列 worker 数（默认 2，可通过 NEWS_ANALYZE_CONCURRENCY 调至 1..8，换极速小模型后可提高并发）。
INGEST_ANALYZE_CONCURRENCY = _env_int_clamped("NEWS_ANALYZE_CONCURRENCY", 2, 1, 8)
# 一次 LLM 调用最多分析几条新闻（默认 5 省 ~45% 固定指令 token；盘中可设 NEWS_ANALYZE_BATCH_SIZE_TRADING=3 压缩单批延迟）。
BATCH_ANALYZE_SIZE = _env_int_clamped("NEWS_ANALYZE_BATCH_SIZE", 5, 1, 10)
BATCH_ANALYZE_SIZE_TRADING = _env_int_clamped(
    "NEWS_ANALYZE_BATCH_SIZE_TRADING", BATCH_ANALYZE_SIZE, 1, 10
)
# 定时扫遗漏：只捞入库超过 CATCHUP_MIN_AGE_MINUTES 仍未分析的。
CATCHUP_ANALYZE_LIMIT = 8
CATCHUP_MIN_AGE_MINUTES = 5
# 「未配置模型」提示的打印间隔：逐条打印会在没配 AI 时刷满日志表。
MODEL_MISSING_LOG_INTERVAL_SEC = 300

# 单次分析调用自己的超时。AsyncOpenAI 默认 timeout=600s 且 max_retries=2，
# 模型侧挂起时一个 worker 能被钉住半小时，200 条队列只涨不跌；必须自己设上限。
# 整链安全上限：须大于「单候选超时 × 候选数」，否则主模型挂起时会饿死 Failover 备选。
ANALYZE_ATTEMPT_TIMEOUT_SEC = float(
    os.environ.get("NEWS_ANALYZE_ATTEMPT_TIMEOUT_SEC", "35") or 35
)
ANALYZE_TIMEOUT_SEC = max(
    90.0,
    float(os.environ.get("NEWS_ANALYZE_TIMEOUT_SEC", "120") or 120),
    ANALYZE_ATTEMPT_TIMEOUT_SEC * 4,
)
# 单条新闻结构化抽取输出基线；批量时按条数放大，避免 5 条顶满截断触发对半拆分。
NEWS_ANALYSIS_MAX_TOKENS = _env_int_clamped("NEWS_ANALYSIS_MAX_TOKENS", 2000, 256, 4096)
NEWS_ANALYSIS_TOKENS_PER_ITEM = _env_int_clamped("NEWS_ANALYSIS_TOKENS_PER_ITEM", 700, 256, 2000)


def news_analysis_max_tokens_for_batch(item_count: int) -> int:
    """按本批条数估算 completion 上限，钳制在 [MAX_TOKENS, 4096]。"""
    n = max(1, int(item_count or 1))
    return min(4096, max(NEWS_ANALYSIS_MAX_TOKENS, NEWS_ANALYSIS_TOKENS_PER_ITEM * n))
# 批量结果整体不可解析时，条数超过这个值就先对半拆再试，而不是逐条重打：
# 一次批量失败逐条重打等于把 1 次失败放大成 N 次，还会把每条的重试额度一起烧掉。
PARSE_FALLBACK_MAX_ITEMS = 2
# 输出质量故障（空输出/整体不可解析）冷却当前模型时长：让 failover 链下一跳自动换池内备选。
ANALYSIS_QUALITY_COOLDOWN_SEC = _env_int_clamped(
    "NEWS_ANALYSIS_QUALITY_COOLDOWN_SEC", 300, 30, 3600
)
# 空输出（模型返回成功但 content 为空，常见于思考耗尽 max_tokens）时的换模型重试次数。
EMPTY_OUTPUT_RETRIES = _env_int_clamped("NEWS_ANALYSIS_EMPTY_OUTPUT_RETRIES", 2, 0, 4)
# 连续 N 次「调用本身失败」（超时/连接/5xx/鉴权）就熔断，避免 4 个 worker 空打
# 同一组必挂的模型。退避 30s 起、最长 5 分钟，任何一次调用成功即清零。
BREAKER_FAIL_THRESHOLD = 3
BREAKER_MIN_BACKOFF_SEC = 30.0
BREAKER_MAX_BACKOFF_SEC = 300.0
# 账户余额不足 / 鉴权失效等不可自愈故障的长熔断时长（默认 15 分钟；切换模型后立即清零）。
BREAKER_QUOTA_BACKOFF_SEC = max(
    BREAKER_MAX_BACKOFF_SEC,
    float(os.environ.get("NEWS_ANALYZE_QUOTA_BACKOFF_SEC", "900") or 900),
)
_ACCOUNT_OR_QUOTA_ERROR_MARKERS = (
    "余额不足",
    "无可用资源包",
    "请充值",
    "额度已耗尽",
    "free trial quota",
    "insufficient_quota",
    "insufficient balance",
    "quota exceeded",
    "exceeded your current quota",
    "credit balance",
    "invalid_api_key",
    "incorrect api key",
    "authentication",
    "error code: 402",
    "'code': '1113'",
    '"code": "1113"',
    "'code': '401008'",
    '"code": "401008"',
    "'code': '401006'",
    '"code": "401006"',
    "'code': '1211'",
    '"code": "1211"',
    "service id does not exist",
    "model does not match",
    "model_not_found",
    "model does not exist",
    "模型不存在",
)
# 服务商/网关级 HTTP 400（并非某条新闻内容触发）：绝不二分重发、绝不扣新闻重试额度
_PROVIDER_OR_GATEWAY_400_MARKERS = (
    "'code': '400001'",
    '"code": "400001"',
    "rejected by an internal maas component",
    "internal maas component",
)

ANALYSIS_SYSTEM = (
    "你是资深金融分析师，擅长评估新闻对可交易标的的影响。"
    "只输出一个合法 JSON 对象，不要解释，不要 Markdown 代码块。"
)

# 批量提示词复用单条模板的规则部分（切在这一行之前），只替换输出格式与输入段。
_RULES_SPLIT_MARKER = "## 输出格式"

# 命中这些词才注入「十五五重点方向」清单（见 _policy_focus_block）。
POLICY_FOCUS_HINTS = (
    "政策",
    "规划",
    "方案",
    "意见",
    "通知",
    "部委",
    "国务院",
    "发改委",
    "工信部",
    "财政部",
    "证监会",
    "央行",
    "十五五",
    "试点",
    "补贴",
    "专项",
    "指导意见",
    "工业母机",
    "高端仪器",
    "基础软件",
    "6G",
    "具身智能",
    "氢能",
    "核聚变",
    "脑机接口",
    "生物制造",
    "低空经济",
    "人工智能",
)


def _needs_policy_focus(text: str) -> bool:
    return any(hint in (text or "") for hint in POLICY_FOCUS_HINTS)

# 输出格式说明压到最短：JSON 结构本身已经说明了字段，重复的「不要加解释」
# 「不要 Markdown 代码块」对模型没有额外约束力（_extract_json 也容错）。
# 原版 445 字里约 260 字是重复强调，固定指令占单次调用成本 82%，值得压。
BATCH_OUTPUT_SPEC = """## 输出格式
仅输出 JSON，不要 Markdown 代码块：
{"results":[{"index":1,"digest":"概要","tags":["关键词"],"relation_level":0,"bullish_level":0,"bullish_level_reason":"理由","relations_stocks":[{"code":"代码","name":"名称"}],"relation_reason":"理由"}]}
results 条数必须等于新闻条数，index 必须对应；字段齐全，判断不了给 0 与 []；各条独立判断，不合并同类事件。
"""

_model_missing_logged_at = 0.0

# 调用级熔断状态。放在模块级是刻意的：多个 worker 共享同一份计数，
# 天然形成「全局熔断」与「半开单探针」，避免冷启动或恢复瞬间并发惊群撞墙。
_breaker_until = 0.0
_fail_streak = 0
_breaker_reason = ""
_breaker_last_error = ""
_breaker_probe_in_flight = False
# 冷启动或重置熔断后尚未完成首次成功验证前为 False，此时仅放行单探针防双 worker 齐射撞余额/鉴权墙。
_breaker_verified_healthy = False


def analysis_breaker_remaining() -> float:
    """熔断剩余秒数；>0 时调用方应等待而不是继续消费队列。"""
    return max(0.0, _breaker_until - time.monotonic())


def claim_analysis_breaker_probe() -> tuple[bool, bool]:
    """检查当前是否可发起分析调用，并处理冷启动/熔断到期后的「单探针」门控。

    返回 ``(can_proceed, is_probe)``：
    - 已验证健康的正常态（未熔断且无历史熔断标记）：返回 ``(True, False)``，双 worker 满速并发；
    - 仍在熔断期内：返回 ``(False, False)``；
    - 冷启动首探或熔断刚到期（半开态）：只放行第 1 个调用方 ``(True, True)`` 做探测，
      其余并发 worker 拿到 ``(False, False)`` 继续短等，避免惊群双撞 429。
    """
    global _breaker_probe_in_flight
    if _breaker_until > 0.0 and time.monotonic() < _breaker_until:
        return False, False
    if _breaker_verified_healthy and _breaker_until <= 0.0:
        return True, False
    if _breaker_probe_in_flight:
        return False, False
    _breaker_probe_in_flight = True
    return True, True


def release_analysis_breaker_probe() -> None:
    """探针调用结束（含取消/未触发 reset 或 trip）时释放半开占位。"""
    global _breaker_probe_in_flight
    _breaker_probe_in_flight = False


def is_quota_breaker_active() -> bool:
    """是否正处于账户余额不足/鉴权失效长熔断期间（供速览等辅助任务联动跳过）。"""
    return analysis_breaker_remaining() > 0 and _breaker_reason == "quota_or_auth"


def analysis_breaker_info() -> dict:
    """返回当前分析熔断状态详情，供调度器状态接口与前端告警条展示。"""
    rem = analysis_breaker_remaining()
    return {
        "active": rem > 0,
        "remaining_sec": round(rem, 1),
        "fail_streak": int(_fail_streak),
        "reason": _breaker_reason if rem > 0 else "",
        "last_error": _breaker_last_error if rem > 0 else "",
    }


def _notify_breaker_cleared_if_needed(was_tripped: bool) -> None:
    """熔断刚解除时通知调度器立刻补扫入队（绕过 catchup 5 分钟门闩）。"""
    if not was_tripped:
        return
    try:
        from src.modules.market.news_flow_scheduler import request_breaker_recovery_flush

        request_breaker_recovery_flush()
    except Exception:
        logger.debug("通知熔断恢复补扫失败", exc_info=True)


def reset_analysis_breaker() -> None:
    """清空熔断状态（测试隔离 / 切换模型 / 手动恢复用）。"""
    global _breaker_until, _fail_streak, _breaker_reason, _breaker_last_error
    global _breaker_probe_in_flight, _breaker_verified_healthy
    was_tripped = bool(_breaker_until > 0.0 or _breaker_reason)
    _breaker_until = 0.0
    _fail_streak = 0
    _breaker_reason = ""
    _breaker_last_error = ""
    _breaker_probe_in_flight = False
    _breaker_verified_healthy = False
    _notify_breaker_cleared_if_needed(was_tripped)


def _reset_breaker() -> None:
    global _breaker_until, _fail_streak, _breaker_reason, _breaker_last_error
    global _breaker_probe_in_flight, _breaker_verified_healthy
    was_tripped = bool(_breaker_until > 0.0 or _breaker_reason)
    _breaker_verified_healthy = True
    if _fail_streak or _breaker_until or _breaker_reason or _breaker_last_error or _breaker_probe_in_flight:
        _fail_streak = 0
        _breaker_until = 0.0
        _breaker_reason = ""
        _breaker_last_error = ""
        _breaker_probe_in_flight = False
    _notify_breaker_cleared_if_needed(was_tripped)


def _is_account_or_quota_error(exc: Exception | None) -> bool:
    """是否为余额不足 / 配额耗尽 / 密钥鉴权失效等短期无法自愈的账户级故障。"""
    if exc is None:
        return False
    status = getattr(exc, "status_code", None)
    if status in (401, 402):
        return True
    msg = str(exc).lower()
    return any(marker in msg for marker in _ACCOUNT_OR_QUOTA_ERROR_MARKERS)


def _trip_breaker(exc: Exception | None = None) -> float:
    """记一次调用失败；账户/配额级故障直接进入长熔断，普通故障达阈值后指数退避。"""
    global _breaker_until, _fail_streak, _breaker_reason, _breaker_last_error
    global _breaker_probe_in_flight, _breaker_verified_healthy
    _fail_streak += 1
    _breaker_probe_in_flight = False
    _breaker_verified_healthy = False
    if exc is not None:
        _breaker_last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
    if _is_account_or_quota_error(exc):
        backoff = float(BREAKER_QUOTA_BACKOFF_SEC)
        _breaker_reason = "quota_or_auth"
        _breaker_until = time.monotonic() + backoff
        return backoff
    if _fail_streak < BREAKER_FAIL_THRESHOLD:
        return 0.0
    backoff = min(
        BREAKER_MAX_BACKOFF_SEC,
        BREAKER_MIN_BACKOFF_SEC * (2 ** (_fail_streak - BREAKER_FAIL_THRESHOLD)),
    )
    _breaker_reason = "transient"
    _breaker_until = time.monotonic() + backoff
    return backoff


def _is_item_specific_error(exc: Exception) -> bool:
    """批量调用失败是否可能由「某一条内容」引起。

    只有内容审核/长度/输入格式类 400/422 才值得逐条二分定位——换一条能过。
    超时、连接失败、5xx、鉴权失效，以及服务商配置/配额/网关内部拒单类 400
    （如 400001/401006/1113）都是整批性故障，逐条重试只会把 1 次失败放大成 N 倍，
    还会把每条新闻的 MAX_ANALYZE_FAILS 重试额度白白烧光。
    """
    try:
        from openai import BadRequestError
    except Exception:  # pragma: no cover — openai 一定装得上
        return False
    if not isinstance(exc, BadRequestError):
        return False
    if _is_account_or_quota_error(exc):
        return False
    msg = str(exc).lower()
    if any(marker in msg for marker in _PROVIDER_OR_GATEWAY_400_MARKERS):
        return False
    return True


# 模型服务商内容安全策略的拒答文案特征。命中即「这条内容本身过不了」：
# 重试不会变好，也不能把它留在库里，否则每轮补扫都要再撞一次，还会连累同批。
_CONTENT_REJECT_MARKERS = (
    "敏感", "不安全", "sensitive", "unsafe", "content policy", "content filter",
    "safety", "moderation",
)


def _is_content_rejected(exc: Exception) -> bool:
    """是否是模型侧「内容安全审核」拒绝（400/422 + 拒答文案）。"""
    if not _is_item_specific_error(exc):
        return False
    message = str(exc).lower()
    return any(marker in message for marker in _CONTENT_REJECT_MARKERS)


@lru_cache(maxsize=4)
def _render_template(policy_focus: str) -> Template:
    """按「是否注入政策清单」两个版本缓存模板。"""
    base = (_PROMPTS_DIR / "news_analysis.md").read_text(encoding="utf-8")
    policy = (_PROMPTS_DIR / "prompt_155th.md").read_text(encoding="utf-8")
    merged = base.replace("$prompt_155th", policy).replace("$policy_focus", policy_focus)
    # 模板内含 JSON 花括号示例，必须用 safe_substitute。
    return Template(merged)


@lru_cache(maxsize=4)
def _load_batch_rules(policy_focus: str = "") -> str:
    """单条模板里「输出格式」之前的规则段，直接复用，避免两套提示词漂移。"""
    base = (_PROMPTS_DIR / "news_analysis.md").read_text(encoding="utf-8")
    policy = (_PROMPTS_DIR / "prompt_155th.md").read_text(encoding="utf-8")
    rules, _, _ = base.partition(_RULES_SPLIT_MARKER)
    merged = rules.replace("$prompt_155th", policy).replace("$policy_focus", policy_focus)
    return merged.strip()


@lru_cache(maxsize=1)
def _policy_focus_text() -> str:
    return (_PROMPTS_DIR / "prompt_policy_focus.md").read_text(encoding="utf-8").strip()


def _policy_focus_block(text: str) -> str:
    """政策清单只在相关新闻上注入：它只影响多标的间的排序偏好，
    对「某公司发债」「某药企获批」这类新闻无作用（实测占单条 prompt 14%）。"""
    return _policy_focus_text() if _needs_policy_focus(text) else ""


def build_analysis_prompt(
    *,
    news_time: str,
    news_content: str,
    known_stocks: list | str | None = None,
) -> str:
    if isinstance(known_stocks, list):
        known_text = json.dumps(known_stocks, ensure_ascii=False) if known_stocks else "无"
    else:
        known_text = str(known_stocks or "无").strip() or "无"
    policy = _policy_focus_block(f"{news_content or ''} {known_text}")
    return _render_template(policy).safe_substitute(
        news_time=news_time or "",
        news_content=news_content or "",
        known_stocks=known_text,
    )


def build_batch_prompt(items: list["NewsSnapshot"]) -> str:
    """把 N 条新闻拼成一次调用；规则段与单条分析完全一致。"""
    combined = "\n".join((item.raw_text or item.digest or "") for item in items)
    policy = _policy_focus_block(combined)
    blocks: list[str] = [_load_batch_rules(policy), BATCH_OUTPUT_SPEC.strip(), ""]
    blocks.append(f"## 待分析新闻（共 {len(items)} 条）")
    for index, item in enumerate(items, start=1):
        known = json.dumps(item.relations_stocks, ensure_ascii=False) if item.relations_stocks else "无"
        moment = item.news_time.isoformat() if item.news_time else ""
        blocks.extend(
            [
                "",
                f"### {index}",
                f"发布时间：{moment}",
                f"原文已标注股票（优先保留，可补充，勿无故删除）：{known}",
                "内容：",
                f"digest: {item.raw_text or item.digest}",
            ]
        )
    return "\n".join(blocks).strip() + "\n"


def _extract_json(raw: str) -> dict | None:
    text = (raw or "").strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.MULTILINE).strip()
    try:
        data = json.loads(text)
        return data if isinstance(data, dict) else None
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", text, flags=re.S)
        if not match:
            return None
        try:
            data = json.loads(match.group(0))
            return data if isinstance(data, dict) else None
        except json.JSONDecodeError:
            return None


def _clamp(value, low: int, high: int, default: int = 0) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return default
    return max(low, min(high, number))


def _tighten_relations(stocks: list, relation_level: int) -> tuple[list, int]:
    """去重合并后，关联股票超过上限时截断但**不降级** relation_level。

    板块综述（多只股票同事件）恰恰是高价值信号：保留完整股票列表，
    relation_level 由 LLM 判断后原样返回（_clamp 已保证在 0-10 范围）。
    截断只防止极端情况（LLM 误挂靠几十只），不丢失有交易价值的信息。
    """
    cleaned = merge_stocks(stocks)
    level = _clamp(relation_level, 0, 10)
    if len(cleaned) > MAX_RELATIONS_STOCKS:
        cleaned = cleaned[:MAX_RELATIONS_STOCKS]
    return cleaned, level


def normalize_analysis(data: dict | None, fallback_digest: str) -> dict | None:
    if not isinstance(data, dict):
        return None
    digest = " ".join(str(data.get("digest") or fallback_digest or "").split())
    if not digest:
        return None
    tags = []
    for item in data.get("tags") or []:
        text = str(item).strip()
        if text and text not in tags:
            tags.append(text)
    stocks = merge_stocks(data.get("relations_stocks"))
    if not stocks and fallback_digest:
        # LLM 会漏抽正文点名的个股：实测「*ST动力 第七次终止上市风险提示」
        # relation_level=7、bullish_level=-9，却给出空标的，信号因此不可交易。
        # 只在名单为空时回填，避免把正文「举例提到」的股票硬挂成关联标的。
        stocks = backfill_stocks_from_text(f"{digest} {fallback_digest}", [])
    # 度量词当公司：正文只写「0.25 个百分点」时，股票「百分点」(875186) 会被误挂。
    stocks = prune_measure_word_stocks(stocks, f"{digest} {fallback_digest}")
    # 代码与名称指向同一家：LLM 给的出现实存在但属于别家的代码按名称纠正。
    stocks = align_stocks(stocks)
    relation_level = _clamp(data.get("relation_level"), 0, 10)
    if stocks and relation_level <= 0:
        relation_level = 3
    stocks, relation_level = _tighten_relations(stocks, relation_level)
    if not stocks:
        # 没有可交易标的就不该保留高关联度：rel=7 却给出空标的，等于宣称「和某只
        # 股票高度相关但说不出是哪只」。宏观/板块级信号仍保留 rel=1，bullish 与
        # tags 里的板块词照旧，只是不再冒充个股级结论。
        relation_level = min(relation_level, 1)
    bullish = _clamp(data.get("bullish_level"), -10, 10)
    # 关键改动：不因为 relation_level=0 就强制清零 bullish
    # LLM 给 bullish ≥ ±2 就是有信号的强证据（数据验证：从不输出 0/±1）
    # "央行降准"、"黄金大涨" 这类宏观事件没有个股关联但 bullish 明确，
    # 应该保留并设 relation_level=1（宏观/指数级关联），而不是丢进 discard。
    if relation_level <= 0 and abs(bullish) >= MIN_SIGNAL_STRENGTH:
        relation_level = 1
    elif relation_level <= 0:
        bullish = 0
    return {
        "digest": digest,
        "tags": attach_topic_tags(digest, tags, stocks),
        "relation_level": relation_level,
        "bullish_level": bullish,
        "relations_stocks": stocks,
        "bullish_level_reason": str(data.get("bullish_level_reason") or "").strip(),
        "relation_reason": str(data.get("relation_reason") or "").strip(),
        "analyzed": 1,
    }


def _merge_known(result: dict, known: list, *, text: str = "") -> dict:
    """保留来源已标注的股票，再压关联度。"""
    result["relations_stocks"] = merge_stocks(known, result["relations_stocks"])
    if text:
        # 来源股票不含度量词，但 LLM 结果可能带；用完整正文再筛一次。
        result["relations_stocks"] = align_stocks(result["relations_stocks"])
        result["relations_stocks"] = prune_measure_word_stocks(result["relations_stocks"], text)
    if result["relations_stocks"] and result["relation_level"] <= 0:
        result["relation_level"] = 3
    result["relations_stocks"], result["relation_level"] = _tighten_relations(
        result["relations_stocks"], result["relation_level"]
    )
    # 与 normalize_analysis 保持一致：
    # 没有标的时 rel 封顶 1（宏观/指数级），不冒充个股级关联
    if result["relation_level"] > 0 and not result["relations_stocks"]:
        result["relation_level"] = min(result["relation_level"], 1)
    # relation=0 但 bullish ≥ ±2 → 宏观级关联，设 relation=1，保留 bullish
    # relation=0 且 bullish < 2 → 真中性
    if result["relation_level"] <= 0:
        if abs(int(result.get("bullish_level") or 0)) >= MIN_SIGNAL_STRENGTH:
            result["relation_level"] = 1
        else:
            result["bullish_level"] = 0
            result["relations_stocks"] = []
    return result


def _build_analysis_extra_kwargs(
    model_name: str = "",
    *,
    item_count: int = 1,
) -> dict:
    """按具体候选模型名构造低延迟参数。

    - ``glm-4.5/4.6/5*`` / ``o1/o3/o4/gpt-5`` / ``gemini-2.5`` / ``qwen3``：
      仅传 ``reasoning_effort=low``，**不传** ``thinking.disabled``（glm-5.4 等
      模型禁止关闭 thinking，会直接报 400005）。
    - ``deepseek`` / ``hy3/hy-/hunyuan`` / ``minimax``：传 ``thinking.disabled``。
    - 统一带 ``max_tokens`` 与 ``response_format=json_object``；Failover 路径由
      ``_extra_kwargs_builder`` 按当前尝试的候选模型实时调用本函数。
    """
    effort = (os.getenv("NEWS_ANALYSIS_REASONING_EFFORT", "low") or "").strip().lower()
    use_low_thinking = bool(effort and effort not in ("off", "none", "0", "false"))
    extra: dict = {
        "max_tokens": news_analysis_max_tokens_for_batch(item_count),
        "response_format": {"type": "json_object"},
    }
    m = (model_name or "").strip().lower()
    if not use_low_thinking or not m:
        return extra
    if (
        m.startswith(("glm-4.5", "glm-4.6", "glm-5", "o1", "o3", "o4", "gpt-5"))
        or "gemini-2.5" in m
        or "qwen3" in m
    ):
        extra["reasoning_effort"] = effort
        return extra
    if "deepseek" in m or m.startswith(("hy3", "hy-", "hunyuan", "minimax")) or "hunyuan" in m:
        extra["extra_body"] = {"thinking": {"type": "disabled"}}
        return extra
    return extra


def _prepare_analysis_failover(client) -> None:
    """新闻分析专用：给 Failover 链设置单候选墙钟超时，避免外层整链超时饿死备选。"""
    try:
        from src.platform.ai.ai_failover import FailoverAIClient
    except Exception:
        return
    if isinstance(client, FailoverAIClient) and (
        client.attempt_timeout is None or client.attempt_timeout <= 0
    ):
        client.attempt_timeout = float(ANALYZE_ATTEMPT_TIMEOUT_SEC)


async def _complete_analysis(
    client, prompt: str, *, item_count: int = 1
) -> str:
    from src.platform.ai.ai_failover import FailoverAIClient
    from src.platform.ai.usage_recorder import llm_usage_context

    messages = [
        {"role": "system", "content": ANALYSIS_SYSTEM},
        {"role": "user", "content": prompt},
    ]
    _prepare_analysis_failover(client)
    model_name = str(getattr(client, "model", "") or "")
    max_tokens = news_analysis_max_tokens_for_batch(item_count)
    with llm_usage_context(scene="news_analysis"):
        if hasattr(client, "chat_multi"):
            if isinstance(client, FailoverAIClient):
                return await client.chat_multi(
                    messages,
                    temperature=0.2,
                    _extra_kwargs_builder=lambda m: _build_analysis_extra_kwargs(
                        m, item_count=item_count
                    ),
                )
            extra = _build_analysis_extra_kwargs(model_name, item_count=item_count)
            if not extra:
                return await client.chat_multi(
                    messages, temperature=0.2, max_tokens=max_tokens
                )
            try:
                return await client.chat_multi(messages, temperature=0.2, **extra)
            except Exception as e:
                # 部分中转站/自定义网关不识别 reasoning_effort 或 response_format：
                # 仅在明显属于参数不支持时安全回退无 extra 调用，避免影响主流程。
                msg = str(e).lower()
                if any(
                    k in msg
                    for k in (
                        "reasoning_effort",
                        "response_format",
                        "thinking",
                        "extra_body",
                        "max_tokens",
                        "unrecognized",
                        "unknown parameter",
                        "unsupported",
                        "not supported",
                        "extra_forbidden",
                        "unexpected keyword",
                    )
                ):
                    logger.info(
                        "事件驱动分析模型不支持额外低延迟参数，回退标准调用 model=%s err=%s",
                        model_name,
                        e,
                    )
                    return await client.chat_multi(
                        messages, temperature=0.2, max_tokens=max_tokens
                    )
                raise
        return await client.chat(ANALYSIS_SYSTEM, prompt, temperature=0.2)


def _cooldown_analysis_model(client, *, reason: str) -> bool:
    """输出质量故障：冷却刚出问题的模型，failover 链下一跳自动换池内备选。

    只有 FailoverAIClient 有 ``used_model_label``；普通客户端无备选可切，返回 False。
    """
    label = str(getattr(client, "used_model_label", "") or "").strip()
    if not label:
        return False
    try:
        from src.platform.ai.ai_failover import cooldown_model_label
    except Exception:  # noqa: BLE001
        return False
    cooldown_model_label(label, ANALYSIS_QUALITY_COOLDOWN_SEC)
    logger.warning(
        "事件驱动分析输出质量故障（%s），模型 %s 冷却 %ss，下轮自动切换池内备选",
        reason,
        label,
        ANALYSIS_QUALITY_COOLDOWN_SEC,
    )
    return True


async def _complete_with_timeout(
    client,
    prompt: str,
    *,
    timeout: float | None = None,
    item_count: int = 1,
) -> str:
    """整链安全上限；单候选超时由 FailoverAIClient.attempt_timeout 负责，保证备选能接力。

    空输出（模型调用「成功」却未返回 content，常见于思考耗尽 max_tokens）视为输出
    质量故障：冷却该模型后立即用池内下一个候选重试，而不是把空串交给解析层空转。
    """
    _prepare_analysis_failover(client)
    limit = ANALYZE_TIMEOUT_SEC if timeout is None else float(timeout)
    text = await asyncio.wait_for(
        _complete_analysis(client, prompt, item_count=item_count), timeout=limit
    )
    retries = 0
    while not (text or "").strip() and retries < EMPTY_OUTPUT_RETRIES:
        if not _cooldown_analysis_model(client, reason="空输出"):
            break
        retries += 1
        text = await asyncio.wait_for(
            _complete_analysis(client, prompt, item_count=item_count), timeout=limit
        )
    return text


@dataclass
class NewsSnapshot:
    """分析所需字段的只读快照：LLM 调用期间不再持有数据库会话。"""

    id: int
    digest: str
    raw_text: str = ""
    news_time: datetime | None = None
    relations_stocks: list = field(default_factory=list)


def _snapshot(row: MarketNews) -> NewsSnapshot:
    return NewsSnapshot(
        id=int(row.id),
        digest=row.digest or "",
        raw_text=getattr(row, "raw_text", None) or row.digest or "",
        news_time=row.news_time,
        relations_stocks=merge_stocks(row.relations_stocks),
    )


def _load_pending(news_ids: list[int]) -> list[NewsSnapshot]:
    """读待分析行的快照后立刻关会话；已分析 / 超过失败上限的直接跳过。"""
    ids = [int(x) for x in news_ids if x is not None]
    if not ids:
        return []
    db = SessionLocal()
    try:
        rows = db.query(MarketNews).filter(MarketNews.id.in_(ids)).all()
        by_id = {int(row.id): row for row in rows}
        snapshots: list[NewsSnapshot] = []
        for news_id in ids:
            row = by_id.get(news_id)
            if row is None or int(row.analyzed or 0) != 0:
                continue
            if int(getattr(row, "analyze_fail_count", 0) or 0) >= MAX_ANALYZE_FAILS:
                continue
            snapshots.append(_snapshot(row))
        return snapshots
    finally:
        db.close()


def _record_failure(news_id: int, *, discard_reason: str | None = None) -> int:
    """调用/解析失败加一次计数；独立短会话，不占着连接。

    达 ``MAX_ANALYZE_FAILS`` 且传入 ``discard_reason`` 时直接丢弃，避免
    catchup 对「毒丸」条目周期性白烧 LLM。
    """
    db = SessionLocal()
    try:
        row = db.get(MarketNews, int(news_id))
        if row is None:
            return 0
        fails = mark_analyze_failure(row)
        if discard_reason and fails >= MAX_ANALYZE_FAILS:
            discard_news_row(db, row, reason=discard_reason)
            db.commit()
            logger.warning(
                "新闻分析失败达上限，已丢弃 id=%s fails=%s reason=%s",
                news_id,
                fails,
                discard_reason,
            )
            return fails
        db.commit()
        return fails
    finally:
        db.close()


async def analyze_one(client, row) -> dict | None:
    known = merge_stocks(row.relations_stocks)
    prompt = build_analysis_prompt(
        news_time=row.news_time.isoformat() if row.news_time else "",
        known_stocks=known,
        news_content=f"digest: {getattr(row, 'raw_text', None) or row.digest or ''}",
    )
    raw = await _complete_with_timeout(client, prompt, item_count=1)
    result = normalize_analysis(_extract_json(raw), row.digest or "")
    if not result:
        return None
    return _merge_known(
        result, known, text=f"{row.digest or ''} {getattr(row, 'raw_text', None) or ''}"
    )


def _apply_analysis_result(row: MarketNews, result: dict | None) -> bool:
    """写回分析结果；解析失败保持未分析，供 catchup 重试。"""
    if not result:
        return False
    row.digest = result["digest"]
    row.tags = attach_topic_tags(result["digest"], result.get("tags") or [], result["relations_stocks"])
    row.relation_level = result["relation_level"]
    row.bullish_level = result["bullish_level"]
    row.relations_stocks = result["relations_stocks"]
    row.bullish_level_reason = str(result.get("bullish_level_reason") or "").strip()
    row.relation_reason = str(result.get("relation_reason") or "").strip()
    row.analyzed = 1
    row.analyze_fail_count = 0
    return True


def mark_analyze_failure(row: MarketNews) -> int:
    """解析/调用失败加一次计数，达到上限后不再进 catchup。"""
    current = int(getattr(row, "analyze_fail_count", 0) or 0)
    row.analyze_fail_count = current + 1
    return int(row.analyze_fail_count)


def _save_batch_results(pairs: list[tuple[NewsSnapshot, dict]]) -> list[int]:
    """在单次事务内批量写回多条新闻分析结果，减少 SQLite 写锁竞争与逐条 DEBUG 刷屏。"""
    if not pairs:
        return []
    db = SessionLocal()
    done: list[int] = []
    discarded_ids: list[int] = []
    try:
        ids = [int(snapshot.id) for snapshot, _ in pairs]
        rows = {
            int(row.id): row
            for row in db.query(MarketNews).filter(MarketNews.id.in_(ids)).all()
        }
        for snapshot, result in pairs:
            row = rows.get(int(snapshot.id))
            if row is None:
                continue
            ok = _apply_analysis_result(row, result)
            if not ok:
                fails = mark_analyze_failure(row)
                if fails >= MAX_ANALYZE_FAILS:
                    discard_news_row(db, row, reason="model_output_unparseable")
                    discarded_ids.append(int(snapshot.id))
                    logger.warning(
                        "新闻分析结果无法解析达上限，已丢弃 id=%s fails=%s",
                        snapshot.id,
                        fails,
                    )
                else:
                    logger.warning(
                        "新闻分析结果无法解析，计入重试额度 id=%s fails=%s/%s",
                        snapshot.id,
                        fails,
                        MAX_ANALYZE_FAILS,
                    )
                continue
            if is_weak_signal(row.bullish_level):
                discard_news_row(db, row)
                discarded_ids.append(int(snapshot.id))
                done.append(snapshot.id)
                continue
            done.append(snapshot.id)
        db.commit()
        if discarded_ids:
            logger.debug(
                "批量丢弃弱信号新闻 %s 条: ids=%s",
                len(discarded_ids),
                discarded_ids[:10],
            )
        return done
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def _save_result(snapshot: NewsSnapshot, result: dict | None) -> bool:
    """在新会话里写回结果；失败只加计数，等下轮补扫。"""
    db = SessionLocal()
    try:
        row = db.get(MarketNews, int(snapshot.id))
        if row is None:
            return False
        ok = _apply_analysis_result(row, result)
        if not ok:
            fails = mark_analyze_failure(row)
            if fails >= MAX_ANALYZE_FAILS:
                discard_news_row(db, row, reason="model_output_unparseable")
                db.commit()
                logger.warning(
                    "新闻分析结果无法解析达上限，已丢弃 id=%s fails=%s",
                    snapshot.id,
                    fails,
                )
            else:
                db.commit()
                logger.warning(
                    "新闻分析结果无法解析，计入重试额度 id=%s fails=%s/%s",
                    snapshot.id,
                    fails,
                    MAX_ANALYZE_FAILS,
                )
            return False
        if is_weak_signal(row.bullish_level):
            discard_news_row(db, row)
            db.commit()
            logger.debug(
                "新闻利多利空过弱，已删除 id=%s bullish=%s",
                snapshot.id,
                row.bullish_level,
            )
            return True
        db.commit()
        if result and (result.get("relation_reason") or result.get("bullish_level_reason")):
            logger.debug(
                "新闻分析理由 id=%s relation=%s bullish=%s",
                snapshot.id,
                (result.get("relation_reason") or "")[:80],
                (result.get("bullish_level_reason") or "")[:80],
            )
        return ok
    finally:
        db.close()


def _discard_snapshot(snapshot: NewsSnapshot, reason: str) -> bool:
    """把内容侧不可分析的行移入 discard 表（留去重键），不再参与补扫。

    与「分析失败」不同：模型安全策略拒答是确定性的，重试不会变好；留在
    market_news 里会让每轮补扫重复撞同一批 400，并在批量调用中连累同批其他
    新闻（整批 400 后只能逐条重定位，固定指令 token 白付一次）。
    """
    db = SessionLocal()
    try:
        row = db.get(MarketNews, int(snapshot.id))
        if row is None:
            return False
        discard_news_row(db, row, reason)
        db.commit()
        return True
    finally:
        db.close()


async def _analyze_snapshot(client, snapshot: NewsSnapshot) -> bool:
    """单条分析：先取快照 → 调模型（无会话）→ 新会话写回。"""
    try:
        result = await analyze_one(client, snapshot)
    except Exception as exc:
        if _is_content_rejected(exc):
            # 模型安全策略拒答：确定性失败，不扣重试额度，直接丢弃（留去重键），
            # 否则每一轮补扫都会再把这条送进批量调用、连累同批其他新闻。
            _discard_snapshot(snapshot, "model_content_rejected")
            logger.warning(
                "新闻内容被模型安全策略拒绝，已丢弃 id=%s（不计重试额度）: %s",
                snapshot.id,
                str(exc)[:200],
            )
            return False
        if not _is_item_specific_error(exc):
            # 超时/连接/5xx/鉴权是调用级故障，不是这条新闻的问题：**不扣它的
            # 重试额度**。否则模型侧抖动三次就把新闻永久标成失效
            # （MAX_ANALYZE_FAILS=3），恢复之后也再不会被分析。
            backoff = _trip_breaker(exc)
            logger.warning(
                "新闻分析调用失败，不计入重试额度、留待下轮补扫 id=%s%s: %s: %s",
                snapshot.id,
                f"，熔断 {backoff:.0f}s" if backoff else "",
                type(exc).__name__,
                str(exc)[:200],
            )
            return False
        fails = _record_failure(snapshot.id)
        logger.warning(
            "新闻分析被模型拒绝（400/422，计入重试额度）id=%s fails=%s/%s: %s: %s",
            snapshot.id,
            fails,
            MAX_ANALYZE_FAILS,
            type(exc).__name__,
            str(exc)[:200],
        )
        return False
    # 调用成功说明模型链是通的，清掉之前的连续失败计数。
    _reset_breaker()
    if result is None:
        # 调用成功但 JSON 无法解析：当前模型输出质量故障 → 冷却换池内备选，
        # 再计重试额度；达上限丢弃，避免毒丸周期性烧 token。
        _cooldown_analysis_model(client, reason="单条输出不可解析")
        fails = _record_failure(snapshot.id, discard_reason="model_output_unparseable")
        logger.warning(
            "新闻分析 JSON 无法解析，计入重试额度 id=%s fails=%s/%s",
            snapshot.id,
            fails,
            MAX_ANALYZE_FAILS,
        )
        return False
    return _save_result(snapshot, result)


def _extract_json_array(raw: str) -> list | None:
    """兜底解析模型直接返回的顶层 JSON 数组（如 ``[{index: 1, ...}, ...]``）。"""
    text = (raw or "").strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.MULTILINE).strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return parsed
    except json.JSONDecodeError:
        pass
    match = re.search(r"\[.*\]", text, flags=re.S)
    if not match:
        return None
    try:
        parsed = json.loads(match.group(0))
        return parsed if isinstance(parsed, list) else None
    except json.JSONDecodeError:
        return None


def _parse_batch_results(raw: str, chunk: list[NewsSnapshot]) -> dict[int, dict]:
    """解析批量结果，按 index 映射回新闻 id；解析不出的条目交给逐条回退。"""
    data = _extract_json(raw)
    rows = None
    if isinstance(data, dict):
        for key in ("results", "items", "data"):
            if isinstance(data.get(key), list):
                rows = data[key]
                break
    if not isinstance(rows, list):
        rows = _extract_json_array(raw)
    if not isinstance(rows, list):
        return {}

    results: dict[int, dict] = {}
    for position, item in enumerate(rows):
        if not isinstance(item, dict):
            continue
        try:
            index = int(item.get("index")) - 1
        except (TypeError, ValueError):
            index = position
        if not 0 <= index < len(chunk):
            if position < len(chunk):
                index = position
            else:
                continue
        snapshot = chunk[index]
        if snapshot.id in results:
            continue
        normalized = normalize_analysis(item, snapshot.digest)
        if normalized is None:
            continue
        results[snapshot.id] = _merge_known(
            normalized,
            snapshot.relations_stocks,
            text=f"{snapshot.digest} {snapshot.raw_text}",
        )
    return results


async def _retry_per_item(client, chunk: list[NewsSnapshot]) -> list[int]:
    """逐条重打：只有「可能是某一条内容触发」时才值得这么做。"""
    done: list[int] = []
    for snapshot in chunk:
        if await _analyze_snapshot(client, snapshot):
            done.append(snapshot.id)
    return done


async def _recover_missing(client, missing: list[NewsSnapshot]) -> list[int]:
    """批量只回了部分条目：把缺的再合一次调用，仍缺的才逐条补。

    原实现直接逐条重打——5 条只回 3 条时，剩下 2 条要付 2 遍固定指令
    （单条约是 5 条批量里一条的 3 倍成本）。缺的条目重新拼一次调用更划算。
    """
    if len(missing) < 2:
        return await _retry_per_item(client, missing)
    try:
        raw = await _complete_with_timeout(
            client, build_batch_prompt(missing), item_count=len(missing)
        )
        batch_results = _parse_batch_results(raw, missing)
        _reset_breaker()
        if not batch_results:
            # 补充批次整体不可解析：同样按模型质量故障冷却，避免逐条重打继续撞同一模型。
            _cooldown_analysis_model(client, reason="补充批次不可解析")
    except Exception as exc:
        if not _is_item_specific_error(exc):
            # 整批性故障：再逐条打只会把同一个失败放大成 N 倍，留给下轮补扫。
            backoff = _trip_breaker(exc)
            logger.warning(
                "批量补跑缺失条目失败，留待下轮补扫%s：%s: %s",
                f"，熔断 {backoff:.0f}s" if backoff else "",
                type(exc).__name__,
                str(exc)[:200],
            )
            return []
        logger.warning(
            "批量补跑缺失条目返回内容错误，改逐条（%s 条）：%s: %s",
            len(missing),
            type(exc).__name__,
            str(exc)[:200],
        )
        return await _retry_per_item(client, missing)

    matched = [
        (snapshot, batch_results[snapshot.id])
        for snapshot in missing
        if snapshot.id in batch_results
    ]
    done: list[int] = _save_batch_results(matched)
    done_set = set(done)
    still_missing = [snapshot for snapshot in missing if snapshot.id not in done_set]
    if still_missing:
        done.extend(await _retry_per_item(client, still_missing))
    return done


async def _bisect_chunk(
    client, chunk: list[NewsSnapshot], *, depth: int = 0
) -> list[int]:
    """批量被拒（400/422）时二分定位，救回同批无关条目。

    逐条重打要 N 次调用；二分每次只重发一半，不含问题条的那半一次就成功，
    含问题条的那半继续拆，拆到单条时由 ``_analyze_snapshot`` 识别内容拒答
    并直接丢弃（见 P3），因此必然收敛。
    左右半串行执行，避免瞬时并发翻倍撞 429 再触发分析熔断。
    """
    if len(chunk) <= 1:
        return [chunk[0].id] if await _analyze_snapshot(client, chunk[0]) else []
    middle = len(chunk) // 2
    logger.info("批量被拒，二分重发（%s 条 → %s + %s）", len(chunk), middle, len(chunk) - middle)
    left = await _analyze_chunk(client, chunk[:middle], depth=depth + 1)
    right = await _analyze_chunk(client, chunk[middle:], depth=depth + 1)
    return [*left, *right]


async def _analyze_chunk(
    client, chunk: list[NewsSnapshot], *, depth: int = 0
) -> list[int]:
    if len(chunk) == 1:
        return [chunk[0].id] if await _analyze_snapshot(client, chunk[0]) else []

    batch_results: dict[int, dict] = {}
    try:
        raw = await _complete_with_timeout(
            client, build_batch_prompt(chunk), item_count=len(chunk)
        )
        batch_results = _parse_batch_results(raw, chunk)
        _reset_breaker()
    except Exception as exc:
        if _is_item_specific_error(exc):
            # 400/422：可能是某一条触发了内容审核（也可能是 5 条长文撑爆窗口）。
            # 二分定位：不含问题条的那一半一次就能过，含问题条的一半继续拆，
            # 拆到单条时由 _analyze_snapshot 丢弃。逐条定位要 N 次调用，
            # 二分平均 log2(N)+1 次，同批其余新闻能更快出结果。
            logger.warning(
                "批量分析返回参数/内容错误，改二分定位（%s 条 depth=%s）：%s: %s",
                len(chunk),
                depth,
                type(exc).__name__,
                str(exc)[:200],
            )
            return await _bisect_chunk(client, chunk, depth=depth)
        # 整批性故障：不逐条重试、也不扣每条的重试额度，整批留待下轮补扫。
        backoff = _trip_breaker(exc)
        logger.warning(
            "批量分析调用失败，整批留待下轮补扫（不逐条重试、不扣额度）%s 条%s：%s: %s",
            len(chunk),
            f"，熔断 {backoff:.0f}s" if backoff else "",
            type(exc).__name__,
            str(exc)[:200],
        )
        return []

    if not batch_results:
        # 一条都没解析出来：多半是输出被截断或格式整体跑偏（批量越大越容易）。
        # 这也是当前模型的质量故障：先冷却，让下面的拆分/逐条重试自动落到池内其它候选。
        _cooldown_analysis_model(client, reason="批量输出不可解析")
        # 一直对半拆直到单条或达到最大深度，避免 depth=1 后整批丢弃——
        # 量化视角：盘中信号延迟几分钟就是交易机会丢失，拆到底比留待下轮补扫更稳妥。
        max_depth = 4  # log2(BATCH_ANALYZE_SIZE) + 2，5→4
        if len(chunk) <= PARSE_FALLBACK_MAX_ITEMS or depth >= max_depth:
            # 拆到足够细（≤2条）或达到深度上限 → 逐条重打
            return await _retry_per_item(client, chunk)
        middle = len(chunk) // 2
        logger.warning(
            "批量分析结果整体不可解析（%s 条 depth=%s），对半拆分重试", len(chunk), depth
        )
        return [
            *await _analyze_chunk(client, chunk[:middle], depth=depth + 1),
            *await _analyze_chunk(client, chunk[middle:], depth=depth + 1),
        ]

    matched: list[tuple[NewsSnapshot, dict]] = []
    missing: list[NewsSnapshot] = []
    for snapshot in chunk:
        result = batch_results.get(snapshot.id)
        if result is not None:
            matched.append((snapshot, result))
        else:
            missing.append(snapshot)
    done: list[int] = _save_batch_results(matched)
    if missing:
        done.extend(await _recover_missing(client, missing))
    return done


async def analyze_many(
    client, news_ids: list[int], *, batch_size: int = BATCH_ANALYZE_SIZE
) -> list[int]:
    """批量分析一组新闻，返回成功写出的 id 列表。

    一次 LLM 调用最多处理 ``batch_size`` 条；批量结果里缺失或解析失败的条目
    自动回退单条分析，保证不会因为模型输出格式问题整批丢失。

    没有可用模型时直接返回空：不能进 ``_record_failure``，否则每条都会扣掉一次
    重试额度，等用户配好模型时新闻已经「失败到上限」不再分析。
    """
    if client is None or not getattr(client, "model", None):
        _log_model_missing(news_ids[0] if news_ids else 0)
        return []
    pending = _load_pending(list(news_ids))
    if not pending:
        return []
    size = max(1, int(batch_size or 1))
    done: list[int] = []
    for start in range(0, len(pending), size):
        done.extend(await _analyze_chunk(client, pending[start : start + size]))
    return done


async def _analyze_row_by_id(client, news_id: int) -> bool:
    """单条分析：独立 Session，便于并发。成功写出结构化结果返回 True。"""
    pending = _load_pending([news_id])
    if not pending:
        return False
    return await _analyze_snapshot(client, pending[0])


def _build_client():
    db = SessionLocal()
    try:
        from src.platform.ai.ai_failover import get_configured_failover_client

        return get_configured_failover_client(
            db, attempt_timeout=float(ANALYZE_ATTEMPT_TIMEOUT_SEC)
        )
    finally:
        db.close()


async def analyze_by_id(news_id: int, client=None) -> bool:
    """按新闻 id 分析一条；供分析队列 worker 调用。"""
    if client is None:
        client = _build_client()
    if not getattr(client, "model", None):
        _log_model_missing(news_id)
        return False
    return await _analyze_row_by_id(client, int(news_id))


def _log_model_missing(news_id: int) -> None:
    """未配置模型时每条都会走到这里：按间隔降噪，不逐条写日志表。"""
    global _model_missing_logged_at
    now = time.monotonic()
    if now - _model_missing_logged_at < MODEL_MISSING_LOG_INTERVAL_SEC:
        logger.debug("新闻分析跳过：未配置默认模型 id=%s", news_id)
        return
    _model_missing_logged_at = now
    logger.warning(
        "新闻分析跳过：未配置默认模型（%ss 内同类提示只打一次，新闻留在库里等补扫）id=%s",
        MODEL_MISSING_LOG_INTERVAL_SEC,
        news_id,
    )
