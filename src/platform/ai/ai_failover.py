"""AI 模型运行时 failover。

对照数据源侧成熟的降级模式(marketdata engine / kline_collector 的 `_FAIL_UNTIL`
负缓存冷却),给 AI 调用补齐"主模型失败自动切备选"的运行时能力:

- **候选模型链**:主模型 + 按优先级的备选。任一候选调用失败,按错误类别决定
  「摘参重试同模型 / 降级下一候选 / 直接抛」。
- **错误分类**(关键):
  - 参数不兼容(如某些模型不接受 temperature)→ 摘掉 temperature 重试**同一模型**一次;
  - 超时 / 5xx / 限流 / 配额 / 鉴权失效 / 服务挂 → **降级下一候选**,并把该候选记入冷却;
  - prompt / 内容策略类错误 → **不重试直接抛**(换模型也会同样失败)。
- **负缓存冷却**:照抄 `kline_collector._FAIL_UNTIL` —— 失败候选进冷却窗口,窗口内
  直接跳过不再联网;窗口过期后自然再次尝试即"恢复探测"。
- **可观测**:实际使用的模型记在 `used_model_label`(供 agent_runs 落库);发生切换时
  打 warning 日志(带 trace_id)。

`FailoverAIClient` 对外暴露与 `AIClient` 相同的 `chat / chat_multi / chat_with_tools /
chat_stream` 方法签名,可原地替换单一 client;并透传 `base_url / api_key / model /
total_tokens_used` 等属性,兼容 TradingAgents 等需要底层配置的调用方。
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Callable

from openai import (
    APIConnectionError,
    APITimeoutError,
    AuthenticationError,
    BadRequestError,
    InternalServerError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
)

from src.platform.ai.ai_client import AIClient
from src.platform.observability.log_context import get_log_context

logger = logging.getLogger(__name__)

# Failover 候选:(client, label, service_key)；service_key 用于同服务配额耗尽时整组冷却
Candidate = tuple[AIClient, str, str]

# ── 错误类别 ───────────────────────────────────────────────────────────
ERR_PARAM = "param"    # 参数不兼容:摘参重试同模型
ERR_SWITCH = "switch"  # 可降级:换下一候选 + 记冷却
ERR_FATAL = "fatal"    # 不可降级:直接抛(prompt/内容类)

# ── 负缓存冷却(照抄 kline_collector 模式)────────────────────────────
# key = 模型标签(如 "智谱/glm-4-flash");value = 冷却截止的 monotonic 时间戳。
_AI_FAIL_UNTIL: dict[str, float] = {}
_AI_FAIL_COOLDOWN_S = 60.0
# 欠费/余额不足/鉴权失效/模型 404/服务模型不匹配等不可短期自愈故障使用长冷却，避免每 60s 白撞主模型
_AI_QUOTA_OR_AUTH_COOLDOWN_S = 900.0
# MaaS 单模型网关拒单（400001）：中长冷却当前模型即可；不可同服务连坐，否则会误伤同池可用模型（如 hy-role）。
_AI_GATEWAY_REJECT_COOLDOWN_S = 300.0
_GATEWAY_REJECT_MARKERS = (
    "'code': '400001'",
    '"code": "400001"',
    "rejected by an internal maas component",
    "internal maas component",
)
# 单模型免费额度/配额耗尽：长冷却当前模型即可。TokenHub 等同 key 多模型池常见「一个模型试用耗尽、
# 同服务其它模型仍可用」，不可整组连坐（否则会误伤 minimax / glm-5.3-flash 等仍可用候选）。
_MODEL_SCOPED_QUOTA_MARKERS = (
    "free trial quota",
    "insufficient_quota",
    "quota exceeded",
    "error code: 402",
    "'code': '401008'",
    '"code": "401008"',
    "code=401008",
    "401008",
    "免费额度",
    "试用额度",
    "模型额度",
    "额度用完",
    "额度已用完",
    "该模型免费",
    "该模型额度",
    "free quota",
    "trial quota",
)
# 真正账户级故障：同服务候选大概率一起不可用，才允许整组连坐冷却。
_ACCOUNT_PEER_COOLDOWN_MARKERS = (
    "余额不足",
    "无可用资源包",
    "请充值",
    "额度已耗尽",
    "insufficient balance",
    "billing",
    "account overdue",
    "'code': '1113'",
    '"code": "1113"',
    "code=1113",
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
_LONG_COOLDOWN_MARKERS = (
    *_MODEL_SCOPED_QUOTA_MARKERS,
    *_ACCOUNT_PEER_COOLDOWN_MARKERS,
)
# 服务商/配置/网关内部异常类 HTTP 400：并非用户 prompt 内容问题，应切换备选模型而非判为 FATAL 中止降级
_PROVIDER_OR_CONFIG_400_MARKERS = (
    *_LONG_COOLDOWN_MARKERS,
    *_GATEWAY_REJECT_MARKERS,
)


def clear_ai_failover_state() -> None:
    """清空冷却状态(测试隔离 / 用户修改模型或充值后立即恢复用)。"""
    _AI_FAIL_UNTIL.clear()


def cooldown_model_label(label: str, seconds: float) -> None:
    """外部质量信号(如输出为空/不可解析)触发的候选冷却。

    与调用失败共用负缓存:窗口内 ``_iter_candidates`` 自动跳过该候选,
    切换到池内其它模型;窗口过期后自然做恢复探测。
    """
    lbl = str(label or "").strip()
    try:
        secs = float(seconds)
    except (TypeError, ValueError):
        return
    if not lbl or secs <= 0:
        return
    until = time.monotonic() + secs
    if until > _AI_FAIL_UNTIL.get(lbl, 0.0):
        _AI_FAIL_UNTIL[lbl] = until


def failover_cooldown_snapshot() -> list[dict]:
    """当前仍在冷却中的候选摘要（label + 剩余秒），供 flow status 排障。"""
    now = time.monotonic()
    rows: list[dict] = []
    for label, until in list(_AI_FAIL_UNTIL.items()):
        rem = float(until) - now
        if rem <= 0:
            continue
        rows.append({"label": str(label), "remaining_sec": round(rem, 1)})
    rows.sort(key=lambda r: r["remaining_sec"], reverse=True)
    return rows


def _is_cooling(label: str) -> bool:
    return time.monotonic() < _AI_FAIL_UNTIL.get(label, 0.0)


def _is_gateway_reject_error(exc: Exception | None) -> bool:
    """单模型 MaaS 网关拒单（如 400001）：应冷却该模型，但不要同服务连坐。"""
    if exc is None:
        return False
    msg = str(exc).lower()
    return any(m in msg for m in _GATEWAY_REJECT_MARKERS)


def _is_long_cooldown_error(exc: Exception | None) -> bool:
    """判断是否为欠费/配额耗尽/鉴权失效/端点不存在/模型配置不匹配等不可短期自愈的故障。"""
    if exc is None:
        return False
    if isinstance(exc, (AuthenticationError, PermissionDeniedError, NotFoundError)):
        return True
    status = getattr(exc, "status_code", None)
    if status in (401, 402, 403, 404):
        return True
    msg = str(exc).lower()
    return any(m in msg for m in _LONG_COOLDOWN_MARKERS)


def _is_model_scoped_quota_error(exc: Exception | None) -> bool:
    """单模型免费额度/试用配额耗尽（如 TokenHub 401008/402）：只冷却当前模型。"""
    if exc is None:
        return False
    msg = str(exc).lower()
    if any(m in msg for m in _MODEL_SCOPED_QUOTA_MARKERS):
        return True
    # HTTP 402 在 TokenHub 上常表示单模型试用耗尽，不代表同服务其它模型也挂了。
    return getattr(exc, "status_code", None) == 402


def _is_peer_cooldown_error(exc: Exception | None) -> bool:
    """仅真正账户/鉴权级故障才同服务整组冷却。

    400001 网关拒单、401008/402 单模型试用额度耗尽都不连坐，避免误伤同池可用模型。
    """
    if exc is None or _is_gateway_reject_error(exc) or _is_model_scoped_quota_error(exc):
        return False
    if isinstance(exc, AuthenticationError):
        return True
    status = getattr(exc, "status_code", None)
    if status in (401, 403):
        return True
    msg = str(exc).lower()
    return any(m in msg for m in _ACCOUNT_PEER_COOLDOWN_MARKERS)


def _looks_like_provider_or_config_400(exc: Exception) -> bool:
    """判断 HTTP 400 是否属于服务商配置/账户配额/内部网关拒单（可切换备选模型）。"""
    msg = str(exc).lower()
    return any(m in msg for m in _PROVIDER_OR_CONFIG_400_MARKERS)


def _mark_fail(
    label: str,
    exc: Exception | None = None,
    *,
    peer_labels: list[str] | None = None,
) -> float:
    """标记失败冷却。

    - 账户欠费/鉴权失效：长冷却，并可连坐同服务候选；
    - 单模型试用额度耗尽（401008/402）与 400001 网关拒单：长/中长冷却**仅当前模型**；
    - 其它可降级错误：短冷却。
    """
    if _is_gateway_reject_error(exc):
        cooldown = _AI_GATEWAY_REJECT_COOLDOWN_S
        labels = [label]
    elif _is_long_cooldown_error(exc):
        cooldown = _AI_QUOTA_OR_AUTH_COOLDOWN_S
        labels = [label]
        if peer_labels and _is_peer_cooldown_error(exc):
            labels = list(dict.fromkeys([label, *peer_labels]))
    else:
        cooldown = _AI_FAIL_COOLDOWN_S
        labels = [label]
    until = time.monotonic() + cooldown
    for lbl in labels:
        _AI_FAIL_UNTIL[lbl] = until
    return cooldown


def _mark_ok(label: str) -> None:
    # 成功即清除冷却标记(恢复)。
    _AI_FAIL_UNTIL.pop(label, None)


def _looks_like_param_error(exc: Exception) -> bool:
    """判断 400/422 是否属于"参数不兼容"(可摘参重试)而非内容问题。"""
    msg = str(exc).lower()
    keywords = (
        "temperature",
        "unsupported parameter",
        "unsupported value",
        "does not support",
        "unknown parameter",
        "extra fields",
        "not supported",
    )
    return any(k in msg for k in keywords)


def classify_ai_error(exc: Exception) -> str:
    """把 AI 调用异常分流到三类:ERR_PARAM / ERR_SWITCH / ERR_FATAL。"""
    # 单候选墙钟超时（asyncio.wait_for）与 SDK 超时同等视为可降级
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        return ERR_SWITCH
    # 网络 / 超时 / 5xx / 限流 / 鉴权失效 / 权限 / 厂商模型 404 → 换下一候选模型
    if isinstance(
        exc,
        (
            APITimeoutError,
            APIConnectionError,
            RateLimitError,
            InternalServerError,
            AuthenticationError,
            PermissionDeniedError,
            NotFoundError,
        ),
    ):
        return ERR_SWITCH
    # 400 / 422:先识别服务商配置/欠费/内部网关拒单(可切下一候选),再区分参数不兼容(摘参重试)与内容问题(直接抛)
    if isinstance(exc, BadRequestError):
        if _looks_like_provider_or_config_400(exc):
            return ERR_SWITCH
        return ERR_PARAM if _looks_like_param_error(exc) else ERR_FATAL
    # 其余带 HTTP 状态码的异常:402(欠费/配额耗尽)/408(超时)/429/5xx 视为可降级,其余 4xx 视为致命
    status = getattr(exc, "status_code", None)
    if isinstance(status, int):
        if status >= 500 or status in (402, 408, 429):
            return ERR_SWITCH
        return ERR_FATAL
    # 未知异常:保守降级(下一候选可能是不同服务商,或链耗尽后统一抛)
    return ERR_SWITCH


class FailoverAIClient:
    """按候选链顺序尝试的 AI 客户端包装。

    Args:
        candidates: [(AIClient, 模型标签)] 或 [(AIClient, 模型标签, service_key)]；
            第 0 个为主模型。service_key 缺省时回退为 base_url。
        on_switch: 可选回调 (from_label, exc);发生降级切换时调用,
            供 chat SSE 端点把 failover 事件推给前端(可选)。
        attempt_timeout: 单个候选的墙钟超时秒数；超时视为可降级错误并立即切下一候选。
            外层再包整链 wait_for 会在主模型挂起时饿死备选，新闻分析等场景应设此值。
    """

    def __init__(
        self,
        candidates: list[tuple[AIClient, str]] | list[Candidate],
        on_switch: Callable[[str, Exception], None] | None = None,
        *,
        attempt_timeout: float | None = None,
    ):
        if not candidates:
            raise ValueError("FailoverAIClient 需要至少一个候选模型")
        normalized: list[Candidate] = []
        for item in candidates:
            if len(item) == 2:
                client, label = item  # type: ignore[misc]
                service_key = f"{getattr(client, 'base_url', '')}|{getattr(client, 'api_key', '')[:8]}"
                normalized.append((client, label, service_key))
            else:
                client, label, service_key = item  # type: ignore[misc]
                normalized.append((client, label, str(service_key or label)))
        self.candidates = normalized
        self.on_switch = on_switch
        self.attempt_timeout = (
            float(attempt_timeout) if attempt_timeout is not None and float(attempt_timeout) > 0 else None
        )
        # 实际使用的模型标签,默认主模型;成功调用后更新为真正跑通的那个。
        self.used_model_label = normalized[0][1]

    # ── 透传属性(兼容把它当普通 AIClient 用的调用方)────────────────
    @property
    def _primary(self) -> AIClient:
        return self.candidates[0][0]

    @property
    def client(self):
        return self._primary.client

    @property
    def base_url(self) -> str:
        return self._primary.base_url

    @property
    def api_key(self) -> str:
        return self._primary.api_key

    @property
    def model(self) -> str:
        return self._primary.model

    @property
    def total_tokens_used(self) -> int:
        return sum(c.total_tokens_used for c, _, _ in self.candidates)

    @property
    def last_usage(self):
        """Expose the latest provider usage from the model that last ran."""
        for client, label, _ in self.candidates:
            if label == self.used_model_label:
                return getattr(client, "last_usage", None)
        return None

    async def list_models(self) -> list[str]:
        return await self._primary.list_models()

    # ── 候选选取:优先非冷却;全部冷却则取主候选做恢复探测 ──────────
    def _iter_candidates(self) -> list[Candidate]:
        live = [item for item in self.candidates if not _is_cooling(item[1])]
        if live:
            return live
        # 全部在冷却窗口内:降级返回主候选(忽略冷却)做恢复探测,而非直接失败。
        return self.candidates[:1]

    def _peer_labels(self, service_key: str) -> list[str]:
        return [lbl for _, lbl, key in self.candidates if key == service_key]

    def _log_switch(self, label: str, exc: Exception) -> None:
        trace_id = get_log_context().get("trace_id") or "-"
        logger.warning(
            "[%s] AI failover: 模型 %s 调用失败,降级下一候选: %s",
            trace_id,
            label,
            exc,
        )
        if self.on_switch is not None:
            try:
                self.on_switch(label, exc)
            except Exception:  # noqa: BLE001 — 回调不得影响主流程
                logger.debug("on_switch 回调异常(已忽略)", exc_info=True)

    async def _call_with_attempt_timeout(self, awaitable):
        if self.attempt_timeout is None:
            return await awaitable
        return await asyncio.wait_for(awaitable, timeout=self.attempt_timeout)

    async def _run(self, method_name: str, *args, temperature, **kwargs):
        """非流式方法的通用 failover 执行器。

        可选内部键 ``_extra_kwargs_builder``：签名为 ``(model_name: str) -> dict``，
        按当前正在尝试的候选模型名动态组装 vendor 推理/格式扩展参数，避免把主模型的
        专有参数（如 ``thinking: disabled``）错误透传给不支持该参数的备选（如 glm-5.4）。
        """
        extra_builder = kwargs.pop("_extra_kwargs_builder", None)
        last_exc: Exception | None = None
        ordered = self._iter_candidates()
        # 全部冷却时允许对主候选做一次恢复探测；同服务 peer 在本轮被连带冷却后须跳过。
        force_probe = bool(ordered) and all(_is_cooling(lbl) for _, lbl, _ in self.candidates)
        for client, label, service_key in ordered:
            if _is_cooling(label) and not force_probe:
                continue
            force_probe = False
            method = getattr(client, method_name)
            call_kwargs = dict(kwargs)
            if callable(extra_builder):
                try:
                    built = extra_builder(str(getattr(client, "model", "") or ""))
                    if isinstance(built, dict):
                        call_kwargs.update(built)
                except Exception:
                    logger.debug("构建候选模型扩展参数失败 label=%s", label, exc_info=True)
            try:
                result = await self._call_with_attempt_timeout(
                    method(*args, temperature=temperature, **call_kwargs)
                )
                _mark_ok(label)
                self.used_model_label = label
                return result
            except Exception as exc:  # noqa: BLE001
                kind = classify_ai_error(exc)
                if kind == ERR_PARAM:
                    # 摘掉可选推理/格式扩展参数与 temperature 重试同一模型一次；
                    # 仅当报错明确涉及 max_tokens 时才一并摘除 max_tokens，避免摘完后思考暴走超时。
                    try:
                        retry_kwargs = dict(call_kwargs)
                        retry_kwargs["temperature"] = None
                        err_low = str(exc).lower()
                        drop_keys = [
                            "reasoning_effort",
                            "response_format",
                            "extra_body",
                        ]
                        if "max_tokens" in err_low or "max_completion_tokens" in err_low:
                            drop_keys.append("max_tokens")
                        for opt_key in drop_keys:
                            retry_kwargs.pop(opt_key, None)
                        result = await self._call_with_attempt_timeout(
                            method(*args, **retry_kwargs)
                        )
                        _mark_ok(label)
                        self.used_model_label = label
                        return result
                    except Exception as exc2:  # noqa: BLE001
                        exc = exc2
                        kind = classify_ai_error(exc2)
                if kind == ERR_FATAL:
                    raise
                # ERR_SWITCH:记冷却 + 打日志 + 试下一候选；配额类同步冷却同服务候选
                _mark_fail(label, exc, peer_labels=self._peer_labels(service_key))
                last_exc = exc
                self._log_switch(label, exc)
                continue
        raise last_exc or RuntimeError("所有候选模型均失败")

    async def chat(
        self,
        system_prompt: str,
        user_content: str,
        images: list[str] | None = None,
        temperature: float | None = 0.4,
    ) -> str:
        return await self._run(
            "chat", system_prompt, user_content, images=images, temperature=temperature
        )

    async def chat_multi(
        self,
        messages: list[dict],
        temperature: float | None = 0.4,
        max_tokens: int | None = None,
        **extra,
    ) -> str:
        kwargs = dict(extra)
        if max_tokens is not None:
            kwargs["max_tokens"] = max_tokens
        return await self._run(
            "chat_multi", messages, temperature=temperature, **kwargs
        )

    async def chat_with_tools(
        self, messages: list[dict], tools: list[dict], temperature: float | None = 0.4
    ):
        return await self._run(
            "chat_with_tools", messages, tools, temperature=temperature
        )

    async def chat_stream(
        self,
        messages: list[dict],
        tools: list[dict] | None = None,
        temperature: float | None = 0.4,
        tool_choice: str | None = None,
    ):
        """流式 failover。

        注意:一旦已经产出过 token,再失败无法回滚(已推给前端),故 failover
        只能安全覆盖"首个 token 之前"的失败;首包后异常直接透出。
        """
        last_exc: Exception | None = None
        ordered = self._iter_candidates()
        force_probe = bool(ordered) and all(_is_cooling(lbl) for _, lbl, _ in self.candidates)
        for client, label, service_key in ordered:
            if _is_cooling(label) and not force_probe:
                continue
            force_probe = False
            started = False
            try:
                stream_kwargs = {"tools": tools, "temperature": temperature}
                if tool_choice is not None:
                    stream_kwargs["tool_choice"] = tool_choice
                async for ev in client.chat_stream(messages, **stream_kwargs):
                    started = True
                    yield ev
                _mark_ok(label)
                self.used_model_label = label
                return
            except Exception as exc:  # noqa: BLE001
                if started:
                    raise
                kind = classify_ai_error(exc)
                if kind == ERR_PARAM:
                    try:
                        retry_kwargs = {"tools": tools, "temperature": None}
                        if tool_choice is not None:
                            retry_kwargs["tool_choice"] = tool_choice
                        async for ev in client.chat_stream(messages, **retry_kwargs):
                            started = True
                            yield ev
                        _mark_ok(label)
                        self.used_model_label = label
                        return
                    except Exception as exc2:  # noqa: BLE001
                        if started:
                            raise
                        exc = exc2
                        kind = classify_ai_error(exc2)
                if kind == ERR_FATAL:
                    raise
                _mark_fail(label, exc, peer_labels=self._peer_labels(service_key))
                last_exc = exc
                self._log_switch(label, exc)
                continue
        raise last_exc or RuntimeError("所有候选模型均失败(流式)")


def _make_client(
    base_url: str,
    api_key: str,
    model: str,
    proxy: str,
    *,
    platform: str = "",
) -> AIClient:
    return AIClient(
        base_url=base_url,
        api_key=api_key,
        model=model,
        proxy=proxy,
        platform=platform,
    )


def _norm_base_url(url: str) -> str:
    return (url or "").strip().rstrip("/").lower()


def _parse_caps(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
        return [c for c in data if isinstance(c, str)] if isinstance(data, list) else []
    except Exception:
        return []


def _model_has_cap(model_id: str, capabilities_raw: str | None, want: str) -> bool:
    """判断模型是否带某个能力标签(既看 capabilities 列,也按 model id 关键字推断兜底)。

    兜底口径与 providers._infer_capabilities 保持一致,确保老数据(未迁移、capabilities
    为空)也能被选到,避免 capability 路由全部返回空链。
    """
    caps = _parse_caps(capabilities_raw)
    if want in caps:
        return True
    lower = (model_id or "").lower()
    if want == "deep":
        return lower.startswith(("o1", "o3", "o4", "glm-4.5", "glm-4.6", "glm-5")) or (
            "deepseek-reasoner" in lower or "qwen3" in lower or "gemini-2.5" in lower
        )
    if want == "quick":
        return any(k in lower for k in ("flash", "mini", "fast", "lite", "light", "turbo", "small"))
    if want == "vision":
        return any(k in lower for k in ("vision", "vl", "multimodal", "omni"))
    return False


def _service_key(service_id: object | None, base_url: str, api_key: str) -> str:
    """同网关 + 同 key 视为同一服务商池（跨 AIService 行也能识别 TokenHub 多入口）。"""
    base = _norm_base_url(base_url)
    key_prefix = (api_key or "")[:12]
    if base and key_prefix:
        return f"gw:{base}|{key_prefix}"
    if service_id is not None:
        return f"svc:{service_id}"
    return f"url:{base}|{(api_key or '')[:8]}"


def build_failover_client(
    primary_model=None,
    primary_service=None,
    proxy: str = "",
    *,
    db=None,
    settings=None,
    max_fallbacks: int = 3,
    attempt_timeout: float | None = None,
    capability: str | None = None,
    prefer_service_id: int | None = None,
) -> FailoverAIClient:
    """根据主模型 + 库里其余模型构建候选链。

    Args:
        primary_model / primary_service: 上层四级/三级路由已选定的主模型(可为 detached
            ORM 对象;仅读字段,不触发 lazy load)。二者任一为空时用环境变量作主候选。
            当 ``capability`` 非空时,若主模型不带该能力标签会被自动替换为带标签的首选。
        proxy: HTTP 代理。
        db: 可选的 Session;传入则复用,否则内部开一个只读会话查备选模型。
        settings: 可选的 Settings(环境变量兜底用)。
        max_fallbacks: 主模型之外「跨服务商」备选上限；同服务商/同网关模型会全部纳入,
            不受此上限截断,保证额度用尽时能切到同池其它模型。
        attempt_timeout: 单个候选墙钟超时（秒）；新闻分析等场景应传入。
        capability: 可选能力标签("deep"/"quick"/"vision")。传入时候选链自动筛选:
            主模型必须带该标签,备选也只保留带该标签的,保证整条链风格一致。
            若库里没有任何带标签的模型则回退为无过滤行为,避免整条链为空。
        prefer_service_id: 可选,优先从该服务商里挑主候选(仅在 capability 非空
            且 primary_model/primary_service 未显式提供时生效)。

    备选排序：同 ``service_id`` → 同 base_url（同一服务商网关）→ 其它；组内 ``is_default`` 优先。
    当 capability 非空时,候选同时按「是否含该标签」再二次分组(非标签的永远靠后)。
    """
    from src.platform.runtime.config import Settings

    candidates: list[Candidate] = []
    primary_model_id = None
    primary_service_id = None
    primary_base = ""
    primary_key = ""
    own_session = False
    need_db_for_rows = capability is not None or not (primary_model and primary_service)

    # capability 模式下先开会话挑主模型:若 primary_model 不带该标签则替换
    primary_model_from_db = None
    primary_service_from_db = None
    if capability:
        if db is None:
            from src.platform.persistence.database import SessionLocal

            db = SessionLocal()
            own_session = True
        try:
            from src.platform.persistence.models import AIModel, AIService

            q = db.query(AIModel).order_by(AIModel.is_default.desc(), AIModel.id.asc())
            if prefer_service_id:
                q = q.filter(AIModel.service_id == int(prefer_service_id))
            all_rows = q.all()
            matched = [
                m for m in all_rows if _model_has_cap(str(m.model or ""), m.capabilities, capability)
            ]
            if matched:
                # 显式传入的 primary_model 带标签才保留,否则挑匹配的 is_default 优先
                if primary_model and primary_service and _model_has_cap(
                    str(getattr(primary_model, "model", "") or ""),
                    getattr(primary_model, "capabilities", None),
                    capability,
                ):
                    primary_model_from_db = primary_model
                    primary_service_from_db = primary_service
                else:
                    chosen = matched[0]
                    primary_model_from_db = chosen
                    primary_service_from_db = (
                        db.query(AIService).filter(AIService.id == chosen.service_id).first()
                    )
                    logger.info(
                        "capability=%s 替换主模型: %s/%s → %s/%s (候选共 %s 个带标签)",
                        capability,
                        getattr(primary_service, "name", None),
                        getattr(primary_model, "model", None),
                        getattr(primary_service_from_db, "name", None),
                        getattr(primary_model_from_db, "model", None),
                        len(matched),
                    )
            else:
                logger.warning(
                    "capability=%s 未匹配到任何带标签的模型,回退为无过滤",
                    capability,
                )
                capability = None  # 兜底:回退无过滤
        except Exception:
            logger.warning("capability 主模型选择失败,回退无过滤", exc_info=True)
            capability = None
            if own_session:
                db.close()
                own_session = False

    if primary_model_from_db and primary_service_from_db:
        primary_model = primary_model_from_db
        primary_service = primary_service_from_db

    if primary_model and primary_service:
        primary_base = str(getattr(primary_service, "base_url", "") or "")
        primary_key = str(getattr(primary_service, "api_key", "") or "")
        primary_service_id = getattr(primary_service, "id", None)
        candidates.append(
            (
                _make_client(
                    primary_service.base_url,
                    primary_service.api_key,
                    primary_model.model,
                    proxy,
                    platform=str(getattr(primary_service, "name", "") or ""),
                ),
                f"{primary_service.name}/{primary_model.model}",
                _service_key(primary_service_id, primary_base, primary_key),
            )
        )
        primary_model_id = getattr(primary_model, "id", None)
    else:
        s = settings or Settings()
        primary_base = s.ai_base_url
        primary_key = s.ai_api_key
        candidates.append(
            (
                _make_client(s.ai_base_url, s.ai_api_key, s.ai_model, proxy, platform="env"),
                f"env/{s.ai_model}",
                _service_key(None, s.ai_base_url, s.ai_api_key),
            )
        )

    # 补齐备选候选：同服务商优先，额度用尽时先切池内其它模型
    if (db is None) and need_db_for_rows:
        from src.platform.persistence.database import SessionLocal

        db = SessionLocal()
        own_session = True
    try:
        from src.platform.persistence.models import AIModel, AIService

        rows = db.query(AIModel).order_by(AIModel.is_default.desc(), AIModel.id.asc()).all()
        same_service: list[tuple] = []
        same_gateway: list[tuple] = []
        others: list[tuple] = []
        primary_base_n = _norm_base_url(primary_base)
        for m in rows:
            if primary_model_id is not None and m.id == primary_model_id:
                continue
            if capability and not _model_has_cap(str(m.model or ""), m.capabilities, capability):
                # capability 模式下非标签模型跳过,保证整条链风格一致
                continue
            svc = db.query(AIService).filter(AIService.id == m.service_id).first()
            if not svc:
                continue
            item = (m, svc)
            if primary_service_id is not None and svc.id == primary_service_id:
                same_service.append(item)
            elif primary_base_n and _norm_base_url(str(svc.base_url or "")) == primary_base_n:
                same_gateway.append(item)
            else:
                others.append(item)

        def _group_sort(item: tuple) -> tuple:
            model_row, _svc = item
            return (0 if bool(getattr(model_row, "is_default", False)) else 1, int(model_row.id or 0))

        ordered = (
            sorted(same_service, key=_group_sort)
            + sorted(same_gateway, key=_group_sort)
            + sorted(others, key=_group_sort)
        )
        peer_ids = {int(m.id) for m, _ in same_service} | {int(m.id) for m, _ in same_gateway}
        # 同服务商/同网关全部纳入；跨服务商才受 max_fallbacks 限制
        cross_budget = max(0, int(max_fallbacks))
        added_cross = 0
        for m, svc in ordered:
            is_peer = int(m.id) in peer_ids
            if not is_peer:
                if added_cross >= cross_budget:
                    continue
                added_cross += 1
            candidates.append(
                (
                    _make_client(
                        svc.base_url,
                        svc.api_key,
                        m.model,
                        proxy,
                        platform=str(svc.name or ""),
                    ),
                    f"{svc.name}/{m.model}",
                    _service_key(svc.id, str(svc.base_url or ""), str(svc.api_key or "")),
                )
            )
        if len(candidates) > 1:
            logger.info(
                "AI failover 候选链已构建: primary=%s peers=%s cross=%s total=%s labels=%s",
                candidates[0][1],
                len(peer_ids),
                added_cross,
                len(candidates),
                [lbl for _, lbl, _ in candidates],
            )
    except Exception:  # noqa: BLE001 — 备选查询失败不影响主候选可用
        logger.warning("构建 failover 备选候选失败,仅用主模型", exc_info=True)
    finally:
        if own_session:
            db.close()

    return FailoverAIClient(candidates, attempt_timeout=attempt_timeout)


def get_configured_failover_client(
    db,
    model_id: int | None = None,
    *,
    attempt_timeout: float | None = None,
    capability: str | None = None,
    prefer_service_id: int | None = None,
) -> FailoverAIClient:
    """Select the requested/default persisted model and build its failover chain.

    HTTP routers in several business modules need an AI client.  Model selection is
    infrastructure composition, so callers use this platform function instead of
    borrowing a helper from the assistant's HTTP router.

    当 capability 非空时,整条候选链按标签筛选(deep/quick/vision),主模型自动从
    带标签的 is_default 里挑,备选也只保留同标签的,保证 tradingagents 这种重场景
    挑到 glm-5.* / deepseek-v4-pro 而非 flash 模型。
    """
    from src.platform.persistence.models import AIModel, AIService

    model = None
    if capability and not model_id:
        # capability 模式下优先按标签挑主模型
        q = db.query(AIModel).order_by(AIModel.is_default.desc(), AIModel.id.asc())
        if prefer_service_id:
            q = q.filter(AIModel.service_id == int(prefer_service_id))
        all_rows = q.all()
        matched = [
            m for m in all_rows if _model_has_cap(str(m.model or ""), m.capabilities, capability)
        ]
        if matched:
            model = matched[0]
            logger.info(
                "get_configured_failover_client capability=%s 选主模型: %s (共 %s 个带标签)",
                capability,
                model.model,
                len(matched),
            )
    if model is None and model_id:
        model = db.query(AIModel).filter(AIModel.id == model_id).first()
        if model is None:
            logger.warning(
                "请求的 AI 模型 id=%s 不存在，回退默认模型",
                model_id,
            )
    if not model:
        model = db.query(AIModel).filter(AIModel.is_default == True).first()  # noqa: E712
    if not model:
        model = db.query(AIModel).first()
    service = db.query(AIService).filter(AIService.id == model.service_id).first() if model else None
    return build_failover_client(
        model,
        service,
        db=db,
        attempt_timeout=attempt_timeout,
        capability=capability,
        prefer_service_id=prefer_service_id,
    )
