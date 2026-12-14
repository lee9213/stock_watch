"""Request-scoped model metadata and attempt accounting over the existing candidate route."""
import asyncio
import os

from openai import BadRequestError

from pan_investment_research import ModelReply

from src.platform.ai.ai_failover import (
    _is_cooling,
    _mark_fail,
    _mark_ok,
    classify_ai_error,
    ERR_FATAL,
)
from src.platform.ai.usage_recorder import llm_usage_context

# 投研单候选墙钟上限（秒）：避免主模型挂起吃光整轮 deadline 饿死备选候选。
RESEARCH_ATTEMPT_TIMEOUT_SEC = max(
    15.0, float(os.getenv("RESEARCH_ATTEMPT_TIMEOUT_SEC", "75") or 75)
)

_EXTRAS_REJECT_MARKERS = (
    "response_format",
    "thinking",
    "extra_body",
    "reasoning_effort",
    "unsupported",
    "unknown",
    "not supported",
)


def _normalize_candidate(item) -> tuple:
    """兼容 Failover 2 元组 (client, label) 与 3 元组 (client, label, service_key)。"""
    if item is None:
        raise ValueError("empty research model candidate")
    if len(item) == 2:
        client, label = item
        return client, label, str(label)
    if len(item) >= 3:
        client, label, service_key = item[0], item[1], item[2]
        return client, label, str(service_key or label)
    raise ValueError(f"unexpected research model candidate shape: {type(item)!r}")


class ResearchModelGateway:
    def __init__(self, client):
        self.client = client

    def _peer_labels(self, service_key: str, candidates: list) -> list[str]:
        peers: list[str] = []
        for item in candidates:
            _, label, key = _normalize_candidate(item)
            if key == service_key:
                peers.append(label)
        return peers

    @staticmethod
    def _extras(model, tools):
        # Research roles always answer with one JSON object; request JSON mode from every
        # OpenAI-compatible endpoint unless tool schemas occupy the response. Endpoints that
        # reject it fall back to the bare request below.
        extras = {}
        if not tools:
            extras["response_format"] = {"type": "json_object"}
        lower = (model or "").strip().lower()
        # glm-5*（含 glm-5.4）仅支持 reasoning_effort（禁止 thinking.disabled）；
        # 设为 low 可避免收盘复盘单角色打满 16k 输出 tokens。
        if (
            lower.startswith(("glm-4.5", "glm-4.6", "glm-5", "o1", "o3", "o4", "gpt-5"))
            or "gemini-2.5" in lower
            or "qwen3" in lower
        ):
            extras["reasoning_effort"] = "low"
        elif (
            "deepseek" in lower
            or lower.startswith(("hy3", "hy-", "hunyuan", "minimax"))
            or "hunyuan" in lower
        ):
            extras["extra_body"] = {"thinking": {"type": "disabled"}}
        return extras

    @staticmethod
    def _reply(reply, label, *, client=None, messages=None, role: str = ""):
        _mark_ok(label)
        message = reply.choices[0].message
        content = message.content or ""
        usage = {"input_tokens": reply.usage.prompt_tokens, "output_tokens": reply.usage.completion_tokens} if reply.usage else {}
        if client is not None and reply.usage and hasattr(client, "_persist_usage"):
            try:
                scene = f"research_{role}" if role else "research"
                with llm_usage_context(scene=scene):
                    client._persist_usage(reply.usage, messages=messages, output_text=content)
            except Exception:
                pass
        calls = [c.model_dump() for c in (message.tool_calls or [])]
        return ModelReply(content, str(getattr(reply, "model", None) or label), calls, usage, reply.choices[0].finish_reason or "", label)

    async def complete(self, *, role, messages, tools, schema, max_output_tokens, timeout, before_attempt):
        raw_candidates = (
            self.client._iter_candidates()
            if hasattr(self.client, "_iter_candidates")
            else [(self.client, getattr(self.client, "model", "default"))]
        )
        candidates = [_normalize_candidate(item) for item in raw_candidates]
        last_error = None
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        # 全部冷却时允许对主候选做一次恢复探测（与 FailoverAIClient._run 对齐）。
        force_probe = bool(candidates) and all(_is_cooling(lbl) for _, lbl, _ in candidates)

        async def call(client, kwargs):
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError("research model deadline")
            attempt_cap = min(remaining, RESEARCH_ATTEMPT_TIMEOUT_SEC)
            return await asyncio.wait_for(
                client.client.with_options(
                    max_retries=0, timeout=attempt_cap
                ).chat.completions.create(**kwargs),
                timeout=attempt_cap + 2.0,
            )

        for client, label, service_key in candidates:
            if _is_cooling(label) and not force_probe:
                continue
            force_probe = False
            await before_attempt()
            kwargs = {"model": client.model, "messages": messages, "max_tokens": max_output_tokens}
            if tools:
                kwargs["tools"] = tools
            extras = self._extras(client.model, tools)
            try:
                reply = await call(client, {**kwargs, **extras})
            except Exception as exc:
                err_low = str(exc).lower()
                can_strip_extras = bool(extras) and isinstance(exc, BadRequestError) and any(
                    marker in err_low for marker in _EXTRAS_REJECT_MARKERS
                )
                if not can_strip_extras:
                    if classify_ai_error(exc) == ERR_FATAL:
                        raise
                    _mark_fail(
                        label,
                        exc,
                        peer_labels=self._peer_labels(service_key, candidates),
                    )
                    last_error = exc
                    continue
                # JSON mode / thinking extras rejected by this endpoint: retry the same candidate without extras.
                await before_attempt()
                try:
                    reply = await call(client, kwargs)
                except Exception as retry_exc:
                    if classify_ai_error(retry_exc) == ERR_FATAL:
                        raise
                    _mark_fail(
                        label,
                        retry_exc,
                        peer_labels=self._peer_labels(service_key, candidates),
                    )
                    last_error = retry_exc
                    continue
                return self._reply(reply, label, client=client, messages=messages, role=role)
            return self._reply(reply, label, client=client, messages=messages, role=role)
        raise RuntimeError("All configured research model candidates failed") from last_error


class EvidenceTools:
    def __init__(self, details):
        self.details = details

    def schemas(self, role):
        if role not in {"technical", "flow", "events"}:
            return []
        keys = sorted({e.stock_key for e in self.details if e.domain == role})
        if not keys:
            return []
        return [{"type": "function", "function": {
            "name": f"read_{role}_details", "description": "Read complete captured source details in ONE batch. Include all required target securities in stock_keys instead of separate calls. Read-only, no new market time.",
            "parameters": {"type": "object", "properties": {"stock_keys": {
                "type": "array", "items": {"type": "string", "enum": keys}, "minItems": 1, "uniqueItems": True}},
                           "required": ["stock_keys"], "additionalProperties": False}}}]

    async def execute(self, name, arguments, *, stock_keys):
        if not isinstance(arguments, dict):
            raise ValueError("detail query arguments must be an object")
        # Accept the previous single-target shape for in-flight model responses.
        requested = arguments.get("stock_keys") if set(arguments) == {"stock_keys"} else (
            [arguments["stock_key"]] if set(arguments) == {"stock_key"} else None)
        if not isinstance(requested, list) or not requested or any(
            not isinstance(key, str) or key not in stock_keys for key in requested
        ) or len(requested) != len(set(requested)):
            raise ValueError("detail query outside research scope")
        domain = name.removeprefix("read_").removesuffix("_details")
        if name != f"read_{domain}_details" or domain not in {"technical", "flow", "events"}:
            raise ValueError("unsupported research tool")
        return [e for e in self.details if e.stock_key in requested and e.domain == domain]
