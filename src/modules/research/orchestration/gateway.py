"""Request-scoped model metadata and attempt accounting over the existing candidate route."""
import asyncio

from openai import BadRequestError

from pan_investment_research import ModelReply

from src.platform.ai.ai_failover import _mark_fail, _mark_ok, classify_ai_error, ERR_FATAL
from src.platform.ai.usage_recorder import llm_usage_context

_EXTRAS_REJECT_MARKERS = (
    "response_format",
    "thinking",
    "extra_body",
    "reasoning_effort",
    "unsupported",
    "unknown",
    "not supported",
)


class ResearchModelGateway:
    def __init__(self, client):
        self.client = client

    @staticmethod
    def _extras(model, tools):
        # Research roles always answer with one JSON object; request JSON mode from every
        # OpenAI-compatible endpoint unless tool schemas occupy the response. Endpoints that
        # reject it fall back to the bare request below.
        extras = {}
        if not tools:
            extras["response_format"] = {"type": "json_object"}
        lower = (model or "").lower()
        if "glm-5.3" in lower:
            extras["reasoning_effort"] = "low"
        elif "deepseek" in lower:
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
        return ModelReply(content, str(getattr(reply, "model", None) or label), calls, usage, reply.choices[0].finish_reason or "")

    async def complete(self, *, role, messages, tools, schema, max_output_tokens, timeout, before_attempt):
        candidates = self.client._iter_candidates() if hasattr(self.client, "_iter_candidates") else [(self.client, self.client.model)]
        last_error = None
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout

        async def call(client, kwargs):
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError("research model deadline")
            return await client.client.with_options(max_retries=0, timeout=remaining).chat.completions.create(**kwargs)

        for client, label in candidates:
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
                    _mark_fail(label, exc)
                    last_error = exc
                    continue
                # JSON mode / thinking extras rejected by this endpoint: retry the same candidate without extras.
                await before_attempt()
                try:
                    reply = await call(client, kwargs)
                except Exception as retry_exc:
                    if classify_ai_error(retry_exc) == ERR_FATAL:
                        raise
                    _mark_fail(label, retry_exc)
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
