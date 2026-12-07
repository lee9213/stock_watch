import base64
import logging
import os
import re
from pathlib import Path

import httpx
from openai import AsyncOpenAI
from pan_agent_token_meter import normalize_provider_usage

from src.platform.ai.usage_recorder import messages_to_input_text, record_llm_usage
from src.platform.observability import otel

logger = logging.getLogger(__name__)

_DEFAULT_AI_TIMEOUT_SECONDS = float(os.getenv("AI_CLIENT_TIMEOUT_SECONDS", "120") or 120)
_OPENAI_ENDPOINT_SUFFIX_RE = re.compile(
    r"(?:/(?:chat/completions|completions|models))+\s*$",
    re.IGNORECASE,
)


def normalize_openai_base_url(base_url: str) -> str:
    """规范化 OpenAI 兼容服务地址：去首尾空白，自动剥离误填的 /chat/completions 等接口后缀。"""
    raw = (base_url or "").strip()
    if not raw:
        return ""
    trimmed = raw.rstrip("/")
    cleaned = _OPENAI_ENDPOINT_SUFFIX_RE.sub("", trimmed).rstrip("/")
    return cleaned or trimmed


_UNSUPPORTED_EXTRA_MARKERS = (
    "reasoning_effort",
    "response_format",
    "thinking",
    "extra_body",
    "unrecognized",
    "unknown parameter",
    "unsupported",
    "not supported",
    "extra_forbidden",
    "unexpected keyword",
)


def build_low_thinking_kwargs(model_name: str, *, json_mode: bool = False) -> dict:
    """为极简/结构化交互构造低思考参数，避免小文本任务白烧大量隐藏思考 Token。"""
    m = (model_name or "").strip().lower()
    if not m:
        return {}
    extra: dict = {}
    if (
        m.startswith(("glm-4.5", "glm-4.6", "glm-5", "o1", "o3", "o4", "gpt-5"))
        or "gemini-2.5" in m
        or "qwen3" in m
    ):
        extra["reasoning_effort"] = "low"
    elif (
        "deepseek" in m
        or m.startswith(("hy3", "hy-"))
        or "hunyuan" in m
        or "minimax" in m
    ):
        extra["extra_body"] = {"thinking": {"type": "disabled"}}
    if json_mode:
        extra["response_format"] = {"type": "json_object"}
    return extra


async def chat_fast(
    client,
    system_prompt: str,
    user_content: str,
    *,
    temperature: float | None = 0.3,
    json_mode: bool = False,
    scene: str | None = None,
) -> str:
    """轻量文本/结构化交互调用：自动附加低思考参数并在网关不兼容时安全回退。"""
    from src.platform.ai.ai_failover import FailoverAIClient
    from src.platform.ai.usage_recorder import llm_usage_context

    model_name = str(getattr(client, "model", "") or "")
    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_content},
    ]
    with llm_usage_context(scene=scene):
        if hasattr(client, "chat_multi"):
            if isinstance(client, FailoverAIClient):
                return await client.chat_multi(
                    messages,
                    temperature=temperature,
                    _extra_kwargs_builder=lambda m: build_low_thinking_kwargs(
                        m, json_mode=json_mode
                    ),
                )
            extra = build_low_thinking_kwargs(model_name, json_mode=json_mode)
            if extra:
                try:
                    return await client.chat_multi(messages, temperature=temperature, **extra)
                except Exception as exc:
                    msg = str(exc).lower()
                    if any(k in msg for k in _UNSUPPORTED_EXTRA_MARKERS):
                        logger.info(
                            "轻量调用模型不支持低思考扩展参数，回退标准调用 model=%s scene=%s",
                            model_name,
                            scene or "-",
                        )
                        return await client.chat(
                            system_prompt, user_content, temperature=temperature
                        )
                    raise
        return await client.chat(system_prompt, user_content, temperature=temperature)


class AIClient:
    """OpenAI 协议兼容的 AI 客户端"""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        model: str = "",
        proxy: str = "",
        *,
        platform: str = "",
        scene: str = "",
        timeout: float | None = None,
    ):
        normalized_base_url = normalize_openai_base_url(base_url)
        resolved_timeout = (
            _DEFAULT_AI_TIMEOUT_SECONDS
            if timeout is None
            else max(5.0, float(timeout))
        )
        kwargs: dict = {
            "base_url": normalized_base_url,
            "api_key": (api_key or "").strip(),
            "timeout": resolved_timeout,
        }
        proxy_url = (proxy or "").strip()
        if proxy_url:
            kwargs["http_client"] = httpx.AsyncClient(
                proxy=proxy_url,
                timeout=resolved_timeout,
            )
        self.client = AsyncOpenAI(**kwargs)
        # 保留原始配置作为实例属性,供需要桥接到第三方 LLM 框架的 agent 使用
        # (e.g. TradingAgents 需要 base_url+api_key 重新构造 langchain 的 LLM)
        self.base_url = normalized_base_url
        self.api_key = (api_key or "").strip()
        self.model = model
        self.platform = platform or ""
        self.scene = scene or ""
        self.total_tokens_used = 0
        self.last_usage = None

    def _persist_usage(self, usage, *, messages=None, output_text: str | None = None) -> None:
        if not usage:
            return
        try:
            self.last_usage = normalize_provider_usage(usage, model=self.model)
            total = int(getattr(usage, "total_tokens", 0) or 0)
            self.total_tokens_used += total
            record_llm_usage(
                model=self.model,
                prompt_tokens=int(getattr(usage, "prompt_tokens", 0) or 0),
                completion_tokens=int(getattr(usage, "completion_tokens", 0) or 0),
                total_tokens=total,
                input_text=messages_to_input_text(messages) if messages is not None else None,
                output_text=output_text,
                scene=self.scene or None,
                platform=self.platform or None,
            )
        except Exception:  # noqa: BLE001
            logger.debug("token usage 回填失败", exc_info=True)

    async def chat(
        self,
        system_prompt: str,
        user_content: str,
        images: list[str] | None = None,
        temperature: float | None = 0.4,
    ) -> str:
        """
        调用 LLM 获取文本回复。

        Args:
            system_prompt: 系统提示词
            user_content: 用户输入内容
            images: 图片路径列表（用于多模态，可选）
            temperature: 生成温度
        """
        messages = [
            {"role": "system", "content": system_prompt},
        ]

        # 构建 user message
        if images:
            content_parts = [{"type": "text", "text": user_content}]
            for img_path in images:
                img_data = self._encode_image(img_path)
                if img_data:
                    content_parts.append({
                        "type": "image_url",
                        "image_url": {"url": f"data:image/png;base64,{img_data}"}
                    })
            messages.append({"role": "user", "content": content_parts})
        else:
            messages.append({"role": "user", "content": user_content})

        try:
            create_kwargs = {"model": self.model, "messages": messages}
            if temperature is not None:
                create_kwargs["temperature"] = temperature
            # OTel gen_ai span(默认关闭时为 no-op);token 用量在拿到 usage 后回填。
            with otel.llm_span(self.model, operation="chat") as _span:
                response = await self.client.chat.completions.create(**create_kwargs)
                content = response.choices[0].message.content or ""
                if response.usage:
                    _span.set_response(
                        model=getattr(response, "model", None) or self.model,
                        input_tokens=response.usage.prompt_tokens,
                        output_tokens=response.usage.completion_tokens,
                    )
                    self._persist_usage(response.usage, messages=messages, output_text=content)
                    logger.debug(
                        f"Token usage: {response.usage.prompt_tokens} + "
                        f"{response.usage.completion_tokens} = {response.usage.total_tokens}"
                    )
            return content

        except Exception as e:
            logger.error(f"AI 调用失败: {e}")
            raise

    async def chat_multi(
        self,
        messages: list[dict],
        temperature: float | None = 0.4,
        max_tokens: int | None = None,
        **extra,
    ) -> str:
        """
        多轮对话：传入完整 messages 列表。

        Args:
            messages: [{"role": "system"/"user"/"assistant", "content": "..."}]
            temperature: 生成温度；传 None 时不下发该参数
                （用于 failover 对"参数不兼容"错误的摘参重试）
            extra: 透传给 chat.completions.create 的额外参数（如 response_format）
        """
        try:
            create_kwargs: dict = {"model": self.model, "messages": messages, **extra}
            if temperature is not None:
                create_kwargs["temperature"] = temperature
            if max_tokens is not None:
                create_kwargs["max_tokens"] = max_tokens
            with otel.llm_span(self.model, operation="chat") as _span:
                response = await self.client.chat.completions.create(**create_kwargs)
                content = response.choices[0].message.content or ""
                if response.usage:
                    _span.set_response(
                        model=getattr(response, "model", None) or self.model,
                        input_tokens=response.usage.prompt_tokens,
                        output_tokens=response.usage.completion_tokens,
                    )
                    self._persist_usage(response.usage, messages=messages, output_text=content)
                    logger.debug(
                        f"Token usage: {response.usage.prompt_tokens} + "
                        f"{response.usage.completion_tokens} = {response.usage.total_tokens}"
                    )
            return content
        except Exception as e:
            # 降为 WARNING：上层 Failover 会再记切换日志；保持 ERROR 会把可恢复降级刷成故障风暴。
            logger.warning(f"AI 多轮对话调用失败: {e}")
            raise

    async def chat_with_tools(
        self,
        messages: list[dict],
        tools: list[dict],
        temperature: float | None = 0.4,
    ):
        """带 tool use 的对话调用，返回原始 message 对象。

        temperature 传 None 时不下发该参数（供 failover 摘参重试）。
        """
        try:
            create_kwargs: dict = {
                "model": self.model,
                "messages": messages,
                "tools": tools,
            }
            if temperature is not None:
                create_kwargs["temperature"] = temperature
            with otel.llm_span(self.model, operation="chat") as _span:
                response = await self.client.chat.completions.create(**create_kwargs)
                message = response.choices[0].message
                if response.usage:
                    _span.set_response(
                        model=getattr(response, "model", None) or self.model,
                        input_tokens=response.usage.prompt_tokens,
                        output_tokens=response.usage.completion_tokens,
                    )
                    self._persist_usage(
                        response.usage,
                        messages=messages,
                        output_text=getattr(message, "content", None) or "",
                    )
            return message
        except Exception as e:
            logger.error(f"AI tool use 调用失败: {e}")
            raise

    async def chat_stream(
        self,
        messages: list[dict],
        tools: list[dict] | None = None,
        temperature: float | None = 0.4,
        tool_choice: str | None = None,
    ):
        """流式对话通道（stream=True），支持可选 tool use。

        异步生成器，产出二元组事件：
        - ("token", str)：增量文本片段，边生成边产出；
        - ("message", dict)：流结束后产出一次完整消息，
          形如 {"content": 全量文本, "tool_calls": [{"id", "name", "arguments"}, ...]}，
          无工具调用时 tool_calls 为空列表。

        调用方（如 chat SSE 端点）根据 tool_calls 是否为空决定继续工具循环还是结束。
        """
        create_kwargs: dict = {
            "model": self.model,
            "messages": messages,
            "stream": True,
        }
        if temperature is not None:
            create_kwargs["temperature"] = temperature
        if tools:
            create_kwargs["tools"] = tools
        if tool_choice is not None:
            create_kwargs["tool_choice"] = tool_choice
        # OpenAI-compatible providers that support streaming usage return a
        # final usage-only chunk. Providers that reject this optional field
        # are retried without it below.
        create_kwargs["stream_options"] = {"include_usage": True}

        try:
            stream = await self.client.chat.completions.create(**create_kwargs)
        except Exception as e:
            message = str(e).lower()
            unsupported_stream_options = any(
                marker in message
                for marker in ("stream_options", "unsupported parameter", "unknown parameter")
            )
            if "stream_options" in create_kwargs and unsupported_stream_options:
                create_kwargs.pop("stream_options")
                try:
                    stream = await self.client.chat.completions.create(**create_kwargs)
                except Exception:
                    logger.error(f"AI 流式调用失败: {e}")
                    raise
            else:
                logger.error(f"AI 流式调用失败: {e}")
                raise

        content_parts: list[str] = []
        # OpenAI 流式协议下 tool_calls 按 index 分片下发（arguments 逐段拼接）
        tool_calls_acc: dict[int, dict] = {}
        provider_usage = None

        async for chunk in stream:
            # 部分兼容服务会在末尾单发一个只含 usage 的 chunk
            usage = getattr(chunk, "usage", None)
            if usage:
                provider_usage = usage
            if not chunk.choices:
                continue
            delta = chunk.choices[0].delta
            if delta is None:
                continue
            if delta.content:
                content_parts.append(delta.content)
                yield ("token", delta.content)
            for tc in delta.tool_calls or []:
                acc = tool_calls_acc.setdefault(
                    tc.index, {"id": "", "name": "", "arguments": ""}
                )
                if tc.id:
                    acc["id"] = tc.id
                if tc.function:
                    if tc.function.name:
                        acc["name"] = tc.function.name
                    if tc.function.arguments:
                        acc["arguments"] += tc.function.arguments

        full_content = "".join(content_parts)
        if provider_usage:
            self._persist_usage(provider_usage, messages=messages, output_text=full_content)
        yield (
            "message",
            {
                "content": full_content,
                "tool_calls": [tool_calls_acc[i] for i in sorted(tool_calls_acc)],
                "usage": self.last_usage.model_dump(mode="json") if self.last_usage else None,
            },
        )

    async def list_models(self) -> list[str]:
        """通过 OpenAI 兼容的 /v1/models 拉取可用模型 id 列表。"""
        resp = await self.client.models.list()
        return sorted(m.id for m in resp.data)

    def _encode_image(self, image_path: str) -> str | None:
        """将图片文件编码为 base64"""
        path = Path(image_path)
        if not path.exists():
            logger.warning(f"图片不存在: {image_path}")
            return None
        with open(path, "rb") as f:
            return base64.b64encode(f.read()).decode("utf-8")
