import json
import logging
from collections.abc import AsyncIterator
from urllib.parse import urlsplit

import httpx
from openai import APIConnectionError, APIError, APIStatusError, APITimeoutError, AsyncOpenAI
from pydantic import ValidationError

from app.agent.model_wire import INPUT_ESTIMATOR, model_input
from app.agent.retry import retry_after
from app.config import Settings
from app.contracts import (
    MAX_TOOL_BATCH,
    MAX_TOOL_BATCH_BYTES,
    ModelDelta,
    ModelError,
    ModelRequest,
    ModelResponse,
    ModelUsage,
    ToolCall,
)

logger = logging.getLogger(__name__)


class OpenAIChatModel:
    def __init__(self, settings: Settings, *, transport: httpx.AsyncBaseTransport | None = None):
        if not settings.model_base_url or not settings.model_name or not settings.model_api_key:
            raise ValueError("OPENAI_BASE_URL, OPENAI_MODEL and OPENAI_API_KEY are required")
        url = urlsplit(settings.model_base_url)
        if url.scheme not in {"http", "https"} or not url.netloc or url.username or url.password:
            raise ValueError("OPENAI_BASE_URL must be an HTTP(S) API base without credentials")
        if url.path.rstrip("/").endswith("chat/completions") or url.query or url.fragment:
            raise ValueError("OPENAI_BASE_URL must be the API base, not /chat/completions")
        self.stream_usage = settings.model_stream_usage
        self.model_name = settings.model_name
        logger.info(
            "Input token metering model=%s estimator=%s calibration=online_usage_ema",
            self.model_name,
            INPUT_ESTIMATOR,
        )
        self.max_output_chars = settings.max_output_chars
        self.client = AsyncOpenAI(
            api_key=settings.model_api_key,
            base_url=settings.model_base_url,
            max_retries=0,
            timeout=settings.model_timeout,
            http_client=httpx.AsyncClient(transport=transport, timeout=settings.model_timeout),
        )

    async def close(self):
        await self.client.close()

    @staticmethod
    def _invalid(message="Model returned malformed output"):
        return ModelError(
            "openai-compatible", "upstream_permanent", "model_output_invalid", message
        )

    async def stream(self, request: ModelRequest) -> AsyncIterator[ModelDelta | ModelResponse]:
        char_limit = (
            request.config.max_output_tokens * 16
            if request.context_stats.get("summary")
            else self.max_output_chars
        )
        options = dict(
            model=request.config.model_name or self.model_name,
            stream=True,
            max_tokens=request.config.max_output_tokens,
            **model_input(request),
        )

        if self.stream_usage:
            options["stream_options"] = {"include_usage": True}

        stream = None
        try:
            stream = await self.client.chat.completions.create(**options)
            text_parts, fragments, finish, usage = [], {}, None, None
            text_size, tool_bytes = 0, 0
            async with stream:
                async for chunk in stream:
                    if chunk.usage is not None:
                        details = chunk.usage.prompt_tokens_details
                        cached = details.cached_tokens if details is not None else None
                        if cached is None:
                            cached = (chunk.usage.model_extra or {}).get("prompt_cache_hit_tokens")
                        if type(cached) is not int or not 0 <= cached <= chunk.usage.prompt_tokens:
                            cached = None
                        usage = ModelUsage(
                            input_tokens=chunk.usage.prompt_tokens,
                            output_tokens=chunk.usage.completion_tokens,
                            total_tokens=chunk.usage.total_tokens,
                            cached_input_tokens=cached,
                        )
                    if not chunk.choices:
                        continue
                    if len(chunk.choices) != 1 or chunk.choices[0].index != 0:
                        raise self._invalid()
                    choice = chunk.choices[0]
                    delta = choice.delta
                    if request.config.loop_closing and (
                        delta.tool_calls or choice.finish_reason == "tool_calls"
                    ):
                        if request.context_stats.get("summary"):
                            raise self._invalid("Tool calls are disabled during summarization")
                        raise ModelError(
                            "openai-compatible",
                            "limit",
                            "loop_detected",
                            "Model kept calling tools after loop correction",
                        )
                    if finish is not None:
                        trailer = delta.model_dump(exclude_none=True)
                        if (
                            chunk.usage is not None
                            and choice.finish_reason is None
                            and trailer in ({}, {"content": ""})
                        ):
                            continue
                        raise self._invalid()
                    if delta.refusal:
                        raise ModelError(
                            "openai-compatible",
                            "upstream_permanent",
                            "model_refusal",
                            "Model refused this request",
                        )
                    if delta.content:
                        text_size += len(delta.content)
                        if text_size > char_limit:
                            raise ModelError(
                                "openai-compatible",
                                "limit",
                                "output_too_large",
                                "Model output exceeds budget",
                            )
                        text_parts.append(delta.content)
                        yield ModelDelta(text=delta.content)
                    for fragment in delta.tool_calls or []:
                        if not 0 <= fragment.index < MAX_TOOL_BATCH:
                            raise self._invalid()
                        parts = fragments.setdefault(fragment.index, ([], [], []))
                        function = fragment.function
                        for destination, value in zip(
                            parts,
                            (
                                fragment.id,
                                function.name if function else None,
                                function.arguments if function else None,
                            ),
                            strict=True,
                        ):
                            if value:
                                tool_bytes += len(value.encode("utf-8"))
                                if tool_bytes > MAX_TOOL_BATCH_BYTES:
                                    raise self._invalid(
                                        "Tool batch exceeds the response byte limit"
                                    )
                                destination.append(value)
                    if choice.finish_reason is not None:
                        finish = choice.finish_reason
            if finish == "length":
                raise ModelError(
                    "openai-compatible",
                    "limit",
                    "model_output_truncated",
                    "Model reached its output token limit",
                )
            if finish not in {"stop", "tool_calls"} or (finish == "tool_calls") != bool(fragments):
                raise self._invalid("Model stream ended without a valid completion")
            if set(fragments) != set(range(len(fragments))):
                raise self._invalid("Tool indexes must form a complete batch")
            tool_calls = []
            for index in range(len(fragments)):
                call_id, name, raw = ("".join(parts) for parts in fragments[index])
                if len(raw) > (128_000 if name == "create_report" else 16_000):
                    raise self._invalid()
                try:
                    arguments = json.loads(raw)
                except (ValueError, RecursionError):
                    arguments = None
                if isinstance(arguments, dict):
                    tool_calls.append(ToolCall(id=call_id, name=name, arguments=arguments))
                else:
                    tool_calls.append(
                        ToolCall(
                            id=call_id,
                            name=name,
                            arguments={},
                            invalid_arguments=raw,
                        )
                    )
            if len({call.id for call in tool_calls}) != len(tool_calls):
                raise self._invalid("Duplicate tool call id in model response")
            text = "".join(text_parts) or None
            if not tool_calls and (text is None or not text.strip()):
                raise self._invalid("Model returned empty text")
            yield ModelResponse(text=text, tool_calls=tool_calls, finish_reason=finish, usage=usage)
        # HTTPX can time out after the SDK has returned the response stream.
        except (APITimeoutError, httpx.TimeoutException) as exc:
            raise ModelError(
                "openai-compatible",
                "upstream_transient",
                "model_timeout",
                "Model timed out",
                retryable=True,
                outcome_unknown=True,
            ) from exc
        except APIConnectionError as exc:
            raise ModelError(
                "openai-compatible",
                "upstream_transient",
                "model_transport",
                "Model network connection failed",
                retryable=True,
                outcome_unknown=True,
            ) from exc
        except APIStatusError as exc:
            if exc.code in {"context_length_exceeded", "context_window_exceeded"}:
                raise ModelError(
                    "openai-compatible",
                    "limit",
                    "model_context_rejected",
                    "Model service rejected the input context size",
                ) from exc
            transient = exc.status_code in {408, 409, 429} or exc.status_code >= 500
            raise ModelError(
                "openai-compatible",
                "upstream_transient" if transient else "upstream_permanent",
                "model_http_transient" if transient else "model_http_permanent",
                "Model service temporarily unavailable"
                if transient
                else "Model service rejected the request",
                retryable=transient,
                retry_after=retry_after(exc.response.headers.get("Retry-After")),
            ) from exc
        except APIError as exc:
            raise self._invalid("Model protocol error") from exc
        except (ValidationError, ValueError, TypeError, AttributeError, RecursionError) as exc:
            raise self._invalid() from exc
        except httpx.HTTPError as exc:
            raise ModelError(
                "openai-compatible",
                "upstream_transient",
                "model_transport",
                "Model response stream was interrupted",
                retryable=True,
                outcome_unknown=True,
            ) from exc
