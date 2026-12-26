import asyncio
import json

import httpx
import pytest
from app.agent.model import OpenAIChatModel
from app.config import Settings
from app.contracts import (
    MAX_TOOL_BATCH,
    MAX_TOOL_BATCH_BYTES,
    ContextMessage,
    ModelDelta,
    ModelError,
    ModelRequest,
    ModelResponse,
    ToolSchema,
)
from conftest import chat_chunk, sse_response


def model_settings(**options):
    return Settings(
        model_base_url="http://model.test/v1",
        model_name="configured-model",
        model_api_key="private-test-key",
        **options,
    )


def request():
    return ModelRequest(messages=[ContextMessage(role="user", content="hello")])


@pytest.mark.parametrize("index", [2, MAX_TOOL_BATCH])
async def test_tool_batch_rejects_sparse_or_out_of_range_indices(index):
    chunks = [
        chat_chunk(
            {
                "tool_calls": [
                    {
                        "index": index,
                        "id": "call",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": "{}"},
                    },
                ]
            }
        ),
        chat_chunk(finish="tool_calls"),
    ]
    model = OpenAIChatModel(
        model_settings(),
        transport=httpx.MockTransport(lambda _: sse_response(chunks)),
    )
    with pytest.raises(ModelError) as raised:
        await collect(model)
    assert raised.value.error.code == "model_output_invalid"


async def test_aggregate_tool_fragment_limit_is_in_utf8_bytes():
    arguments = json.dumps({"markdown": "汉" * (MAX_TOOL_BATCH_BYTES // 9)}, ensure_ascii=False)
    fragments = [
        {
            "index": index,
            "id": f"report-{index}",
            "type": "function",
            "function": {"name": "create_report", "arguments": arguments},
        }
        for index in range(3)
    ]
    chunks = [chat_chunk({"tool_calls": fragments}), chat_chunk(finish="tool_calls")]
    model = OpenAIChatModel(
        model_settings(),
        transport=httpx.MockTransport(lambda _: sse_response(chunks)),
    )
    with pytest.raises(ModelError) as raised:
        await collect(model)
    assert raised.value.error.code == "model_output_invalid"
    assert raised.value.error.message == "Tool batch exceeds the response byte limit"


async def collect(model, context=None):
    try:
        return [item async for item in model.stream(context or request())]
    finally:
        await model.close()


async def test_chat_completions_sdk_uses_config_and_assembles_fragmented_tool_calls():
    captured = []

    def respond(http_request):
        assert http_request.url == "http://model.test/v1/chat/completions"
        assert http_request.headers["Authorization"] == "Bearer private-test-key"
        body = json.loads(http_request.content)
        captured.append(body)
        return sse_response(
            [
                chat_chunk({"content": "Searching."}),
                chat_chunk(
                    {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call-1",
                                "type": "function",
                                "function": {"name": "lookup", "arguments": '{"query":'},
                            }
                        ]
                    }
                ),
                chat_chunk({"tool_calls": [{"index": 0, "function": {"arguments": '"hello"}'}}]}),
                chat_chunk(finish="tool_calls"),
                chat_chunk(usage=dict(prompt_tokens=11, completion_tokens=7, total_tokens=18)),
            ]
        )

    context = request()
    context.tools = [
        ToolSchema(name="lookup", description="Lookup references", parameters={"type": "object"})
    ]
    model = OpenAIChatModel(model_settings(), transport=httpx.MockTransport(respond))
    events = await collect(model, context)
    assert events[0] == ModelDelta(text="Searching.")
    assert isinstance(events[-1], ModelResponse)
    assert events[-1].tool_calls[0].arguments == {"query": "hello"}
    assert events[-1].usage.total_tokens == 18
    assert captured[0]["model"] == "configured-model" and captured[0]["stream"] is True
    assert captured[0]["stream_options"] == {"include_usage": True}
    assert captured[0]["tools"][0]["function"]["name"] == "lookup"
    assert captured[0]["messages"][0]["role"] == "system"


@pytest.mark.parametrize("enabled", [True, False])
async def test_stream_usage_can_be_disabled_and_missing_usage_never_replays(enabled):
    sent = []

    def respond(http_request):
        sent.append(json.loads(http_request.content))
        return sse_response([chat_chunk({"content": "ok"}), chat_chunk(finish="stop")])

    model = OpenAIChatModel(
        model_settings(model_stream_usage=enabled), transport=httpx.MockTransport(respond)
    )
    events = await collect(model)
    assert len(sent) == 1 and events[-1].usage is None
    if enabled:
        assert sent[0]["stream_options"] == {"include_usage": True}
    else:
        assert "stream_options" not in sent[0]


@pytest.mark.parametrize("limit", [8_000, 9_000])
async def test_model_output_character_limit_uses_settings(limit):
    text = "x" * 8_500
    chunks = [chat_chunk({"content": text}), chat_chunk(finish="stop")]
    model = OpenAIChatModel(
        model_settings(max_output_chars=limit),
        transport=httpx.MockTransport(lambda _: sse_response(chunks)),
    )
    if len(text) <= limit:
        assert (await collect(model))[-1].text == text
    else:
        with pytest.raises(ModelError) as raised:
            await collect(model)
        assert raised.value.error.code == "output_too_large"


@pytest.mark.parametrize(
    "status,category,retryable",
    [
        (401, "upstream_permanent", False),
        (403, "upstream_permanent", False),
        (429, "upstream_transient", True),
        (503, "upstream_transient", True),
    ],
)
async def test_sdk_errors_are_safe_and_requests_are_not_retried(status, category, retryable):
    calls = []

    def respond(http_request):
        calls.append(http_request)
        return httpx.Response(status, json={"error": {"message": "private-provider-secret"}})

    model = OpenAIChatModel(model_settings(), transport=httpx.MockTransport(respond))
    with pytest.raises(ModelError) as raised:
        await collect(model)
    assert len(calls) == 1
    assert raised.value.error.category == category
    assert raised.value.error.retryable is retryable
    assert "private" not in raised.value.error.message


@pytest.mark.parametrize(
    "chunks,code",
    [
        ([chat_chunk({"content": "partial"})], "model_output_invalid"),
        (
            [chat_chunk({"content": "partial"}), chat_chunk(finish="length")],
            "model_output_truncated",
        ),
        ([chat_chunk(finish="content_filter")], "model_output_invalid"),
        ([chat_chunk({"refusal": "cannot comply"})], "model_refusal"),
        ([chat_chunk(finish="stop")], "model_output_invalid"),
    ],
)
async def test_incomplete_or_invalid_streams_do_not_report_success(chunks, code):
    model = OpenAIChatModel(
        model_settings(), transport=httpx.MockTransport(lambda _: sse_response(chunks))
    )
    with pytest.raises(ModelError) as raised:
        await collect(model)
    assert raised.value.error.code == code


@pytest.mark.parametrize("raw", ["not-json", "[]"])
async def test_invalid_tool_argument_wire_is_preserved_for_runtime_validation(raw):
    chunks = [
        chat_chunk(
            {
                "tool_calls": [
                    {"index": 0, "id": "call", "function": {"name": "lookup", "arguments": raw}}
                ]
            }
        ),
        chat_chunk(finish="tool_calls"),
    ]
    model = OpenAIChatModel(
        model_settings(), transport=httpx.MockTransport(lambda _: sse_response(chunks))
    )
    response = (await collect(model))[-1]
    (call,) = response.tool_calls
    assert call.id == "call" and call.invalid_arguments == raw and call.arguments == {}


async def test_tokens_are_available_before_upstream_finishes_and_close_releases_stream():
    release, closed = asyncio.Event(), asyncio.Event()

    class GatedStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield ("data: " + json.dumps(chat_chunk({"content": "early"})) + "\n\n").encode()
            await release.wait()
            yield ("data: " + json.dumps(chat_chunk(finish="stop")) + "\n\n").encode()

        async def aclose(self):
            closed.set()

    model = OpenAIChatModel(
        model_settings(),
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                200, headers={"Content-Type": "text/event-stream"}, stream=GatedStream()
            )
        ),
    )
    stream = model.stream(request())
    try:
        assert await asyncio.wait_for(anext(stream), 1) == ModelDelta(text="early")
        assert not release.is_set()
        await stream.aclose()
        assert closed.is_set()
    finally:
        await model.close()


@pytest.mark.parametrize(
    ("failure", "code"),
    [(httpx.ReadError, "model_transport"), (httpx.ReadTimeout, "model_timeout")],
)
async def test_midstream_disconnect_is_a_retryable_failure_not_a_completed_answer(failure, code):
    class BrokenStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield ("data: " + json.dumps(chat_chunk({"content": "partial"})) + "\n\n").encode()
            raise failure("private-network-detail")

    model = OpenAIChatModel(
        model_settings(),
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                200, headers={"Content-Type": "text/event-stream"}, stream=BrokenStream()
            )
        ),
    )
    with pytest.raises(ModelError) as raised:
        await collect(model)
    assert raised.value.error.code == code
    assert raised.value.error.retryable is True
    assert "private" not in raised.value.error.message


def test_real_model_requires_explicit_configuration_and_no_fake_fallback():
    with pytest.raises(ValueError, match="OPENAI_BASE_URL"):
        OpenAIChatModel(Settings())
    with pytest.raises(ValueError, match="API base"):
        OpenAIChatModel(
            Settings(
                model_base_url="http://model.test/v1/chat/completions",
                model_name="test",
                model_api_key="test",
            )
        )


@pytest.mark.parametrize("delta", [{}, {"content": ""}])
async def test_usage_trailer_can_contain_an_empty_choice_after_completion(delta):
    trailer = chat_chunk(delta)
    trailer["usage"] = dict(prompt_tokens=11, completion_tokens=7, total_tokens=18)
    chunks = [chat_chunk({"content": "connected"}), chat_chunk(finish="stop"), trailer]
    model = OpenAIChatModel(
        model_settings(), transport=httpx.MockTransport(lambda _: sse_response(chunks))
    )
    events = await collect(model)
    assert events == [
        ModelDelta(text="connected"),
        ModelResponse(
            text="connected", usage=dict(input_tokens=11, output_tokens=7, total_tokens=18)
        ),
    ]


@pytest.mark.parametrize(
    "delta,finish,with_usage",
    [
        ({"content": "unexpected"}, None, True),
        (
            {
                "tool_calls": [
                    {
                        "index": 0,
                        "id": "late-call",
                        "function": {
                            "name": "lookup",
                            "arguments": "{}",
                        },
                    }
                ]
            },
            None,
            True,
        ),
        ({"refusal": "late refusal"}, None, True),
        ({}, "length", True),
        ({}, "stop", True),
        ({}, None, False),
    ],
)
async def test_usage_trailer_does_not_allow_content_calls_or_changed_completion(
    delta, finish, with_usage
):
    trailer = chat_chunk(delta, finish=finish)
    if with_usage:
        trailer["usage"] = dict(prompt_tokens=11, completion_tokens=7, total_tokens=18)
    chunks = [chat_chunk({"content": "connected"}), chat_chunk(finish="stop"), trailer]
    model = OpenAIChatModel(
        model_settings(), transport=httpx.MockTransport(lambda _: sse_response(chunks))
    )
    with pytest.raises(ModelError) as raised:
        await collect(model)
    assert raised.value.error.code == "model_output_invalid"
