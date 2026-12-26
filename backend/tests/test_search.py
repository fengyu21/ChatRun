import json
from dataclasses import replace

import httpx
import pytest
from app.agent.model_wire import INPUT_METER_VERSION, estimate_tool_message_tokens
from app.agent.tools import ToolExecutionContext, ToolRegistry
from app.agent.web_search import TavilyWebSearch, register_web_search
from app.api import create_app
from app.auth import FakeIdentity
from app.contracts import ExecutionError, ModelResponse
from conftest import StubModel, conversation, database_settings, submit, wait_run


@pytest.mark.parametrize("key", ["", "fixture-key"])
async def test_model_sees_search_only_when_configured(tmp_path, key):
    settings = replace(await database_settings(tmp_path), tavily_api_key=key)
    names = (
        ["web_search", "read_document", "create_report", "create_task"]
        if key
        else ["read_document", "create_report", "create_task"]
    )
    if settings.memory_enabled:
        names.append("manage_memory")

    class ChatModel(StubModel):
        async def complete(self, context):
            assert [tool.name for tool in context.tools] == names
            return ModelResponse(text="收到。")

    api = create_app(settings, model=ChatModel(), identity=FakeIdentity(), embedded_worker=True)
    async with api.router.lifespan_context(api):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api), base_url="http://test"
        ) as http:
            conv = await conversation(http)
            accepted = await submit(http, conv, "你好")
            assert accepted.status_code == 202
            result = await wait_run(http, accepted.json()["run_id"])
            assert result["state"] == "succeeded"


async def test_tavily_http_adapter_normalizes_results_and_authenticates():
    def response(request):
        assert request.url.host == "api.tavily.com"
        assert request.url.path == "/search"
        assert request.headers["Content-Type"] == "application/json"
        body = request.read()
        assert b'"query":"P0 query"' in body
        assert b'"api_key":"test-token"' in body
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "title": "Example",
                        "url": "https://example.com",
                        "content": "Result text",
                    }
                ]
            },
        )

    adapter = TavilyWebSearch("test-token", transport=httpx.MockTransport(response))
    result = await adapter.search("P0 query")
    assert result.hits[0].title == "Example" and result.hits[0].snippet == "Result text"
    assert result.truncated is False


@pytest.mark.parametrize(
    ("max_chars", "result_budget"), [(16_000, None), (120, None), (16_000, 1000)]
)
async def test_web_search_truncates_to_serialized_result_budget(max_chars, result_budget):
    snippet = '\n"\\雪' * 500
    rows = [
        {
            "title": f"Source {index} " + "文" * 140,
            "url": f"https://example.com/{index}",
            "content": snippet,
        }
        for index in range(5)
    ]
    search = TavilyWebSearch(
        "fixture-key",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"results": rows})),
    )
    registry = ToolRegistry(max_result_chars=max_chars)
    register_web_search(registry, search)
    context = ToolExecutionContext("run-test", "step-test", "call-test", "tenant-a", "user-a")
    if result_budget is not None:
        context = replace(
            context, input_meter_version=INPUT_METER_VERSION, result_budget=result_budget
        )

    tool_result = await registry.dispatch("web_search", {"query": "budget"}, context)

    payload = tool_result.result
    assert tool_result.trusted is False
    assert payload["truncated"] is True
    assert len(json.dumps(payload, ensure_ascii=False)) <= max_chars
    if result_budget is not None:
        assert estimate_tool_message_tokens(tool_result) <= result_budget
        first = payload["hits"][0]
        assert first["url"] == rows[0]["url"]
        assert 0 < len(first["snippet"]) < len(snippet)
        assert snippet.startswith(first["snippet"])
    elif max_chars == 120:
        assert payload["hits"] == []
    else:
        hits = payload["hits"]
        assert len(hits) == len(rows)
        assert [(hit["title"], hit["url"]) for hit in hits] == [
            (row["title"], row["url"]) for row in rows
        ]
        assert all(hit["snippet"] == snippet for hit in hits[:-1])
        assert 0 < len(hits[-1]["snippet"]) < len(snippet)
        assert snippet.startswith(hits[-1]["snippet"])


@pytest.mark.parametrize(
    "status,category,retryable",
    [
        (429, "upstream_transient", True),
        (503, "upstream_transient", True),
        (401, "upstream_permanent", False),
        (400, "upstream_permanent", False),
    ],
)
async def test_tavily_http_error_classification(status, category, retryable):
    adapter = TavilyWebSearch(
        "secret", transport=httpx.MockTransport(lambda _: httpx.Response(status))
    )
    with pytest.raises(ExecutionError) as raised:
        await adapter.search("hello")
    assert raised.value.error.category == category
    assert raised.value.error.retryable == retryable
    assert "secret" not in raised.value.error.message


async def test_tavily_network_timeout_is_transient():
    def timeout(request):
        raise httpx.ReadTimeout("sensitive-detail", request=request)

    adapter = TavilyWebSearch("secret", transport=httpx.MockTransport(timeout))
    with pytest.raises(ExecutionError) as raised:
        await adapter.search("hi")
    assert raised.value.error.code == "search_transport" and raised.value.error.retryable


@pytest.mark.parametrize("data", [None, {}, {"results": "invalid"}])
async def test_tavily_bad_payload_is_tool_error(data):
    adapter = TavilyWebSearch(
        "secret", transport=httpx.MockTransport(lambda _: httpx.Response(200, json=data))
    )
    with pytest.raises(ExecutionError) as raised:
        await adapter.search("hi")
    assert raised.value.error.category == "tool_error"


async def test_tavily_empty_results_are_valid():
    adapter = TavilyWebSearch(
        "secret",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"results": []})),
    )
    assert not (await adapter.search("hi")).hits


async def test_tavily_response_byte_limit():
    adapter = TavilyWebSearch(
        "secret",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"x" * 1_000_001)),
    )
    with pytest.raises(ExecutionError) as raised:
        await adapter.search("hi")
    assert raised.value.error.code == "search_result_too_large"


def test_real_search_requires_explicit_key():
    with pytest.raises(ValueError, match="TAVILY_API_KEY"):
        TavilyWebSearch("")
