import json

import httpx
import pytest
from app.agent.model import OpenAIChatModel
from app.agent.tools import (
    ToolDefinition,
    ToolExecutionContext,
    ToolRegistry,
    ToolResultProcessor,
)
from app.contracts import StrictModel
from conftest import (
    chat_chunk,
    conversation,
    headers,
    parse_sse,
    running_app,
    sse_response,
    submit,
    wait_run,
)
from test_model import model_settings


@pytest.mark.parametrize("policy", ["p1", "rolling"])
async def test_sdk_omits_tools_after_last_allowed_call(tmp_path, policy):
    requests = []

    def respond(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            assert body["tools"][0]["function"]["name"] == "web_search"
            assert "Tool calls remaining in this run: 1." in body["messages"][1]["content"]
            assert body["messages"][1]["role"] == "user"
            return sse_response(
                [
                    chat_chunk(
                        {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "last-search",
                                    "type": "function",
                                    "function": {
                                        "name": "web_search",
                                        "arguments": '{"query":"Python asyncio documentation"}',
                                    },
                                }
                            ]
                        }
                    ),
                    chat_chunk(finish="tool_calls"),
                ]
            )
        assert "tools" not in body
        assert "Tool calls remaining in this run: 0." in body["messages"][1]["content"]
        tool_message = body["messages"][-1]
        assert tool_message["role"] == "tool" and tool_message["tool_call_id"] == "last-search"
        assert json.loads(tool_message["content"])["trusted"] is False
        return sse_response(
            [chat_chunk({"content": "References checked."}), chat_chunk(finish="stop")]
        )

    model = OpenAIChatModel(model_settings(), transport=httpx.MockTransport(respond))
    async with running_app(
        tmp_path / "budget", model=model, max_tool_calls=1, context_policy=policy
    ) as (api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv)).json()["run_id"]
        assert (await wait_run(client, run_id))["state"] == "succeeded"
        steps = await api.state.store.list_steps(run_id)
        assert [step["kind"] for step in steps] == ["model", "tool", "model"]
        assert len(requests) == 2


class EchoResult(StrictModel):
    text: str


class EchoArguments(StrictModel):
    query: str


async def test_new_tool_runs_without_modifying_agent_loop_and_preamble_is_saved(tmp_path):
    contexts, requests = [], []

    async def echo(arguments, context):
        contexts.append(context)
        return EchoResult(text=arguments.query)

    registry = ToolRegistry()
    registry.register(
        ToolDefinition(
            name="echo",
            description="Echo a string",
            input_model=EchoArguments,
            output_model=EchoResult,
            handler=echo,
        )
    )

    def respond(request):
        body = json.loads(request.content)
        requests.append(body)
        assert body["tools"][0]["function"]["name"] == "echo"
        if body["messages"][-1]["role"] != "tool":
            return sse_response(
                [
                    chat_chunk({"content": "Checking. "}),
                    chat_chunk(
                        {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "echo-call",
                                    "type": "function",
                                    "function": {"name": "echo", "arguments": '{"query":"hello"}'},
                                }
                            ]
                        }
                    ),
                    chat_chunk(finish="tool_calls"),
                ]
            )
        assistant, tool = body["messages"][-2:]
        assert assistant["role"] == "assistant" and assistant["tool_calls"][0]["id"] == "echo-call"
        assert tool["tool_call_id"] == "echo-call"
        payload = json.loads(tool["content"])
        assert payload["trusted"] is False and payload["result"] == {"text": "hello"}
        return sse_response([chat_chunk({"content": "Done."}), chat_chunk(finish="stop")])

    model = OpenAIChatModel(model_settings(), transport=httpx.MockTransport(respond))
    async with running_app(tmp_path / "echo", model=model, tools=registry) as (api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv)).json()["run_id"]
        assert (await wait_run(client, run_id))["state"] == "succeeded"
        steps = await api.state.store.list_steps(run_id)
        assert [step["kind"] for step in steps] == ["model", "tool", "model"]
        assert steps[1]["tool_name"] == "echo" and steps[1]["tool_call_id"] == "echo-call"
        assert contexts[0].tenant_id == "tenant-a" and contexts[0].user_id == "user-a"
        assert contexts[0].run_id == run_id and contexts[0].step_id == steps[1]["id"]
        events = parse_sse((await client.get(f"/runs/{run_id}/events", headers=headers())).text)
        messages = (await client.get(f"/conversations/{conv}/messages", headers=headers())).json()[
            "messages"
        ]
        assert messages[-1]["content"] == "Checking. Done."
        assert events[-1]["data"]["message_id"] == messages[-1]["id"]
        assert not any(event["type"] == "message.delta" for event in events)
    assert len(requests) == 2


def test_registry_rejects_duplicate_names():
    async def echo(arguments, _context):
        return EchoResult(text=arguments.query)

    registry = ToolRegistry()
    definition = ToolDefinition(
        name="echo",
        description="Echo",
        input_model=EchoArguments,
        output_model=EchoResult,
        handler=echo,
    )
    registry.register(definition)
    with pytest.raises(ValueError, match="Duplicate tool"):
        registry.register(definition)


async def test_execution_keeps_raw_result_and_call_ownership_separate_from_model_view():
    async def echo(arguments, _context):
        return EchoResult(text=arguments.query)

    registry = ToolRegistry()
    registry.register(
        ToolDefinition(
            name="echo",
            description="Echo",
            input_model=EchoArguments,
            output_model=EchoResult,
            handler=echo,
        )
    )
    context = ToolExecutionContext(
        run_id="run-test",
        step_id="step-test",
        tool_call_id="call-test",
        tenant_id="tenant-a",
        user_id="user-a",
    )
    execution = await registry.execute("echo", {"query": "original"}, context)
    assert execution.context is context
    assert execution.raw_result == {"text": "original"}
    view = execution.to_tool_result()
    view.result["text"] = "changed"
    assert execution.raw_result == {"text": "original"}
    passthrough = await registry.dispatch("echo", {"query": "original"}, context)
    assert passthrough.model_dump() == {
        "tool_call_id": "call-test",
        "name": "echo",
        "result": {"text": "original"},
        "trusted": False,
    }


async def test_result_processor_contract_can_use_question_without_replacing_raw_output():
    async def echo(arguments, _context):
        return EchoResult(text=arguments.query)

    class QuestionProcessor:
        async def process(self, execution, question):
            assert execution.raw_result == {"text": "original"}
            return {"answer": question, "evidence": {"items": [execution.raw_result["text"]]}}

    registry = ToolRegistry()
    registry.register(
        ToolDefinition(
            name="echo",
            description="Echo",
            input_model=EchoArguments,
            output_model=EchoResult,
            handler=echo,
        )
    )
    context = ToolExecutionContext(
        run_id="run-test",
        step_id="step-test",
        tool_call_id="call-test",
        tenant_id="tenant-a",
        user_id="user-a",
    )
    execution = await registry.execute("echo", {"query": "original"}, context)
    processor: ToolResultProcessor = QuestionProcessor()
    processed = await processor.process(execution, "Which information matters?")
    view = execution.to_tool_result(result=processed)
    assert view.result["answer"] == "Which information matters?"
    assert view.tool_call_id == "call-test" and view.name == "echo" and view.trusted is False
    view.result["evidence"]["items"].append("changed")
    assert processed["evidence"]["items"] == ["original"]
    assert execution.raw_result == {"text": "original"}
    empty_view = execution.to_tool_result(result={})
    assert empty_view.result == {} and empty_view.trusted is False
