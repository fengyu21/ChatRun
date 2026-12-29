import json

import httpx
import pytest
from app.agent.model import OpenAIChatModel
from app.agent.model_wire import (
    INPUT_ESTIMATOR,
    INPUT_METER_VERSION,
    input_size,
    input_usage,
    model_input,
    utf8_input_estimate,
    utf8_wire_estimate,
    wire_input_size,
)
from app.config import Settings
from app.contracts import ContextMessage, ModelRequest, ModelResponse, ToolCall, ToolResult
from app.workspace.reports import Reports
from conftest import (
    StubModel,
    chat_chunk,
    conversation,
    running_app,
    sse_response,
    submit,
    wait_run,
)


def test_conservative_input_measurement_separates_characters_bytes_and_usage():
    call = ToolCall(id="c1", name="read_document", arguments={"file_id": "file_1"})
    result = ToolResult(tool_call_id=call.id, name=call.name, result={"text": '说明: "路径\\代码"'})
    request = ModelRequest(
        messages=[
            ContextMessage(role="user", content="Summarize the report. 给出要点。"),
            ContextMessage(role="assistant", tool_calls=[call]),
            ContextMessage(role="tool", tool_result=result),
        ]
    )
    size = input_size(request)
    assert size.characters < size.wire_bytes
    assert 0 < size.estimated_tokens < size.wire_bytes
    assert size.estimated_tokens == wire_input_size(model_input(request)).estimated_tokens
    assert utf8_input_estimate(request) == size.wire_bytes + 8 * 4
    assert input_usage(size.estimated_tokens, None)["underestimate_tokens"] is None
    assert (
        input_usage(size.estimated_tokens, size.estimated_tokens + 5)["underestimate_tokens"] == 5
    )


@pytest.mark.parametrize("provider_tokens", [None, 1800])
async def test_step_compares_the_sent_request_with_its_provider_usage(tmp_path, provider_tokens):
    sent = []

    def handle(request):
        sent.append(json.loads(request.content))
        chunks = [chat_chunk({"content": "Summary."}), chat_chunk(finish="stop")]
        if provider_tokens is not None:
            chunks.append(
                chat_chunk(
                    usage=dict(
                        prompt_tokens=provider_tokens,
                        completion_tokens=2,
                        total_tokens=provider_tokens + 2,
                    )
                )
            )
        return sse_response(chunks)

    settings = Settings(
        model_base_url="http://model.test/v1", model_api_key="test", model_name="fixture"
    )
    model = OpenAIChatModel(settings, transport=httpx.MockTransport(handle))
    try:
        async with running_app(tmp_path, model=model, model_name=settings.model_name) as (
            api,
            client,
        ):
            room = await conversation(client)
            accepted = await submit(client, room, 'Explain "x\\y" in Chinese. 说明。')
            rid = accepted.json()["run_id"]
            assert (await wait_run(client, rid))["state"] == "succeeded"
            (step,) = await api.state.store.list_steps(rid)
            (body,) = sent
            wire = {key: body[key] for key in ("messages", "tools") if key in body}
            size = wire_input_size(wire)
            expected = input_usage(
                size.estimated_tokens,
                provider_tokens,
                model=body["model"],
                raw_estimate=size.estimated_tokens,
                calibration_scale=1.0,
                utf8_estimate=utf8_wire_estimate(wire),
            )
            assert expected["estimator"] == INPUT_ESTIMATOR
            assert expected["version"] == INPUT_METER_VERSION
            assert step["usage"]["input_measurement"] == expected
    finally:
        await model.close()


@pytest.mark.parametrize("oversized", [False, True])
async def test_tool_batch_checks_room_for_report_before_staging(tmp_path, monkeypatch, oversized):
    staged = []
    stage_report = Reports.stage_report

    async def track_stage(workspace, context, name, content):
        staged.append(context.tool_call_id)
        return await stage_report(workspace, context, name, content)

    class ReportModel(StubModel):
        async def complete(self, context):
            if context.tool_results:
                assert [tool.tool_call_id for tool in context.tool_results] == ["search", "report"]
                return ModelResponse(text="The report is ready.")
            return ModelResponse(
                tool_calls=[
                    ToolCall(id="search", name="web_search", arguments={"query": "example"}),
                    ToolCall(
                        id="report",
                        name="create_report",
                        arguments={
                            "title": "Summary",
                            "markdown": '段落 "引用"\n' * (1400 if oversized else 5),
                        },
                    ),
                ]
            )

    monkeypatch.setattr(Reports, "stage_report", track_stage)
    async with running_app(tmp_path, model=ReportModel(), model_context_tokens=16_000) as (
        api,
        client,
    ):
        room = await conversation(client)
        sent = await submit(client, room, "Search and create a downloadable report")
        assert sent.status_code == 202, sent.text
        rid = sent.json()["run_id"]
        run = await wait_run(client, rid)
        if oversized:
            assert run["state"] == "failed" and run["error"]["code"] == "context_too_large"
            assert not staged
            model, *pending = await api.state.store.list_steps(rid)
            assert model["kind"] == "model"
            assert [row["tool_call_id"] for row in pending] == ["search", "report"]
            for row in pending:
                assert row["state"] == "failed" and row["parent_step_id"] == model["id"]
                assert row["attempt"] == 0 and row["started_at"] is None
                assert row["output"] is None and row["attempt_token"] is None
        else:
            assert run["state"] == "succeeded", run
            assert staged == ["report"]
