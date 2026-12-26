import asyncio
import json

import httpx
import pytest
import sqlalchemy as sa
from app.agent.context import LOOP_CLOSE, PDF_METADATA, REVOKED_DOCUMENT
from app.agent.model import OpenAIChatModel
from app.agent.model_wire import model_input
from app.agent.runtime import AgentLoop
from app.agent.tools import ToolRegistry
from app.agent.web_search import register_web_search
from app.config import Settings
from app.contracts import ModelResponse, ToolCall
from app.db.execution import RunExecution
from app.db.schema import files, runs
from app.workspace.document_tools import register_document_tools
from conftest import (
    FakeWebSearch,
    StubModel,
    chat_chunk,
    conversation,
    headers,
    running_app,
    sse_response,
    submit,
    submit_with_headers,
    wait_run,
)
from test_file_upload_http import paper, pdf_upload
from test_run_inputs import supplement


@pytest.mark.parametrize("start_with_file", [False, True])
@pytest.mark.parametrize("followup_with_file", [False, True])
async def test_midrun_followup_preserves_exact_kv_cache_prefix(
    tmp_path, start_with_file, followup_with_file
):
    started, release = asyncio.Event(), asyncio.Event()
    requests = []

    class GatedToolModel(StubModel):
        async def complete(self, request):
            requests.append(request.model_copy(deep=True))
            if len(requests) == 1:
                started.set()
                await release.wait()
                return ModelResponse(
                    tool_calls=[
                        ToolCall(id="search-1", name="web_search", arguments={"query": "prefix"})
                    ]
                )
            return ModelResponse(text="Done.")

    async with running_app(tmp_path, model=GatedToolModel(), search=FakeWebSearch()) as (
        _api,
        client,
    ):
        room = await conversation(client)
        initial_id = None
        if start_with_file:
            up = await pdf_upload(client, paper("Initial document"), key="init-pdf")
            assert up.status_code == 201
            initial_id = up.json()["id"]
        sent = await submit_with_headers(
            client,
            room,
            "Initial question",
            headers(key="init-msg"),
            attachment_ids=[initial_id] if initial_id else [],
        )
        assert sent.status_code == 202
        rid = sent.json()["run_id"]
        await asyncio.wait_for(started.wait(), 5)

        extra_id = None
        if followup_with_file:
            up2 = await pdf_upload(client, paper("Followup document"), key="extra-pdf")
            assert up2.status_code == 201
            extra_id = up2.json()["id"]
        follow = await supplement(
            client,
            room,
            "Follow-up question",
            "follow-key",
            file_ids=[extra_id] if extra_id else [],
        )
        assert follow.status_code == 202
        release.set()
        assert (await wait_run(client, rid))["state"] == "succeeded"

    assert len(requests) == 2
    wire1, wire2 = model_input(requests[0]), model_input(requests[1])
    assert wire1["tools"] == wire2["tools"]
    assert wire1["messages"][0] == wire2["messages"][0]
    prefix_len = len(wire1["messages"])
    assert wire2["messages"][:prefix_len] == wire1["messages"]
    if followup_with_file:
        tail = wire2["messages"][prefix_len:]
        assert any(
            PDF_METADATA in (msg["content"] or "") and extra_id in (msg["content"] or "")
            for msg in tail
        )
        assert all(extra_id not in (msg["content"] or "") for msg in wire2["messages"][:prefix_len])


async def test_staged_report_readback_preserves_anchored_prefix(tmp_path):
    requests = []

    class ReportThenReadbackModel(StubModel):
        async def complete(self, request):
            requests.append(request.model_copy(deep=True))
            if len(requests) == 1:
                return ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="stage-report",
                            name="create_report",
                            arguments={"title": "Prefix Report", "markdown": "# Report body"},
                        )
                    ]
                )
            if len(requests) == 2:
                staged_id = request.tool_results[0].result["file_id"]
                return ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="read-report",
                            name="read_document",
                            arguments={"file_id": staged_id},
                        )
                    ]
                )
            return ModelResponse(text="Report staged and verified.")

    async with running_app(tmp_path, model=ReportThenReadbackModel()) as (_api, client):
        room = await conversation(client)
        up = await pdf_upload(client, paper("Source paper"), key="source-pdf")
        assert up.status_code == 201
        source_id = up.json()["id"]
        sent = await submit_with_headers(
            client,
            room,
            "Export a report.",
            headers(key="export-msg"),
            attachment_ids=[source_id],
        )
        assert sent.status_code == 202
        rid = sent.json()["run_id"]
        assert (await wait_run(client, rid))["state"] == "succeeded"

    assert len(requests) == 3
    wire1, wire2, wire3 = (model_input(req) for req in requests)
    assert wire1["tools"] == wire2["tools"] == wire3["tools"]
    assert wire1["messages"][0] == wire2["messages"][0] == wire3["messages"][0]
    assert wire2["messages"][: len(wire1["messages"])] == wire1["messages"]
    assert wire3["messages"][: len(wire2["messages"])] == wire2["messages"]

    staged_id = requests[1].tool_results[0].result["file_id"]
    assert all(staged_id not in (msg["content"] or "") for msg in wire1["messages"])
    assert requests[2].tool_results[-1].result["text"] == "# Report body"


@pytest.mark.parametrize("refuse", [False, True])
async def test_loop_closing_preserves_prefix_and_sets_tool_choice_none(tmp_path, refuse):
    sent_bodies = []

    def handle(request):
        body = json.loads(request.content)
        sent_bodies.append(body)
        if body.get("tool_choice") == "none":
            if refuse:
                return sse_response(
                    [
                        chat_chunk(
                            {
                                "tool_calls": [
                                    dict(
                                        index=0,
                                        id="refused-call",
                                        type="function",
                                        function=dict(
                                            name="web_search",
                                            arguments=json.dumps({"query": "same query"}),
                                        ),
                                    )
                                ]
                            }
                        ),
                        chat_chunk(finish="tool_calls"),
                    ]
                )
            return sse_response(
                [chat_chunk({"content": "Final direct answer."}), chat_chunk(finish="stop")]
            )
        return sse_response(
            [
                chat_chunk(
                    {
                        "tool_calls": [
                            dict(
                                index=0,
                                id=f"search-{len(sent_bodies)}",
                                type="function",
                                function=dict(
                                    name="web_search",
                                    arguments=json.dumps({"query": "same query"}),
                                ),
                            )
                        ]
                    }
                ),
                chat_chunk(finish="tool_calls"),
            ]
        )

    settings = Settings(
        model_base_url="http://model.test/v1", model_api_key="test", model_name="loop-kv-fixture"
    )
    model = OpenAIChatModel(settings, transport=httpx.MockTransport(handle))
    try:
        async with running_app(
            tmp_path,
            model=model,
            model_name=settings.model_name,
            search=FakeWebSearch(),
            loop_mode="enforce",
        ) as (_api, client):
            room = await conversation(client)
            accepted = await submit(client, room, "Repeat search until loop close.")
            rid = accepted.json()["run_id"]
            terminal = await wait_run(client, rid)
            if refuse:
                assert terminal["state"] == "failed"
                assert terminal["error"]["code"] == "loop_detected"
            else:
                assert terminal["state"] == "succeeded"

        assert len(sent_bodies) >= 2
        prev_body, closing_body = sent_bodies[-2], sent_bodies[-1]
        assert closing_body.get("tool_choice") == "none"
        assert "tool_choice" not in prev_body
        assert closing_body["tools"] == prev_body["tools"] and len(closing_body["tools"]) > 0
        assert closing_body["messages"][0] == prev_body["messages"][0]
        assert closing_body["messages"][: len(prev_body["messages"])] == prev_body["messages"]
        assert closing_body["messages"][-1]["role"] == "user"
        assert closing_body["messages"][-1]["content"] == LOOP_CLOSE.strip()
    finally:
        await model.close()


async def test_midrun_file_revocation_strips_both_anchored_and_appended_metadata(tmp_path):
    step1_started, step1_release = asyncio.Event(), asyncio.Event()
    step2_started, step2_release = asyncio.Event(), asyncio.Event()
    requests = []
    file_a_id = None

    class RevocationModel(StubModel):
        async def complete(self, request):
            requests.append(request.model_copy(deep=True))
            turn = len(requests)
            if turn == 1:
                step1_started.set()
                await step1_release.wait()
                return ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="read-a",
                            name="read_document",
                            arguments={"file_id": file_a_id, "page_range": {"start": 1, "end": 1}},
                        )
                    ]
                )
            if turn == 2:
                step2_started.set()
                await step2_release.wait()
                return ModelResponse(
                    tool_calls=[
                        ToolCall(id="search-b", name="web_search", arguments={"query": "check"})
                    ]
                )
            return ModelResponse(text="Handled revocation.")

    async with running_app(tmp_path, model=RevocationModel(), search=FakeWebSearch()) as (
        api,
        client,
    ):
        room = await conversation(client)
        up_a = await pdf_upload(client, paper("Secret A content"), key="rev-a")
        assert up_a.status_code == 201
        file_a_id = up_a.json()["id"]
        sent = await submit_with_headers(
            client, room, "Read file A", headers(key="rev-msg-1"), attachment_ids=[file_a_id]
        )
        assert sent.status_code == 202
        rid = sent.json()["run_id"]
        await asyncio.wait_for(step1_started.wait(), 5)

        up_b = await pdf_upload(client, paper("Secret B content"), key="rev-b")
        assert up_b.status_code == 201
        file_b_id = up_b.json()["id"]
        follow = await supplement(
            client, room, "Also consider B", "rev-msg-2", file_ids=[file_b_id]
        )
        assert follow.status_code == 202
        step1_release.set()

        await asyncio.wait_for(step2_started.wait(), 5)
        # Revoke BOTH anchored file A and appended file B before step 3.
        async with api.state.store.transaction() as db:
            await db.execute(
                files.update()
                .where(files.c.id.in_([file_a_id, file_b_id]))
                .values(state="uploading")
            )
        step2_release.set()
        assert (await wait_run(client, rid))["state"] == "succeeded"

    assert len(requests) == 3
    wire2, wire3 = model_input(requests[1]), model_input(requests[2])
    # Step 2 saw both A (anchored) and B (appended).
    assert any(file_a_id in (m["content"] or "") for m in wire2["messages"])
    assert any(file_b_id in (m["content"] or "") for m in wire2["messages"])
    # Step 3 must strip BOTH A and B from all metadata references and redact A's tool output.
    for msg in wire3["messages"]:
        content = msg["content"] or ""
        if msg["role"] == "tool":
            payload = json.loads(content)["result"]
            if payload.get("file_id") == file_a_id:
                assert payload == {"file_id": file_a_id, "warning": REVOKED_DOCUMENT}
        else:
            assert file_a_id not in content
            assert file_b_id not in content


async def test_takeover_restores_anchored_metadata_without_shifting_or_duplicating(
    tmp_path, monkeypatch
):
    requests = []
    step1_started, step1_release = asyncio.Event(), asyncio.Event()
    checkpointed_iter2 = asyncio.Event()

    class TakeoverModel(StubModel):
        async def complete(self, request):
            requests.append(request.model_copy(deep=True))
            if len(requests) == 1:
                step1_started.set()
                await step1_release.wait()
                return ModelResponse(
                    tool_calls=[
                        ToolCall(id="tk-search", name="web_search", arguments={"query": "takeover"})
                    ]
                )
            return ModelResponse(text="Recovered without duplicating metadata.")

    async def allowed():
        return None

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        up = await pdf_upload(client, paper("Original anchored PDF"), key="tk-pdf")
        assert up.status_code == 201
        anchored_id = up.json()["id"]
        sent = await submit_with_headers(
            client,
            room,
            "Analyze the initial PDF.",
            headers(key="tk-msg"),
            attachment_ids=[anchored_id],
        )
        assert sent.status_code == 202
        rid = sent.json()["run_id"]

        tools = ToolRegistry()
        register_document_tools(tools, store.workspace)
        register_web_search(tools, FakeWebSearch())
        model = TakeoverModel()
        agent1 = AgentLoop(store, model, tools, api.state.settings)

        original_checkpoint = RunExecution.checkpoint_model
        checkpoint_count = 0

        async def stop_after_second_checkpoint(self, *args, **kwargs):
            nonlocal checkpoint_count
            await original_checkpoint(self, *args, **kwargs)
            checkpoint_count += 1
            if checkpoint_count == 2:
                checkpointed_iter2.set()
                await asyncio.Future()

        monkeypatch.setattr(RunExecution, "checkpoint_model", stop_after_second_checkpoint)
        first_claim = await store.claim_run("worker-1", 30)
        task1 = asyncio.create_task(agent1.execute(first_claim, allowed))
        try:
            async with asyncio.timeout(5):
                await step1_started.wait()
            up2 = await pdf_upload(client, paper("Mid-run extra PDF"), key="tk-pdf-2")
            assert up2.status_code == 201
            extra_id = up2.json()["id"]
            follow = await supplement(
                client, room, "Also include the second PDF.", "tk-follow", file_ids=[extra_id]
            )
            assert follow.status_code == 202
            step1_release.set()
            async with asyncio.timeout(5):
                await checkpointed_iter2.wait()
        finally:
            task1.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task1

        monkeypatch.setattr(RunExecution, "checkpoint_model", original_checkpoint)
        async with store.transaction() as db:
            await db.execute(
                runs.update().where(runs.c.id == rid).values(lease_until=sa.func.clock_timestamp())
            )
        recovered = (await store.reap_expired("worker-2", 30)).run
        assert recovered["fencing_token"] == 2

        agent2 = AgentLoop(store, model, tools, api.state.settings)
        await agent2.execute(recovered, allowed)
        assert (await wait_run(client, rid))["state"] == "succeeded"

    assert len(requests) == 2
    wire1, wire2 = model_input(requests[0]), model_input(requests[1])
    assert wire1["tools"] == wire2["tools"]
    prefix_len = len(wire1["messages"])
    assert wire2["messages"][:prefix_len] == wire1["messages"]

    anchored_mentions = [
        msg for msg in wire2["messages"] if anchored_id in (msg["content"] or "")
    ]
    extra_mentions = [msg for msg in wire2["messages"] if extra_id in (msg["content"] or "")]
    assert len(anchored_mentions) == 1
    assert len(extra_mentions) == 1
    assert extra_id not in str(wire2["messages"][:prefix_len])
    assert PDF_METADATA in extra_mentions[0]["content"]
