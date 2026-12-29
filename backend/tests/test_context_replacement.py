import asyncio
import json

import httpx
import pytest
import sqlalchemy as sa
from app.agent.context import RunContext
from app.agent.model import OpenAIChatModel
from app.agent.runtime import AgentLoop
from app.agent.tools import ToolRegistry
from app.config import Settings
from app.contracts import ExecutionError, ModelDelta, ModelResponse, ToolCall, failure
from app.db.context_history import ContextHistory
from app.db.execution import RunExecution
from app.db.run_lease import RunLease
from app.db.schema import runs
from app.worker import running_worker
from app.workspace.document_tools import register_document_tools
from conftest import StubModel, auth, chat_chunk, conversation, running_app, sse_response, wait_run
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings, requires_redis
from test_chat_history import inspect_message, receipt
from test_context_compaction import is_summary, summary_segments
from test_file_upload_http import live_api


async def allowed():
    return None


# Keep the first business request below the trigger to isolate provider rejection.
REPLACEMENT_WINDOW = 32_768


async def seed_history(client, room, store, settings):
    for index in range(7):
        await receipt(client, room, f"Older case {index}: " + "!" * 1490, f"old-{index}")
        row = await store.claim_run("history-fixture", 30)
        context = await RunContext.load(store, StubModel(), ToolRegistry(), settings, row)
        step, request = await context.prepare_model_step(1, None)
        await RunExecution(store, row).checkpoint_model(step, request, context)
        await store.succeed_run(row, step, "Old answer")


def reply(text):
    return sse_response([chat_chunk({"content": text}), chat_chunk(finish="stop")])


def reject(code="context_length_exceeded"):
    return httpx.Response(400, json={"error": {"code": code, "message": "Fixture rejection"}})


@pytest.mark.parametrize(
    ("case", "loop_mode"),
    [
        ("shrink", "enforce"),
        ("shrink", "observe"),
        ("reject-again", "enforce"),
        ("no-savings", "enforce"),
        ("no-history", "enforce"),
        ("generic-400", "enforce"),
        ("truncated", "enforce"),
    ],
)
async def test_context_replacement_provider_contract(tmp_path, case, loop_mode):
    business, summaries = [], []
    summarizing, resume_summary = asyncio.Event(), asyncio.Event()

    async def respond(request):
        body = json.loads(request.content)
        if is_summary(body):
            summaries.append(body)
            if case == "shrink":
                summarizing.set()
                await resume_summary.wait()
            if case == "no-savings":
                # Repeating the actual selected range must never save space.
                replaced, _ = summary_segments(body)
                return reply("!".join(m["content"] for m in replaced) + "!" * 512)
            return reply("Condensed old history.")
        business.append(body)
        if case == "generic-400":
            return reject("invalid_request_error")
        if case == "truncated":
            return sse_response(
                [chat_chunk({"content": "Partial output"}), chat_chunk(finish="length")]
            )
        return reject() if len(business) == 1 or case == "reject-again" else reply("Answer")

    provider = OpenAIChatModel(
        Settings(model_base_url="http://model.test/v1", model_name="fixture", model_api_key="test"),
        transport=httpx.MockTransport(respond),
    )
    try:
        async with running_app(
            tmp_path,
            embedded_worker=False,
            loop_mode=loop_mode,
            model_context_tokens=REPLACEMENT_WINDOW,
        ) as (
            api,
            client,
        ):
            room = await conversation(client)
            store, settings = api.state.store, api.state.settings
            if case != "no-history":
                await seed_history(client, room, store, settings)
            mid = await receipt(client, room, "Current question", "current")
            rid = (await inspect_message(store, mid))["run_id"]
            async with running_worker(store, settings, model=provider):
                late = None
                if case == "shrink":
                    try:
                        async with asyncio.timeout(5):
                            await summarizing.wait()
                        late = await receipt(client, room, "Late supplement", "late")
                    finally:
                        resume_summary.set()
                terminal = await wait_run(client, rid)
                if late:
                    successor = (await inspect_message(store, late))["run_id"]
                    assert successor != rid
                    assert (await wait_run(client, successor))["state"] == "succeeded"
            trace, _ = await store.read_events(auth(), rid, 0)
            rows = await store.list_steps(rid)
            assert len([event for event in trace if event["type"] == "run.finished"]) == 1
            if case in {"generic-400", "truncated"}:
                assert len(rows) == 1 and len(business) == 1 and not summaries
                assert (
                    terminal["error"]["code"]
                    == {
                        "generic-400": "model_http_permanent",
                        "truncated": "model_output_truncated",
                    }[case]
                )
                return
            rejected, replacement = rows
            assert (
                rejected["state"] == "failed"
                and rejected["error"]["code"] == "model_context_rejected"
            )
            assert replacement["parent_step_id"] == rejected["id"]
            assert replacement["iteration"] == rejected["iteration"] + 1
            input_row = await inspect_message(store, mid)
            assert input_row["consumed_step_id"] == rejected["id"] and input_row["history_seq"]
            assert rejected["input_message_ids"] == [mid]
            assert [
                event["data"]["message_ids"] for event in trace if event["type"] == "inputs.applied"
            ] == [[mid]]
            assert len(summaries) == (0 if case == "no-history" else 1)
            if case == "no-savings":
                assert any(
                    event["type"] == "context.summary" and event["data"]["outcome"] == "generated"
                    for event in trace
                )
            if case == "shrink":
                assert terminal["state"] == "succeeded" and len(business) == 3
                original_stats = next(
                    event["data"]
                    for event in trace
                    if event["type"] == "context.stats" and event["step_id"] == rejected["id"]
                )
                assert original_stats["candidate_input_tokens"] < original_stats["waterline_tokens"]
                assert all(m["content"] != "Late supplement" for m in business[1]["messages"])
                assert any(m["content"] == "Late supplement" for m in business[2]["messages"])
                if loop_mode == "observe":
                    for sent in business[:2]:
                        assert any(
                            "Tool calls remaining in this run: 4." in (m["content"] or "")
                            for m in sent["messages"]
                        )
            else:
                assert (
                    terminal["state"] == "failed"
                    and terminal["error"]["code"] == "context_too_large"
                )
                assert len(business) == (2 if case == "reject-again" else 1)
            if len(business) >= 2:
                assert replacement["input_message_ids"] == []
                assert replacement["execution"]["replaces_step_id"] == rejected["id"]
                assert len(json.dumps(business[1])) < len(json.dumps(business[0]))
    finally:
        await provider.close()


@pytest.mark.parametrize("cut", ["failure", "summary", "replacement", "summary-in-flight"])
async def test_context_replacement_recovers_durable_boundary(tmp_path, monkeypatch, cut):
    queries, stopped = [], asyncio.Event()

    class Model(StubModel):
        async def complete(self, request):
            if request.context_stats.get("summary"):
                queries.append("summary")
                if cut == "summary-in-flight":
                    stopped.set()
                    await asyncio.Future()
                return ModelResponse(text="Condensed old history.")
            if not request.tool_results:
                queries.append("write")
                return ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="report",
                            name="create_report",
                            arguments={"title": "Test", "markdown": "One report"},
                        )
                    ]
                )
            if any("Older case 0:" in (m.content or "") for m in request.messages):
                queries.append("rejected")
                raise failure("limit", "model_context_rejected", "Fixture", "model")
            queries.append("replacement")
            return ModelResponse(text="Recovered answer")

    async def stop_at_commit(original, *args, **kwargs):
        result = await original(*args, **kwargs)
        if not stopped.is_set():
            stopped.set()
            await asyncio.Future()
        return result

    async with running_app(
        tmp_path, embedded_worker=False, model_context_tokens=REPLACEMENT_WINDOW
    ) as (api, client):
        room = await conversation(client)
        store, settings = api.state.store, api.state.settings
        await seed_history(client, room, store, settings)
        mid = await receipt(client, room, "Current question", "current")
        rid = (await inspect_message(store, mid))["run_id"]
        original = await store.claim_run("first", 30)
        tools = ToolRegistry()
        register_document_tools(tools, store.workspace)
        agent = AgentLoop(store, Model(), tools, settings)
        if cut == "failure":
            reserve = RunExecution.reserve_context_replacement

            async def stop_after_reserve(*args, **kwargs):
                return await stop_at_commit(reserve, *args, **kwargs)

            monkeypatch.setattr(RunExecution, "reserve_context_replacement", stop_after_reserve)
        elif cut == "summary":
            commit = ContextHistory.commit

            async def stop_after_summary(*args, **kwargs):
                return await stop_at_commit(commit, *args, **kwargs)

            monkeypatch.setattr(ContextHistory, "commit", stop_after_summary)
        elif cut == "replacement":
            checkpoint = RunExecution.checkpoint_model

            async def stop_after_checkpoint(*args, **kwargs):
                if kwargs.get("replaces"):
                    return await stop_at_commit(checkpoint, *args, **kwargs)
                return await checkpoint(*args, **kwargs)

            monkeypatch.setattr(RunExecution, "checkpoint_model", stop_after_checkpoint)
        running = asyncio.create_task(agent.execute(original, allowed))
        try:
            async with asyncio.timeout(5):
                await stopped.wait()
        finally:
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
        async with store.transaction() as db:
            await db.execute(
                runs.update()
                .where(runs.c.id == rid)
                .values(
                    lease_until=sa.func.clock_timestamp(),
                )
            )
        recovered = (await store.reap_expired("replacement", 30)).run
        assert recovered["execution_deadline"] == original["execution_deadline"]
        if cut == "summary-in-flight":
            with pytest.raises(ExecutionError) as rejected:
                await agent.execute(recovered, allowed)
            assert rejected.value.error.code == "context_too_large"
            await store.fail_run(RunLease.from_run(recovered), rejected.value.error)
            assert (await wait_run(client, rid))["state"] == "failed"
            assert queries == ["write", "rejected", "summary"]
            return
        await agent.execute(recovered, allowed)
        assert (await wait_run(client, rid))["state"] == "succeeded"
        assert queries == ["write", "rejected", "summary", "replacement"]
        initial, write, source, replacement = await store.list_steps(rid)
        assert write["kind"] == "tool" and write["attempt"] == 1
        assert replacement["parent_step_id"] == source["id"]
        assert (await inspect_message(store, mid))["consumed_step_id"] == initial["id"]
        events, _ = await store.read_events(auth(), rid, 0)
        (artifact,) = [event for event in events if event["type"] == "artifact.created"]
        assert artifact["step_id"] == write["id"]


@requires_redis
async def test_context_rejection_after_delta_does_not_rebuild(tmp_path, redis_container):
    class ContradictoryModel(StubModel):
        async def stream(self, request):
            yield ModelDelta(text="Already visible")
            raise failure("limit", "model_context_rejected", "Fixture", "model")

    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, model=ContradictoryModel()) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Current question", "current")
        store = api.state.store
        rid = (await inspect_message(store, mid))["run_id"]
        assert (await wait_run(client, rid))["error"]["code"] == "model_context_rejected"
        assert len(await store.list_steps(rid)) == 1
        trace, _ = await store.read_events(auth(), rid, 0)
        assert not any(event["type"] == "message.delta" for event in trace)
        assert (await store.list_steps(rid))[0]["first_output_at"] is not None
