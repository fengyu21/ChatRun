"""Real PG boundaries for tool batches, including lost COMMIT acknowledgements."""

from contextlib import asynccontextmanager

import pytest
import sqlalchemy as sa
from app.contracts import ExecutionError, ModelResponse, ToolCall, ToolResult
from app.db import tool_batches
from app.db.execution import RunExecution, interrupted
from app.db.run_lease import MEMBERSHIP_INACTIVE, LeaseLost, RunCancelled, RunLease
from app.db.schema import authorization_audit, messages, runs
from conftest import auth, conversation, headers, open_store, queue_chat, running_app
from report_fixture import finish_report, start_report


@pytest.fixture
async def batch(tmp_path):
    store = await open_store(tmp_path)
    try:
        conversation = (await store.create_conversation(auth()))["id"]
        rid = await queue_chat(store, conversation, "synthetic")
        run = await store.claim_run("worker", 30, run_id=rid)
        parent = await store.start_step(run, "model", 1)
        yield store, run, parent
    finally:
        await store.close()


def response(*ids):
    return ModelResponse(
        tool_calls=[ToolCall(id=cid, name="synthetic", arguments={"id": cid}) for cid in ids]
    )


async def rows(store, run):
    async with store.engine.connect() as db:
        return (
            (
                await db.execute(
                    sa.select(messages)
                    .where(messages.c.run_id == run["id"], messages.c.role != "user")
                    .order_by(messages.c.history_seq, messages.c.position)
                )
            )
            .mappings()
            .all()
        )


async def begin(store, run, parent, cid, index, *, read_only=True):
    sid = await store.start_step(
        run,
        "tool",
        1,
        tool_name="synthetic",
        parent_step_id=parent,
        tool_call_id=cid,
        execution=dict(index=index, read_only=read_only),
    )
    assert await RunExecution(store, run).begin_attempt(sid, 3) == (1, 0)
    return sid


def result(cid):
    return ToolResult(tool_call_id=cid, name="synthetic", result={"value": cid})


async def test_reversed_receipts_and_lost_acks(batch, monkeypatch):
    store, run, parent = batch
    lease = RunLease.from_run(run)
    original = store.transaction
    lose_ack = True

    @asynccontextmanager
    async def transaction():
        nonlocal lose_ack
        async with original() as db:
            yield db
        if lose_ack:
            lose_ack = False
            raise OSError("lost COMMIT ack")

    monkeypatch.setattr(store, "transaction", transaction)
    output = response("a", "b")
    await store.finish_step(lease, parent, output=output)
    await store.finish_step(lease, parent, output=output)
    _, a, b = await store.list_steps(run["id"])
    assert [a["tool_call_id"], b["tool_call_id"]] == ["a", "b"]
    for child in (a, b):
        assert child["attempt"] == 0 and child["state"] == "pending"
        assert child["started_at"] is child["execution"] is None
    events, _ = await store.read_events(auth(), run["id"], 0)
    assert [e["step_id"] for e in events if e["type"] == "step.started"] == [parent]
    assert await begin(store, run, parent, "b", 1) == b["id"]
    with pytest.raises(ExecutionError):
        await store.finish_step(lease, b["id"], output=result("a"))
    lose_ack = True
    await store.finish_step(lease, b["id"], output=result("b"))
    partial = await rows(store, run)
    assert len(partial) == 2 and all(m["history_seq"] is None for m in partial)
    assert await begin(store, run, parent, "a", 0) == a["id"]
    lose_ack = True
    await store.finish_step(lease, a["id"], output=result("a"))
    closed = await rows(store, run)
    assert [m["source_step_id"] for m in closed] == [parent, a["id"], b["id"]]
    assert (
        closed[0]["content"] == "" and closed[0]["tool_calls"] == output.model_dump()["tool_calls"]
    )
    assert closed[1]["position"] > closed[2]["position"]
    assert all(m["history_seq"] and not m["published"] for m in closed)
    await store.finish_step(lease, a["id"], output=result("a"))
    assert await rows(store, run) == closed
    execution = RunExecution(store, run)
    final = await store.start_step(run, "model", 2)
    lose_ack = True
    await execution.save_final_response(final, ModelResponse(text="done"), {})
    saved = await rows(store, run)
    assert saved[:-1] == closed
    answer = saved[-1]
    assert answer["content"] == "done" and answer["source_step_id"] == final
    assert answer["history_seq"] is None and not answer["published"]
    await store.succeed_run(run, final, "done")
    assert (await rows(store, run))[-1]["id"] == answer["id"]


async def test_cancel_fences_old_worker_and_closes_partial_batch(batch):
    store, run, parent = batch
    lease = RunLease.from_run(run)
    await store.finish_step(lease, parent, output=response("a", "b", "c", "d"))
    first = await begin(store, run, parent, "a", 0)
    await store.finish_step(lease, first, output=result("a"))
    await begin(store, run, parent, "b", 1)
    write = await begin(store, run, parent, "c", 2, read_only=False)
    async with store.transaction() as db:
        await db.execute(
            runs.update()
            .where(runs.c.id == run["id"])
            .values(lease_until=sa.func.clock_timestamp())
        )
    takeover = await store.reap_expired("next", 30)
    replacement = RunLease.from_run(takeover.run)
    with pytest.raises(LeaseLost):
        await store.finish_step(lease, write, output=result("c"))
    await store.cancel_run(auth(), run["id"])
    with pytest.raises(RunCancelled):
        await store.finish_step(replacement, write, output=result("c"))
    await store.fail_run(replacement, None)
    records = await rows(store, run)
    assert [m["role"] for m in records] == ["assistant", "tool", "tool", "tool", "tool", "runtime"]
    assert records[1]["tool_result"] == result("a").model_dump()
    assert [m["tool_result"]["result"]["error"]["code"] for m in records[2:-1]] == [
        "tool_interrupted",
        "tool_outcome_unknown",
        "tool_not_started",
    ]
    assert all(m["history_seq"] for m in records)
    pending = (await store.list_steps(run["id"]))[-1]
    assert pending["state"] == "cancelled" and pending["attempt"] == 0


async def test_duplicate_call_rejects_entire_declaration(batch):
    store, run, parent = batch
    lease = RunLease.from_run(run)
    with pytest.raises(ExecutionError, match="repeated"):
        await store.finish_step(lease, parent, output=response("a", "a"))
    assert not await rows(store, run)
    await store.finish_step(lease, parent, output=response("a"))
    second = await store.start_step(run, "model", 2)
    with pytest.raises(ExecutionError, match="repeated"):
        await store.finish_step(lease, second, output=response("b", "a"))
    assert len(await rows(store, run)) == 1
    assert len(await store.list_steps(run["id"])) == 3


async def test_t3_t4_rollback_cannot_publish_partial_batch(batch, monkeypatch):
    store, run, parent = batch
    lease = RunLease.from_run(run)
    original_declare = tool_batches.declare
    original_publish = tool_batches._publish

    async def abort_declare(*args):
        await original_declare(*args)
        raise OSError("T3 rollback")

    async def abort_publish(*args):
        await original_publish(*args)
        raise OSError("T4 rollback")

    with monkeypatch.context() as patch:
        patch.setattr(tool_batches, "declare", abort_declare)
        with pytest.raises(OSError, match="T3 rollback"):
            await store.finish_step(lease, parent, output=response("a"))
    (model,) = await store.list_steps(run["id"])
    assert model["state"] == "running" and not await rows(store, run)
    await store.finish_step(lease, parent, output=response("a"))
    sid = await begin(store, run, parent, "a", 0)
    with monkeypatch.context() as patch:
        patch.setattr(tool_batches, "_publish", abort_publish)
        with pytest.raises(OSError, match="T4 rollback"):
            await store.finish_step(lease, sid, output=result("a"))
    (declaration,) = await rows(store, run)
    assert declaration["history_seq"] is None
    assert (await store.list_steps(run["id"]))[-1]["state"] == "running"
    await store.finish_step(lease, sid, output=result("a"))
    assert all(row["history_seq"] for row in await rows(store, run))


async def test_unpublished_report_preserves_staging_receipt_and_warns_next_run(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        rid = await queue_chat(store, await conversation(client), "export")
        run = await store.claim_run("worker", 30, run_id=rid)
        ctx = await start_report(store, run, "sample", "body")
        row = await store.workspace.reports.stage_report(ctx, "sample.md", b"body")
        await finish_report(store, ctx, row)
        await store.fail_run(ctx.lease, interrupted().error)
        declaration, receipt, notice = await rows(store, run)
        assert not declaration["published"]
        assert receipt["tool_result"]["result"]["state"] == "staged"
        assert notice["role"] == "runtime" and "not published" in notice["content"]
        response = await client.get(f"/files/{row['id']}/content", headers=headers())
        assert response.status_code == 404
        events, state = await store.read_events(auth(), rid, 0)
        assert state == "failed" and all(e["type"] != "artifact.created" for e in events)


@pytest.mark.parametrize("running", [False, True])
async def test_denial_targets_running_tool_or_first_pending_in_call_order(batch, running):
    store, run, parent = batch
    lease = RunLease.from_run(run)
    await store.finish_step(lease, parent, output=response("done", "z", "a"))
    completed = await begin(store, run, parent, "done", 0)
    await store.finish_step(lease, completed, output=result("done"))
    if running:
        await begin(store, run, parent, "a", 2)
    await store.fail_run(lease, MEMBERSHIP_INACTIVE)
    _, first, second, third = await store.list_steps(run["id"])
    assert first["state"] == "succeeded"
    assert second["state"] == third["state"] == "failed"
    assert second["attempt"] == 0 and third["attempt"] == int(running)
    async with store.engine.connect() as db:
        denied = (
            await db.execute(
                sa.select(authorization_audit.c.step_id).where(
                    authorization_audit.c.run_id == run["id"],
                    authorization_audit.c.action == "run_denied",
                )
            )
        ).scalar_one()
    assert denied == (third if running else second)["id"]
