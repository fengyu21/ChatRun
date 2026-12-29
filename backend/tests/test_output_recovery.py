import asyncio
import os
from contextlib import asynccontextmanager

import pytest
import sqlalchemy as sa
from app.agent.runtime import AgentLoop
from app.agent.tools import ToolRegistry
from app.agent.visible_output import VisiblePrefix
from app.contracts import ExecutionError, ModelDelta, ModelResponse, failure
from app.db.run_lease import LeaseLost, RunLease
from app.db.schema import run_events, runs
from app.db.store import timestamp
from app.streaming.run_publisher import RunPublisher
from app.worker import Worker
from conftest import (
    StubModel,
    auth,
    conversation,
    headers,
    running_app,
    wait_run,
)
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings, requires_redis
from test_chat_history import inspect_message, receipt, transcript
from test_file_upload_http import live_api
from test_step_recovery import CONTROLLED_LEASE, Harness33, Upstream33, execution
from test_worker_processes import expire_stopped_lease, upstream_server, wait_marker


async def submit_v2(api, client, text):
    room = await conversation(client)
    mid = await receipt(client, room, text, "first-input")
    return room, (await inspect_message(api.state.store, mid))["run_id"]


async def formal_result(client, room, event):
    return next(
        row for row in await transcript(client, room) if row["id"] == event["data"]["message_id"]
    )


@pytest.mark.parametrize("ending", ["cancelled", "deadline", "model-error"])
async def test_local_terminal_saves_the_current_visible_attempt_prefix(
    tmp_path, monkeypatch, ending
):
    buffered = asyncio.Event()
    visible_runs = []
    execute = Worker._run_agent

    async def capture(worker, run, lease, allowed, visible):
        visible_runs.append(visible)
        return await execute(worker, run, lease, allowed, visible)

    monkeypatch.setattr(Worker, "_run_agent", capture)

    class PendingModel(StubModel):
        async def stream(self, request):
            yield ModelDelta(text="Published ")
            yield ModelDelta(text="buffered")
            buffered.set()
            if ending == "model-error":
                raise failure(
                    "upstream_permanent", "controlled_stream_failure", "Fixture failure", "model"
                )
            await asyncio.Future()

    async with running_app(
        tmp_path, model=PendingModel(), delta_chars=1, run_execution_seconds=4
    ) as (api, client):
        store = api.state.store
        room, rid = await submit_v2(api, client, "Stream a visible response")
        async with asyncio.timeout(3):
            await buffered.wait()
            while not visible_runs[0].parts or visible_runs[0].parts[-1] != "buffered":
                if ending == "model-error":
                    break
                await asyncio.sleep(0.01)
        if ending == "cancelled":
            assert (await client.post(f"/runs/{rid}/cancel", headers=headers())).status_code == 202
        run = await wait_run(client, rid)
        if ending == "cancelled":
            assert run["state"] == "cancelled"
        else:
            expected = "execution_timeout" if ending == "deadline" else "controlled_stream_failure"
            assert run["state"] == "failed" and run["error"]["code"] == expected
        events, _ = await store.read_events(auth(), rid, 0)
        assert not any(event["type"] == "message.delta" for event in events)
        (terminal,) = [event for event in events if event["type"] == "run.finished"]
        formal = await formal_result(client, room, terminal)
        assert formal["content"] == "Published buffered" and formal["interrupted"] is True
        (step,) = await store.list_steps(rid)
        assert step["first_output_at"] is None and step["attempt"] == 1
        assert step["output_message_id"] is None and step["output"] is None


@requires_redis
async def test_first_output_commit_ack_is_verified_before_publication(
    tmp_path, monkeypatch, redis_container
):
    class ImmediateModel(StubModel):
        async def complete(self, request):
            return ModelResponse(text="Published once")

    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, model=ImmediateModel()) as (api, client):
        store = api.state.store
        transaction, mark_first, append = (
            store.transaction,
            store.mark_first_output,
            RunPublisher.offer,
        )
        lost, verified = [], []

        async def lose_ack(lease, step_id, attempt):
            agent = asyncio.current_task()

            @asynccontextmanager
            async def marked_transaction():
                async with transaction() as db:
                    yield db
                if asyncio.current_task() is agent and not lost:
                    lost.append(step_id)
                    raise OSError("Fixture lost the first-output commit acknowledgement")

            with monkeypatch.context() as isolated:
                isolated.setattr(store, "transaction", marked_transaction)
                await mark_first(lease, step_id, attempt)

        async def checked_publish(publisher, event):
            if event.kind == "message.delta":
                (row,) = await store.list_steps(publisher.lease.run_id)
                assert event.step_id == row["id"] and row["first_output_at"] is not None
                verified.append(event.step_id)
            return await append(publisher, event)

        monkeypatch.setattr(store, "mark_first_output", lose_ack)
        monkeypatch.setattr(RunPublisher, "offer", checked_publish)
        room, rid = await submit_v2(api, client, "Verify the first publication commit")
        assert (await wait_run(client, rid))["state"] == "succeeded"
        assert len(lost) == 1 and verified == lost
        trace = await client.get(f"/runs/{rid}/trace", headers=headers())
        assert trace.status_code == 200 and trace.json()["steps"][0]["first_output_at"] is not None
        messages = await transcript(client, room)
        assert [row["content"] for row in messages if row["role"] == "assistant"] == [
            "Published once"
        ]


async def test_takeover_reads_pre_migration_delta_and_fences_the_lost_workers_prefix(tmp_path):
    ready = asyncio.Event()
    calls = []

    class PendingModel(StubModel):
        async def stream(self, request):
            calls.append("request")
            ready.set()
            yield ModelDelta(text="Committed prefix")
            await asyncio.Future()

    async def allowed():
        pass

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store, settings = api.state.store, api.state.settings
        room, rid = await submit_v2(api, client, "Read a legacy prefix")
        row = await store.claim_run("legacy", 30, run_id=rid)
        old_agent = AgentLoop(store, PendingModel(), ToolRegistry(), settings)
        task = asyncio.create_task(old_agent.execute(row, allowed))
        try:
            async with asyncio.timeout(4):
                await ready.wait()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        old_lease = RunLease.from_run(row)
        (step,) = await store.list_steps(rid)
        assert step["first_output_at"] is None
        async with store.transaction() as db:
            await store.require_lease(db, old_lease)
            seq = await db.scalar(
                sa.select(sa.func.max(run_events.c.seq) + 1).where(run_events.c.run_id == rid)
            )
            await db.execute(
                run_events.insert().values(
                    run_id=rid,
                    user_id=row["user_id"],
                    tenant_id=row["tenant_id"],
                    seq=seq,
                    payload=dict(
                        v=1,
                        run_id=rid,
                        seq=seq,
                        ts=timestamp(),
                        type="message.delta",
                        step_id=step["id"],
                        data={"text": "Committed prefix"},
                    ),
                )
            )
            await db.execute(
                runs.update().where(runs.c.id == rid).values(lease_until=sa.func.now())
            )
        recovered = (await store.reap_expired("recovery", 30)).run
        assert recovered["fencing_token"] > old_lease.token
        rejected = failure("internal", "fixture", "Fixture failure", "runtime").error
        late = VisiblePrefix(step["id"], step["attempt"], "Committed prefix forged suffix")
        with pytest.raises(LeaseLost):
            await store.fail_run(old_lease, rejected, late)

        with pytest.raises(ExecutionError) as stopped:
            await old_agent.execute(recovered, allowed)
        assert stopped.value.error.code == "worker_interrupted" and calls == ["request"]
        await store.fail_run(RunLease.from_run(recovered), stopped.value.error)
        events, _ = await store.read_events(auth(), rid, 0)
        (terminal,) = [event for event in events if event["type"] == "run.finished"]
        formal = await formal_result(client, room, terminal)
        assert formal["content"] == "Committed prefix" and formal["interrupted"] is True


@pytest.mark.skipif(
    os.getenv("P04_PROCESS_ACCEPTANCE") != "1", reason="Requires independent workers"
)
@requires_redis
@pytest.mark.parametrize("cut", ["first-output-marked", "final-output-saved"])
async def test_hard_kill_between_first_marker_and_complete_result(tmp_path, cut, redis_container):
    upstream = Upstream33()
    settings = await redis_settings(tmp_path, redis_container)
    async with upstream_server(upstream, search=upstream.search) as base:
        h = Harness33(settings, tmp_path, base)
        try:
            await h.start_api()
            room = await conversation(h.client)
            a = await h.worker("first", cut, **CONTROLLED_LEASE)
            mid = await receipt(h.client, room, "P32 chain", "cut")
            rid = (await inspect_message(h.store, mid))["run_id"]
            marker = await wait_marker(h, "p33-fault")
            before = await h.store.list_steps(rid)
            first, last = before[0], before[-1]
            assert ModelResponse.model_validate_json(first["output"]).text == "Collected. "
            assert last["id"] == marker["step_id"] and last["first_output_at"] is not None
            complete = cut == "final-output-saved"
            assert (last["output"] is not None) is complete
            if not complete:
                events, _ = await h.store.read_events(auth(), rid, 0)
                assert not any(
                    e.get("step_id") == last["id"] and e["type"] == "message.delta" for e in events
                )
            await a.kill()
            await expire_stopped_lease(h, rid, marker["generation"])
            await h.worker("recovery", "plain", **CONTROLLED_LEASE)
            run, trace, steps = await execution(h, rid, state="succeeded" if complete else "failed")
            assert len(upstream.requests["chain"]) == 2 and steps[-1]["attempt"] == 1
            if not complete:
                assert run["error"]["code"] == "worker_interrupted"
            formal = await formal_result(h.client, room, trace[-1])
            assert formal["content"] == ("Collected. Complete." if complete else "Collected. ")
            assert formal["interrupted"] == (not complete)
        finally:
            await h.close()
