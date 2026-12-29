import asyncio
import socket
from collections import Counter
from contextvars import ContextVar
from dataclasses import replace
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from app.agent.runtime import AgentLoop
from app.contracts import ModelDelta, ModelResponse, ToolCall
from app.db.run_lease import RunLease
from app.streaming import run_publisher
from app.streaming.redis_delivery import RedisDelivery
from app.streaming.redis_streams import StreamWriter
from app.streaming.run_publisher import PublishLease, RunPublisher, active_publisher
from app.streaming.stream_protocol import WorkerEvent
from conftest import (
    StubModel,
    auth,
    conversation,
    database_settings,
    headers,
    persisted_events,
    wait_run,
)
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings, requires_redis
from test_chat_history import inspect_message, receipt, transcript
from test_conversation_sse import receive, until
from test_file_upload_http import live_api


@pytest.mark.parametrize("configure_unavailable", [False, True])
async def test_default_conversation_delivers_formal_answer_with_zero_pg_delta(
    tmp_path, configure_unavailable
):
    class Answer(StubModel):
        async def complete(self, request):
            return ModelResponse(text="Formal answer without PostgreSQL streaming.")

    settings = await database_settings(tmp_path)
    with socket.socket() as unused:
        unused.bind(("127.0.0.1", 0))
        if configure_unavailable:
            settings = replace(settings, redis_url=f"redis://127.0.0.1:{unused.getsockname()[1]}/0")
        await assert_nonstream_answer(settings, Answer())


async def assert_nonstream_answer(settings, model):
    async with live_api(settings, model=model) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Cutover fixture", "pg-zero")
        store = api.state.store
        rid = (await inspect_message(store, mid))["run_id"]
        assert (await wait_run(client, rid))["state"] == "succeeded"
        events, _ = await store.read_events(auth(), rid, 0)
        assert not [event for event in events if event["type"] == "message.delta"]
        assert [event["type"] for event in events].count("stream.writer_degraded") == 1
        assert all(row["first_output_at"] is None for row in await store.list_steps(rid))
        (terminal,) = [event for event in events if event["type"] == "run.finished"]
        (answer,) = [
            row
            for row in await transcript(client, room)
            if row["id"] == terminal["data"]["message_id"]
        ]
        assert answer["run_id"] == rid
        assert answer["content"] == "Formal answer without PostgreSQL streaming."


def test_worker_display_protocol_projects_fields_and_separates_coordinates():
    projected = WorkerEvent.committed(
        {
            "type": "step.started",
            "step_id": "S1",
            "seq": 17,
            "data": {"kind": "tool", "tool": "web_search", "arguments": {"secret": "fixture"}},
            "internal": "fixture",
        }
    )
    assert WorkerEvent.decode(projected.encode()).wire() == {
        "v": 3,
        "type": "step.started",
        "step_id": "S1",
        "pg_seq": 17,
        "data": {"kind": "tool", "tool": "web_search"},
    }
    output = WorkerEvent.body("S1", "Visible draft")
    assert WorkerEvent.decode(output.encode()) == output
    assert "pg_seq" not in output.wire() and "seq" not in output.wire()


async def test_old_conversation_stream_version_is_rejected_but_control_replay_is_available(
    tmp_path,
):
    settings = await database_settings(tmp_path)
    async with live_api(settings, embedded_worker=False) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Protocol negotiation", "version")
        rid = (await inspect_message(api.state.store, mid))["run_id"]
        closed = await client.post(f"/runs/{rid}/cancel", headers=headers())
        assert closed.status_code == 200
        for version in ("", "?stream_version=1", "?stream_version=2", "?stream_version=bogus"):
            response = await client.get(f"/conversations/{room}/stream{version}", headers=headers())
            assert response.status_code == 404
            assert response.json()["code"] == "stream_version_unsupported"
            assert "no-store" in response.headers["cache-control"]
        missing = await client.get("/conversations/missing/stream", headers=headers())
        assert (
            missing.status_code == 404
            and missing.json().get("code") != "stream_version_unsupported"
        )
        replay = await client.get(f"/runs/{rid}/events", headers=headers())
        assert replay.status_code == 410
        trace = await client.get(f"/runs/{rid}/trace", headers=headers())
        assert trace.status_code == 200 and trace.json()["events"][-1]["type"] == "run.finished"
        events = await persisted_events(api.state.store, rid)
        assert events[-1]["type"] == "run.finished"


class ControlledWriter:
    def __init__(self, permit):
        self.key = "controlled"
        self.permit = permit
        self.started = asyncio.Event()
        self.release = asyncio.Semaphore(0)
        self.events = []

    async def publish(self, event):
        await self.permit()
        self.events.append(event)
        self.started.set()
        await self.release.acquire()


def local_publisher(lease, register):
    def writer(_run, permit):
        return ControlledWriter(permit)

    streams = SimpleNamespace(
        writer=writer,
        statistics=Counter(),
        repair_later=lambda *_: None,
        settings=SimpleNamespace(redis_terminal_ttl=30),
    )
    return RunPublisher(streams, {}, RunLease("R1", "W1", 1), lease, register)


@pytest.mark.parametrize("first_failure", ["exception", "cancelled"])
async def test_publish_lease_cutoff_blocks_old_writes_and_retries_registration_safely(
    monkeypatch, first_failure
):
    now = [50.0]
    monkeypatch.setattr(run_publisher, "monotonic", lambda: now[0])
    allowed = asyncio.Event()
    allowed.set()
    lease = PublishLease(now[0], 2, allowed)
    requests = []

    async def register():
        requests.append(now[0])
        if len(requests) == 1:
            if first_failure == "exception":
                raise RuntimeError("Controlled registration failure")
            raise asyncio.CancelledError()
        return True

    publisher = local_publisher(lease, register)
    try:
        now[0] = lease.until + 0.05
        assert now[0] < 52  # The local safety cutoff precedes the possible PG lease expiry.
        await publisher.offer(WorkerEvent.body("S1", "Too late"))
        await publisher.task
        await asyncio.gather(publisher.registration, return_exceptions=True)
        assert len(requests) == 1 and not publisher.writer.events
        lease.renewed(now[0])
        await publisher.registration
        assert len(requests) == 2 and not publisher.open
        await publisher.offer(WorkerEvent.body("S1", "After renewal"))
        assert not publisher.writer.events
    finally:
        await publisher.close()
    lease.renewed(now[0])
    assert len(requests) == 2


async def test_normal_publisher_close_discards_pending_events_without_recording_degradation():
    allowed = asyncio.Event()
    allowed.set()
    lease = PublishLease(run_publisher.monotonic(), 10, allowed)

    async def register():
        pytest.fail("Normal closure must not record Redis degradation")

    publisher = local_publisher(lease, register)
    await publisher.offer(WorkerEvent.body("S1", "In flight"))
    await publisher.writer.started.wait()
    await publisher.offer(WorkerEvent.body("S1", "Waiting"))
    await publisher.close()
    lease.renewed(run_publisher.monotonic())
    assert publisher.task.done() and not publisher.queue and publisher.registration is None
    assert [event.data["text"] for event in publisher.writer.events] == ["In flight"]


@pytest.mark.parametrize("fault", ["oversize", "capacity", "cumulative", "consumer"])
async def test_queue_failures_degrade_once_and_leave_no_publisher_task(monkeypatch, fault):
    monkeypatch.setattr(run_publisher, "QUEUE_EVENTS", 1)
    monkeypatch.setattr(run_publisher, "QUEUE_BYTES", 200)
    monkeypatch.setattr(run_publisher, "OFFER_SECONDS", 0.1)
    monkeypatch.setattr(run_publisher, "WAIT_BUDGET", 0.12)
    clock = [run_publisher.monotonic()]
    if fault == "cumulative":
        monkeypatch.setattr(run_publisher, "monotonic", lambda: clock[0])
    allowed = asyncio.Event()
    allowed.set()
    registrations = []

    async def register():
        registrations.append("degraded")
        return True

    lease = PublishLease(run_publisher.monotonic(), 10, allowed)
    publisher = local_publisher(lease, register)
    body = WorkerEvent.body("S1", "body")
    try:
        if fault == "oversize":
            await publisher.offer(WorkerEvent.body("S1", "x" * 300))
        elif fault == "consumer":

            async def unexpected(_event):
                raise RuntimeError("Controlled publisher failure")

            monkeypatch.setattr(publisher.writer, "publish", unexpected)
            await publisher.offer(body)
        else:
            await publisher.offer(body)
            await publisher.writer.started.wait()
            if fault == "cumulative":
                for _ in range(2):
                    pending = asyncio.create_task(publisher.offer(body))
                    await asyncio.sleep(0)
                    clock[0] += 0.05
                    publisher.writer.release.release()
                    await pending
                assert publisher.open and 0.08 <= publisher.waited < 0.12
            await publisher.offer(body)
        async with asyncio.timeout(2):
            await asyncio.gather(publisher.task, return_exceptions=True)
            await publisher.registration
        assert registrations == ["degraded"] and not publisher.open and not publisher.queue
        assert publisher.size == 0
    finally:
        await publisher.close()
    assert publisher.task.done() and publisher.registration.done()


@pytest.mark.parametrize("count", [1, 8])
@requires_redis
async def test_redis_body_delivers_before_completion_without_batch_sql(
    tmp_path, redis_container, monkeypatch, count
):
    entered, yield_body, all_slots_elapsed, finish = (asyncio.Event() for _ in range(4))
    sql_source = ContextVar("sql_source", default="background")

    def track_sql_source(owner, method, source):
        original = getattr(owner, method)

        async def tracked(*args, **kwargs):
            scope = sql_source.set(source)
            try:
                return await original(*args, **kwargs)
            finally:
                sql_source.reset(scope)

        monkeypatch.setattr(owner, method, tracked)

    track_sql_source(AgentLoop, "_read_model_step", "model_step")
    track_sql_source(StreamWriter, "publish", "redis_publish")
    track_sql_source(RedisDelivery, "delta", "redis_read")

    class Model(StubModel):
        async def stream(self, request):
            entered.set()
            await yield_body.wait()
            for index in range(8):
                if index < count:
                    yield ModelDelta(text="x")
                await asyncio.sleep(0.025)
            all_slots_elapsed.set()
            await finish.wait()
            yield ModelResponse(text="x" * count)

    settings = replace(
        await redis_settings(tmp_path, redis_container),
        redis_recheck_interval=5,
        schedule_scan_interval=3600,
        delta_chars=1,
    )
    async with live_api(settings, model=Model()) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "SQL fixture", f"batches-{count}")
        store = api.state.store
        rid = (await inspect_message(store, mid))["run_id"]
        path = f"/conversations/{room}/stream?stream_version=3"
        async with asyncio.timeout(4):
            await entered.wait()
        async with client.stream("GET", path, headers=headers()) as response:
            feed = receive(response)
            await anext(feed)
            statements = Counter()

            def count_sql(_conn, _cursor, sql, _params, context, _many):
                if context.isupdate and "first_output_at" in sql:
                    kind = "first_output"
                elif sql.lstrip().startswith("SELECT"):
                    kind = "select"
                else:
                    kind = "other"
                statements[sql_source.get(), kind] += 1

            sa.event.listen(store.engine.sync_engine, "before_cursor_execute", count_sql)
            try:
                yield_body.set()
                frames = [await until(feed, "message.delta") for _ in range(count)]
                async with asyncio.timeout(4):
                    await all_slots_elapsed.wait()
            finally:
                sa.event.remove(store.engine.sync_engine, "before_cursor_execute", count_sql)
            assert [frame["data"]["text"] for frame in frames] == ["x"] * count
            assert all(
                frame["stream_id"].endswith("-0") and "pg_seq" not in frame for frame in frames
            )
            # Independently triggered status and authorization SQL may run in the same window.
            body_statements = {
                key: total for key, total in statements.items() if key[0] != "background"
            }
            assert body_statements == {
                ("model_step", "first_output"): 1,
                ("model_step", "select"): 2,
            }, statements
            events, _ = await store.read_events(auth(), rid, 0)
            assert not any(event["type"] in {"message.delta", "run.finished"} for event in events)
            finish.set()
            assert (await until(feed, "run.finished"))["data"]["state"] == "succeeded"
        assert (await transcript(client, room))[-1]["content"] == "x" * count


async def test_post_commit_display_is_scoped_and_failure_does_not_retry_pg(tmp_path):
    settings = await database_settings(tmp_path)
    async with live_api(settings, embedded_worker=False) as (api, client):
        store = api.state.store
        rooms = [await conversation(client) for _ in range(2)]
        message_ids = [await receipt(client, room, "Display scope", room) for room in rooms]
        run_ids = [(await inspect_message(store, mid))["run_id"] for mid in message_ids]
        leases = [
            RunLease.from_run(await store.claim_run("test-worker", 30, run_id=rid))
            for rid in run_ids
        ]
        offered = {rid: [] for rid in run_ids}
        failures = []
        operations = []

        async def current_run(lease, other_id, fail_dispatch):
            async def offer(event):
                events, _ = await store.read_events(auth(), lease.run_id, 0)
                assert any(row["seq"] == event.pg_seq for row in events)
                offered[lease.run_id].append(event.step_id)
                if fail_dispatch:
                    original = RuntimeError("Injected post-commit display fault")
                    original.sqlstate = "40001"
                    raise sa.exc.DBAPIError(None, None, original)

            publisher = SimpleNamespace(
                lease=lease, open=True, offer=offer, degrade=lambda: failures.append(lease.run_id)
            )
            scope = active_publisher.set(publisher)
            try:
                with pytest.raises(RuntimeError, match="rollback fixture"):
                    async with store.transaction() as db:
                        await store._event(db, lease.run_id, "step.started", {}, "rolled-back")
                        raise RuntimeError("rollback fixture")

                async def commit(db):
                    operations.append(lease.run_id)
                    if other_id is not None:
                        await store._event(db, other_id, "step.started", {}, "foreign-run")
                    await store._event(db, lease.run_id, "step.started", {}, lease.run_id)

                await store.run_retryable_transaction("display-fault-test", commit)
            finally:
                active_publisher.reset(scope)

        # Complete the cross-Run transactions in one consistent lock order.
        first, second = leases
        await asyncio.gather(
            current_run(first, None, True), current_run(second, first.run_id, False)
        )
        assert offered == {first.run_id: [first.run_id], second.run_id: [second.run_id]}
        assert Counter(operations) == Counter(run_ids) and failures == [first.run_id]
        assert active_publisher.get() is None


@requires_redis
async def test_pg_reconciles_lost_terminal_artifact_and_proposal_delivery(
    tmp_path, monkeypatch, redis_container
):
    reached, run_tools, final_request, finish, successor = (asyncio.Event() for _ in range(5))
    report = "# Cutover report\n\nThe formal download is intact.\n"

    class Model(StubModel):
        async def complete(self, request):
            if [message.content for message in request.messages if message.role == "user"][
                -1
            ] == "Follow-up":
                await successor.wait()
                return ModelResponse(text="Successor answer")
            if not request.tool_results:
                reached.set()
                await run_tools.wait()
                return ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="report",
                            name="create_report",
                            arguments={"title": "Cutover", "markdown": report},
                        ),
                        ToolCall(
                            id="proposal",
                            name="create_task",
                            arguments={
                                "title": "Cutover task",
                                "instruction": "Review the result",
                                "mode": "immediate",
                            },
                        ),
                    ]
                )
            final_request.set()
            await finish.wait()
            return ModelResponse(text="Review the report and task proposal.")

    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, model=Model()) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Generate report and propose a task", "lost-first")
        store = api.state.store
        rid = (await inspect_message(store, mid))["run_id"]
        path = f"/conversations/{room}/stream?stream_version=3"
        async with client.stream("GET", path, headers=headers()) as response:
            feed = receive(response)
            assert (await anext(feed))["data"]["stream_run_id"] == rid
            async with asyncio.timeout(5):
                await reached.wait()
            dropped = set()
            publish = StreamWriter.publish

            async def lose_hints(writer, event):
                if event.kind in {"artifact.created", "task.proposed"}:
                    dropped.add(event.kind)
                    return None
                return await publish(writer, event)

            def lose_pg_notices(notices):
                dropped.update(wake.kind for wake in notices)

            monkeypatch.setattr(StreamWriter, "publish", lose_hints)
            monkeypatch.setattr(store.streams, "committed", lose_pg_notices)
            run_tools.set()
            try:
                async with asyncio.timeout(8):
                    await final_request.wait()
                followup = await receipt(client, room, "Follow-up", "lost-next")
                assert (await inspect_message(store, followup))["run_id"] == rid
                finish.set()
                resolved = await until(feed, "run.finished")
                assert resolved["run_id"] == rid and resolved["data"]["state"] == "succeeded"
                terminal = resolved["data"]
                async with asyncio.timeout(6):
                    async for event in feed:
                        if event["type"] == "conversation.snapshot":
                            snapshot = event["data"]
                            if snapshot["stream_run_id"] not in {None, rid}:
                                break
                    else:
                        pytest.fail("The original subscription missed the successor")
                assert snapshot["latest_message_id"] == terminal["message_id"]
                (proposal_id,) = snapshot["pending_proposal_ids"]
                proposal = await client.get(f"/task-proposals/{proposal_id}", headers=headers())
                assert proposal.json()["status"] == "pending"
                first, next_message = await asyncio.gather(
                    transcript(client, room), inspect_message(store, followup)
                )
                (answer,) = [
                    message for message in first if message["id"] == terminal["message_id"]
                ]
                assert answer["content"] == "Review the report and task proposal."
                (artifact,) = answer["artifacts"]
                download = await client.get(f"/files/{artifact['id']}/content", headers=headers())
                assert download.status_code == 200 and download.text == report
                assert snapshot["stream_run_id"] == next_message["run_id"]
                assert {"run.finished", "task.proposed"} <= dropped
                history, _ = await store.read_events(auth(), rid, 0)
                assert {"artifact.created", "task.proposed", "run.finished"} <= {
                    row["type"] for row in history
                }
            finally:
                finish.set()
                successor.set()


@requires_redis
async def test_cold_redis_timeout_uses_formal_delivery_when_postgres_is_healthy(
    tmp_path, monkeypatch, redis_container
):
    settings = replace(
        await redis_settings(tmp_path, redis_container), worker_db_timeout=0.2, redis_timeout=0.1
    )
    async with live_api(settings, embedded_worker=False) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Redis read timeout", "slow-cold-read")
        store = api.state.store
        rid = (await inspect_message(store, mid))["run_id"]
        await store.claim_run("controlled", 30, run_id=rid)

        async def read_timeout(*_args, **_kwargs):
            await asyncio.sleep(0.3)
            raise TimeoutError("Redis prefix read timed out")

        monkeypatch.setattr(store.streams, "read_entries", read_timeout)
        async with client.stream(
            "GET", f"/conversations/{room}/stream?stream_version=3", headers=headers()
        ) as response:
            frame = await anext(receive(response))
            assert frame["type"] == "conversation.snapshot"
            assert frame["data"]["stream_run_id"] == rid and frame["data"]["degraded"]
