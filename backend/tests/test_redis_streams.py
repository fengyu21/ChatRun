import asyncio
import os
import subprocess
from dataclasses import replace

import pytest
import sqlalchemy as sa
from app.agent.context import RunContext
from app.agent.tools import ToolRegistry
from app.contracts import ModelDelta, ModelResponse, ToolCall
from app.db.run_lease import LeaseLost, RunLease
from app.db.schema import runs
from app.streaming import conversation_events
from app.streaming.redis_streams import (
    REDIS_ERRORS,
    StreamEntry,
    StreamUnavailable,
    Wake,
    open_redis_streams,
)
from app.streaming.stream_protocol import WorkerEvent
from conftest import StubModel, auth, conversation, headers, wait_run
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings as redis_settings
from redis.exceptions import ResponseError
from test_chat_history import inspect_message, receipt, transcript
from test_conversation_sse import receive, until
from test_file_upload_http import live_api
from test_worker_processes import ProcessHarness, Upstream, upstream_server
from test_worker_processes import until as wait_condition

pytestmark = pytest.mark.skipif(
    os.getenv("P04_REDIS_ACCEPTANCE") != "1", reason="Requires isolated Redis container"
)


def run_info(run_id="fixture", token=7):
    return {"id": run_id, "conversation_id": "fixture-room", "fencing_token": token}


async def test_exec_with_lost_reply_keeps_one_explicit_batch(
    tmp_path, redis_container, monkeypatch
):
    settings = await redis_settings(tmp_path, redis_container)
    async with open_redis_streams(settings, listen=True) as streams:
        writer = streams.writer(run_info())
        execute = writer._execute
        sent = []

        async def lose_ack(batch):
            sent.append(batch.stream_id)
            await execute(batch)
            raise TimeoutError("EXEC response lost after commit")

        monkeypatch.setattr(writer, "_execute", lose_ack)
        with streams.listen_to("fixture-room") as wake:
            wake.event.clear()
            await writer.publish(WorkerEvent.body("step-one", "alpha"))
            async with asyncio.timeout(3):
                await wake.event.wait()
        assert sent == ["1-0"]
        assert await streams.client.xrange(writer.key) == [
            ("1-0", StreamEntry(1, WorkerEvent.body("step-one", "alpha").encode()).fields),
        ]
        assert 0 < await streams.client.ttl(writer.key) <= settings.redis_ttl


@pytest.mark.parametrize("remove_previous", [False, True])
async def test_lost_reply_requires_the_batch_and_its_complete_prefix(
    tmp_path, redis_container, monkeypatch, remove_previous
):
    settings = await redis_settings(tmp_path, redis_container)
    async with open_redis_streams(settings) as streams:
        writer = streams.writer(run_info())
        execute = writer._execute
        await writer.publish(WorkerEvent.body("first-step", "alpha"))
        sent = []

        async def lose_ack(batch):
            sent.append(batch.stream_id)
            await execute(batch)
            if remove_previous:
                assert await streams.client.xdel(writer.key, "1-0") == 1
            raise TimeoutError("EXEC response lost after commit")

        monkeypatch.setattr(writer, "_execute", lose_ack)
        if remove_previous:
            with pytest.raises(StreamUnavailable, match="intact prefix"):
                await writer.publish(WorkerEvent.body("next-step", "beta"))
            assert writer.next_number == 2
            with pytest.raises(StreamUnavailable):
                await streams.read_entries("owner", "fixture", 7)
        else:
            await writer.publish(WorkerEvent.body("next-step", "beta"))
            assert writer.next_number == 3
            assert len(await streams.read_entries("owner", "fixture", 7)) == 2
        assert sent == ["2-0"]
        assert (await streams.client.xrange(writer.key, min="2-0")) == [
            ("2-0", StreamEntry(2, WorkerEvent.body("next-step", "beta").encode()).fields),
        ]


async def test_retries_same_id_and_repairs_expiry_without_treating_zero_subscribers_as_failure(
    tmp_path, redis_container, monkeypatch
):
    settings = await redis_settings(tmp_path, redis_container)
    async with open_redis_streams(settings) as streams:
        writer = streams.writer(run_info())
        execute = writer._execute
        sent = []

        async def lose_before_commit_then_drop_expiry(batch):
            sent.append(batch.stream_id)
            if len(sent) == 1:
                raise TimeoutError("EXEC not sent")
            values = await execute(batch)
            assert values[2] == 0
            assert await streams.client.persist(writer.key)
            return [values[0], ResponseError("EXPIRE failed"), 0]

        monkeypatch.setattr(writer, "_execute", lose_before_commit_then_drop_expiry)
        await writer.publish(WorkerEvent.body("step-one", "alpha"))
        assert sent == ["1-0", "1-0"]
        assert await streams.client.xlen(writer.key) == 1
        assert await streams.client.ttl(writer.key) > 0


async def test_conflict_and_expiry_cannot_be_replayed_or_recreated(tmp_path, redis_container):
    settings = await redis_settings(tmp_path, redis_container)
    async with open_redis_streams(settings) as streams:
        original = streams.writer(run_info("conflict"))
        await original.publish(WorkerEvent.body("step", "original"))
        conflicting = streams.writer(run_info("conflict"))
        with pytest.raises(StreamUnavailable):
            await conflicting.publish(WorkerEvent.body("step", "different"))
        assert WorkerEvent.decode(
            (await streams.client.xrange(original.key))[0][1]["event"]
        ).data == {"text": "original"}

        writer = streams.writer(run_info("expired"))
        await writer.publish(WorkerEvent.body("step", "start"))
        assert await streams.client.delete(writer.key) == 1
        with pytest.raises(StreamUnavailable):
            await writer.publish(WorkerEvent.body("step", "orphaned tail"))
        assert not await streams.client.exists(writer.key)
        successor = streams.writer(run_info("expired", token=8))
        await successor.publish(WorkerEvent.body("new-step", "successor"))
        assert (await streams.client.xrange(successor.key))[0][0] == "1-0"


async def test_reader_coalesces_pages_and_rejects_missing_batch(tmp_path, redis_container):
    settings = await redis_settings(tmp_path, redis_container)
    async with open_redis_streams(settings) as streams:
        for identifier, missing in [("healthy", None), ("gap", 65)]:
            key = streams.key(identifier, 1)
            for number in range(1, 71):
                if number != missing:
                    batch = StreamEntry(number, WorkerEvent.body("step", f"text {number}").encode())
                    await streams.client.xadd(key, batch.fields, id=batch.stream_id)
        readers = await asyncio.gather(
            *(streams.read_entries("owner", "healthy", 1) for _ in range(5))
        )
        assert all(
            len(rows) == 70
            and rows[-1] == StreamEntry(70, WorkerEvent.body("step", "text 70").encode())
            for rows in readers
        )
        assert streams.statistics["range_pages"] == 2
        with pytest.raises(StreamUnavailable):
            await streams.read_entries("owner", "gap", 1)


class ConversationModel(StubModel):
    def __init__(self, *, after_failure=False, first_step=None):
        self.release = asyncio.Event()
        self.finish = asyncio.Event()
        self.calls = []
        self.after_failure = after_failure
        self.first_step = first_step

    async def stream(self, request):
        prompt = [item.content for item in request.messages if item.role == "user"][-1]
        self.calls.append(prompt)
        if prompt == "Next Run":
            yield ModelDelta(text="Next prefix.")
            await self.finish.wait()
            yield ModelResponse(text="Next prefix.")
        elif not request.tool_results:
            yield ModelDelta(text="Step one. ")
            if self.first_step is not None:
                await self.first_step.wait()
            yield ModelResponse(
                text="Step one. ",
                tool_calls=[
                    ToolCall(id="search", name="web_search", arguments={"query": "fixture"}),
                ],
            )
        else:
            yield ModelDelta(text="Step two. ")
            await self.release.wait()
            yield ModelDelta(text="Tail.")
            await self.finish.wait()
            if self.after_failure:
                yield ModelDelta(text=" Last.")
            yield ModelResponse(text="Step two. Tail." + (" Last." if self.after_failure else ""))


async def wait_until_published(api, run_id, count):
    async with asyncio.timeout(5):
        while True:
            row = await api.state.store.get_run(auth(), run_id)
            stream = api.state.store.streams
            if row["state"] == "running" and stream.statistics["body_batches_written"] >= count:
                return
            await asyncio.sleep(0.02)


async def test_cold_snapshots_skip_completed_step_and_repair_lost_wakes(
    tmp_path, redis_container, monkeypatch
):
    settings = await redis_settings(tmp_path, redis_container)
    model = ConversationModel()
    async with live_api(settings, model=model) as (worker_api, client):
        async with live_api(settings, embedded_worker=False) as (reader_api, second):
            room = await conversation(client)
            mid = await receipt(client, room, "Two Steps", "first")
            store = worker_api.state.store
            rid = (await inspect_message(store, mid))["run_id"]
            await wait_until_published(worker_api, rid, 2)
            stream = reader_api.state.store.streams
            monkeypatch.setattr(stream, "_wake_local", lambda _data: None)
            path = f"/conversations/{room}/stream?stream_version=3"
            async with client.stream("GET", path, headers=headers()) as a:
                async with second.stream("GET", path, headers=headers()) as b:
                    feeds = [receive(a), receive(b)]
                    for feed in feeds:
                        view = (await anext(feed))["data"]["baseline"]
                        assert view["text"] == "Step one. Step two. "
                        assert view["source"] == "redis"
                    model.release.set()
                    for feed in feeds:
                        delta = (await until(feed, "message.delta"))["data"]
                        assert delta["text"] == "Tail."
                        assert delta["source"] == "redis"
                    model.finish.set()
                    for feed in feeds:
                        terminal = await until(feed, "run.finished")
                        assert terminal["data"]["state"] == "succeeded"
            events, _ = await store.read_events(auth(), rid, 0)
            assert not [event for event in events if event["type"] == "message.delta"]
            key = stream.key(rid, 1)
            rows = await stream.client.xrange(key)
            assert [identifier for identifier, _ in rows] == [
                f"{i}-0" for i in range(1, len(rows) + 1)
            ]
            entries = [WorkerEvent.decode(fields["event"]) for _, fields in rows]
            deltas = [event for event in entries if event.kind == "message.delta"]
            assert [event.data["text"] for event in deltas] == ["Step one. ", "Step two. ", "Tail."]
            assert deltas[0].step_id != deltas[1].step_id
            assert all(event.pg_seq is None for event in deltas)
            assert stream.statistics["snapshots_verified"] >= 1
            assert (await transcript(client, room))[-1]["content"] == "Step one. Step two. Tail."


async def test_warm_reader_rebases_completed_step_exactly_once(tmp_path, redis_container):
    first_step = asyncio.Event()
    model = ConversationModel(first_step=first_step)
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, model=model) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Two Steps", "rebase")
        rid = (await inspect_message(api.state.store, mid))["run_id"]
        await wait_until_published(api, rid, 1)
        path = f"/conversations/{room}/stream?stream_version=3"
        async with client.stream("GET", path, headers=headers()) as response:
            events = receive(response)
            shown = (await anext(events))["data"]["baseline"]["text"]
            assert shown == "Step one. "
            first_step.set()
            await wait_until_published(api, rid, 2)
            async with asyncio.timeout(5):
                async for event in events:
                    if event["type"] == "conversation.snapshot":
                        shown = event["data"]["baseline"]["text"]
                    elif event["type"] == "message.delta":
                        shown += event["data"]["text"]
                    assert shown.count("Step one. ") == 1
                    if shown == "Step one. Step two. ":
                        break
                else:
                    pytest.fail("The reader never displayed the second Step")
            async with client.stream("GET", path, headers=headers()) as reopened:
                baseline = (await anext(receive(reopened)))["data"]["baseline"]
                assert baseline["text"] == shown and baseline["source"] == "redis"
            model.release.set()
            model.finish.set()
            assert (await until(events, "run.finished"))["data"]["state"] == "succeeded"
        assert (await transcript(client, room))[-1]["content"] == "Step one. Step two. Tail."


async def test_redis_outage_keeps_pg_terminal_and_next_run_can_stream(
    tmp_path, redis_container, monkeypatch
):
    settings = await redis_settings(tmp_path, redis_container)
    model = ConversationModel(after_failure=True)
    name, _ = redis_container
    async with live_api(settings, model=model) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Two Steps", "first")
        store = api.state.store
        writer_degraded = asyncio.Event()
        mark = store.mark_stream_degraded

        async def observe(lease):
            event = await mark(lease)
            writer_degraded.set()
            return event

        monkeypatch.setattr(store, "mark_stream_degraded", observe)
        rid = (await inspect_message(store, mid))["run_id"]
        await wait_until_published(api, rid, 2)
        path = f"/conversations/{room}/stream?stream_version=3"
        async with client.stream("GET", path, headers=headers()) as response:
            events = receive(response)
            assert (await anext(events))["data"]["baseline"]["text"] == "Step one. Step two. "
            await asyncio.to_thread(
                subprocess.run,
                ["docker", "pause", name],
                check=True,
                capture_output=True,
                timeout=10,
            )
            try:
                model.release.set()
                assert (await until(events, "stream.degraded"))["data"]["run_id"] == rid
                async with asyncio.timeout(5):
                    await writer_degraded.wait()
            finally:
                await asyncio.to_thread(
                    subprocess.run,
                    ["docker", "unpause", name],
                    check=True,
                    capture_output=True,
                    timeout=10,
                )

            async def redis_reachable():
                try:
                    return await store.streams.command(store.streams.client.ping)
                except REDIS_ERRORS:
                    return False

            await wait_condition(redis_reachable, "Redis did not resume")
            # The module owns this Redis. Lose its transient data without remapping its host port.
            assert await store.streams.client.flushdb()
            async with client.stream("GET", path, headers=headers()) as refreshed:
                fresh = (await anext(receive(refreshed)))["data"]
                assert fresh["degraded"] and fresh["baseline"]["text"] == "Step one. "
            model.finish.set()
            async with asyncio.timeout(5):
                async for event in events:
                    assert event["type"] != "message.delta"
                    if event["type"] == "run.finished":
                        assert event["data"]["state"] == "succeeded"
                        break
                else:
                    pytest.fail("The degraded stream lost its terminal state")
        assert (await transcript(client, room))[-1]["content"] == "Step one. Step two. Tail. Last."
        trace, _ = await store.read_events(auth(), rid, 0)
        assert len([event for event in trace if event["type"] == "stream.writer_degraded"]) == 1
        assert model.calls == ["Two Steps", "Two Steps"]

        model.finish.clear()
        next_mid = await receipt(client, room, "Next Run", "second")
        next_id = (await inspect_message(store, next_mid))["run_id"]
        await wait_until_published(api, next_id, 3)
        async with client.stream("GET", path, headers=headers()) as response:
            view = (await anext(receive(response)))["data"]
            assert view["baseline"]["text"] == "Next prefix." and not view["degraded"]
            assert view["baseline"]["source"] == "redis"
            model.finish.set()
        assert (await wait_run(client, next_id))["state"] == "succeeded"


async def test_reader_only_failure_shares_pg_status_and_healthy_api_keeps_streaming(
    tmp_path, redis_container, monkeypatch
):
    settings = await redis_settings(tmp_path, redis_container)
    model = ConversationModel()
    async with live_api(settings, model=model) as (healthy, client):
        async with live_api(settings, embedded_worker=False) as (affected, isolated):
            room = await conversation(client)
            mid = await receipt(client, room, "Two Steps", "isolated-read")
            rid = (await inspect_message(healthy.state.store, mid))["run_id"]
            await wait_until_published(healthy, rid, 2)
            path = f"/conversations/{room}/stream?stream_version=3"
            store = affected.state.store
            status_calls = 0
            status_view = store.conversation_status_view

            async def count_status(*args, **kwargs):
                nonlocal status_calls
                status_calls += 1
                return await status_view(*args, **kwargs)

            async def fail_read(*_args, **_kwargs):
                raise TimeoutError("Only this API lost its Redis connection")

            async with (
                client.stream("GET", path, headers=headers()) as live,
                isolated.stream("GET", path, headers=headers()) as a,
                isolated.stream("GET", path, headers=headers()) as b,
            ):
                good, first, second = [receive(feed) for feed in (live, a, b)]
                for feed in (good, first, second):
                    assert (await anext(feed))["data"]["baseline"]["text"] == "Step one. Step two. "
                monkeypatch.setattr(store, "conversation_status_view", count_status)
                with monkeypatch.context() as broken:
                    broken.setattr(store.streams, "read_entries", fail_read)
                    model.release.set()
                    assert (await until(good, "message.delta"))["data"]["source"] == "redis"
                    for feed in (first, second):
                        assert (await until(feed, "stream.degraded"))["data"]["run_id"] == rid
                statuses = await asyncio.gather(
                    until(first, "conversation.snapshot"), until(second, "conversation.snapshot")
                )
                assert all(view["data"]["status_only"] for view in statuses)
                assert status_calls == 1
                async with client.stream(
                    "GET",
                    path,
                    params={"stream_version": 3, "degraded_run": rid},
                    headers=headers(),
                ) as reconnected:
                    fresh = (await anext(receive(reconnected)))["data"]
                    assert fresh["degraded"] and fresh["baseline"]["retain_prefix"]
                model.finish.set()
                for feed in (good, first, second):
                    assert (await until(feed, "run.finished"))["data"]["state"] == "succeeded"
            trace, _ = await healthy.state.store.read_events(auth(), rid, 0)
            assert not any(event["type"] == "stream.writer_degraded" for event in trace)
            assert (await transcript(client, room))[-1]["content"] == "Step one. Step two. Tail."


async def test_handoff_reads_successor_first_batch_written_before_switch(
    tmp_path, redis_container, monkeypatch
):
    release_successor = asyncio.Event()

    class HandoffModel(StubModel):
        async def stream(self, request):
            prompt = [item.content for item in request.messages if item.role == "user"][-1]
            if prompt == "Previous Run":
                yield ModelDelta(text="Previous prefix.")
                await asyncio.Future()
            yield ModelDelta(text="Successor prefix.")
            await release_successor.wait()
            yield ModelResponse(text="Successor prefix.")

    settings = await redis_settings(tmp_path, redis_container)
    resume_reader = asyncio.Event()
    async with live_api(settings, model=HandoffModel()) as (api, client):
        room = await conversation(client)
        store = api.state.store
        receipt_id = await receipt(client, room, "Previous Run", "old-run")
        first_run = (await inspect_message(store, receipt_id))["run_id"]
        await wait_until_published(api, first_run, 1)
        read = conversation_events.read_conversation_batch

        async def hold_reader(store, auth, cid, watch=None, degraded=False):
            if watch and watch.run_id == first_run:
                await resume_reader.wait()
            return await read(store, auth, cid, watch, degraded)

        monkeypatch.setattr(conversation_events, "read_conversation_batch", hold_reader)
        try:
            async with client.stream(
                "GET", f"/conversations/{room}/stream?stream_version=3", headers=headers()
            ) as r:
                events = receive(r)
                assert (await anext(events))["data"]["baseline"]["text"] == "Previous prefix."
                response = await client.post(f"/runs/{first_run}/cancel", headers=headers())
                assert response.status_code == 202
                mid = await receipt(client, room, "Successor", "new-run")
                successor = (await inspect_message(store, mid))["run_id"]
                await wait_until_published(api, successor, 2)
                resume_reader.set()
                assert (await until(events, "run.finished"))["run_id"] == first_run
                snapshot = (await until(events, "conversation.snapshot"))["data"]["baseline"]
                assert snapshot["run_id"] == successor and snapshot["source"] == "redis"
                assert snapshot["text"] == "Successor prefix."
                release_successor.set()
                assert (await until(events, "run.finished"))["run_id"] == successor
        finally:
            resume_reader.set()
            release_successor.set()


async def test_takeover_ignores_late_redis_rows_from_old_generation(tmp_path, redis_container):
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (api, client):
        room = await conversation(client)
        store = api.state.store
        mid = await receipt(client, room, "Run with takeover", "takeover")
        rid = (await inspect_message(store, mid))["run_id"]

        async def append(run, step_id, writer, text):
            lease = RunLease.from_run(run)
            async with store.transaction() as db:
                await store.require_lease(db, lease)
            await writer.publish(WorkerEvent.body(step_id, text))

        first = await store.claim_run("first-owner", 30, run_id=rid)
        step = await store.start_step(first, "model", 1)
        old = store.streams.writer(first)
        await append(first, step, old, "Durable first. ")
        await store.finish_step(
            RunLease.from_run(first), step, output=ModelResponse(text="Durable first. ")
        )
        path = f"/conversations/{room}/stream?stream_version=3"
        async with client.stream("GET", path, headers=headers()) as response:
            events = receive(response)
            assert (await anext(events))["data"]["baseline"]["text"] == "Durable first. "
            async with store.transaction() as db:
                await db.execute(
                    runs.update()
                    .where(runs.c.id == rid)
                    .values(lease_until=sa.func.clock_timestamp())
                )
            recovered = (await store.reap_expired("next-owner", 30)).run
            with pytest.raises(LeaseLost):
                await append(first, step, old, "Lost lease")
            new = store.streams.writer(recovered)
            current = await store.start_step(recovered, "model", 2)
            await append(recovered, current, new, "New generation.")
            await old.publish(WorkerEvent.body(step, " Late Redis-only output."))
            async with asyncio.timeout(4):
                async for event in events:
                    if event["type"] == "conversation.snapshot":
                        snapshot = event["data"]["baseline"]
                        assert "Late Redis" not in snapshot["text"]
                        if snapshot["text"] == "Durable first. New generation.":
                            assert snapshot["generation"] == recovered["fencing_token"]
                            break
                    if event["type"] == "message.delta":
                        assert event["data"]["text"] == "New generation."
                        assert event["generation"] == recovered["fencing_token"]
                        break
                else:
                    pytest.fail("The reader never followed the recovered generation")
            assert (await store.streams.client.xrange(new.key))[0][0] == "1-0"


async def test_worker_takeover_keeps_the_durable_pg_delivery_choice(tmp_path, redis_container):
    class ResumedModel(StubModel):
        async def stream(self, request):
            yield ModelDelta(text="Recovered through PostgreSQL.")
            yield ModelResponse(text="Recovered through PostgreSQL.")

    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (first, client):
        cid = await conversation(client)
        mid = await receipt(client, cid, "Run after degradation", "read-only-after-recovery")
        store = first.state.store
        rid = (await inspect_message(store, mid))["run_id"]
        old = await store.claim_run("previous-owner", 30, run_id=rid)
        old_lease = RunLease.from_run(old)
        context = await RunContext.load(store, ResumedModel(), ToolRegistry(), settings, old)
        step_id, _ = await context.prepare_model_step(1, None)
        (admitted,) = await store.list_steps(rid)
        assert admitted["id"] == step_id and admitted["inputs_accepted"]
        assert admitted["input_message_ids"] == [mid] and admitted["execution"] is None
        await store.mark_stream_degraded(old_lease)
        async with store.transaction() as db:
            await db.execute(
                runs.update().where(runs.c.id == rid).values(lease_until=sa.func.clock_timestamp())
            )
        async with live_api(settings, model=ResumedModel()) as (second, _):
            final = await wait_run(client, rid)
            assert final["state"] == "succeeded"
            assert (await transcript(client, cid))[-1]["content"] == "Recovered through PostgreSQL."
            trace, _ = await second.state.store.read_events(auth(), rid, 0)
            assert any(event["type"] == "run.recovered" for event in trace)
            assert len([event for event in trace if event["type"] == "stream.writer_degraded"]) == 1
            assert not [event for event in trace if event["type"] == "message.delta"]
            assert not await store.streams.client.exists(
                store.streams.key(rid, old_lease.token + 1)
            )


@pytest.mark.parametrize("remove_tail", [True, False], ids=["missing-tail", "intact-prefix"])
async def test_degraded_takeover_rebases_open_connections_to_the_reconnect_body(
    tmp_path, redis_container, monkeypatch, remove_tail
):
    settings = replace(await redis_settings(tmp_path, redis_container), redis_recheck_interval=5)
    async with live_api(settings, embedded_worker=False) as (api, client):
        room = await conversation(client)
        store = api.state.store
        mid = await receipt(client, room, "Keep the completed Step", "degraded-takeover")
        rid = (await inspect_message(store, mid))["run_id"]
        first = await store.claim_run("first-owner", 30, run_id=rid)
        lease = RunLease.from_run(first)
        writer = store.streams.writer(first)
        async with asyncio.timeout(4):
            await store.streams.ready.wait()
        completed = "Completed. "
        old_tail = "Old unfinished tail."
        for iteration, text in enumerate((completed, old_tail), 1):
            step = await store.start_step(first, "model", iteration)
            await writer.publish(WorkerEvent.body(step, text))
            if iteration == 1:
                await store.finish_step(lease, step, output=ModelResponse(text=text))

        path = f"/conversations/{room}/stream?stream_version=3"
        completed_reads = []
        read_completed = conversation_events.read_completed_model_output

        async def count_completed_read(db, run_id, completed_steps):
            completed_reads.append(run_id)
            return await read_completed(db, run_id, completed_steps)

        monkeypatch.setattr(
            conversation_events, "read_completed_model_output", count_completed_read
        )
        async with (
            client.stream("GET", path, headers=headers()) as left,
            client.stream("GET", path, headers=headers()) as right,
        ):
            feeds = [receive(left), receive(right)]
            for feed in feeds:
                assert (await anext(feed))["data"]["baseline"]["text"] == completed + old_tail
            initial_reads = list(completed_reads)
            assert initial_reads and all(run_id == rid for run_id in initial_reads)
            if remove_tail:
                assert await store.streams.client.xdel(writer.key, "2-0") == 1
            else:
                assert await store.streams.client.xlen(writer.key) == 2
            initial_ranges = store.streams.statistics["range_pages"]
            await store.mark_stream_degraded(lease)
            for feed in feeds:
                async with asyncio.timeout(4):
                    notice = await anext(feed)
                    snapshot = await anext(feed) if notice["type"] == "stream.degraded" else notice
                assert snapshot["type"] == "conversation.snapshot"
                status = snapshot["data"]
                assert status["degraded"] and status["status_only"]
                assert status["baseline"]["retain_prefix"] and status["baseline"]["text"] == ""
                assert "source" not in status["baseline"]
                assert notice["type"] == "stream.degraded" and notice["data"]["run_id"] == rid
            assert store.streams.statistics["range_pages"] == initial_ranges
            assert completed_reads == initial_reads, (
                "Same-generation polls must never read model output"
            )

            late = StreamEntry(3, WorkerEvent.body(step, "Late Redis tail.").encode())
            await store.streams.client.xadd(writer.key, late.fields, id=late.stream_id)
            assert await store.streams.client.publish(store.streams.channel, writer.wake.payload())
            for feed in feeds:
                async with asyncio.timeout(4):
                    following = await anext(feed)
                assert following["type"] == "conversation.snapshot"
                assert following["data"]["status_only"] and following["data"]["degraded"]
                assert following["data"]["baseline"]["retain_prefix"]
                assert following["data"]["baseline"]["text"] == ""

            async with client.stream("GET", path, headers=headers()) as reopened:
                refreshed = (await anext(receive(reopened)))["data"]
                assert refreshed["degraded"] and refreshed["baseline"]["text"] == completed
                assert refreshed["baseline"]["generation"] == lease.token
                assert "source" not in refreshed["baseline"]
            assert store.streams.statistics["range_pages"] == initial_ranges
            assert completed_reads == [*initial_reads, rid], "A refresh reads one fresh PG baseline"
            completed_reads.clear()

            async with store.transaction() as db:
                await db.execute(
                    runs.update()
                    .where(runs.c.id == rid)
                    .values(lease_until=sa.func.clock_timestamp())
                )
            recovered = (await store.reap_expired("next-owner", 30)).run
            generation = recovered["fencing_token"]
            assert generation > lease.token

            async with client.stream("GET", path, headers=headers()) as reopened:
                fresh = (await anext(receive(reopened)))["data"]
                assert fresh["degraded"] and fresh["baseline"]["text"] == completed
                assert fresh["baseline"]["generation"] == generation

            for feed in feeds:
                async with asyncio.timeout(4):
                    async for event in feed:
                        assert event["type"] != "message.delta"
                        if event["type"] == "conversation.snapshot":
                            view = event["data"]
                            if view["baseline"]["generation"] == generation:
                                assert view["degraded"]
                                assert view["baseline"]["text"] == fresh["baseline"]["text"]
                                break
                    else:
                        pytest.fail("The existing stream did not follow the new lease")
                following = (await until(feed, "conversation.snapshot"))["data"]
                assert following["status_only"] and following["baseline"]["text"] == ""
            assert completed_reads == [rid, rid], "One shared takeover read and one reconnect read"
            assert store.streams.statistics["range_pages"] == initial_ranges


async def test_wake_notifications_are_sent_only_after_pg_commit(
    tmp_path, redis_container, monkeypatch
):
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (api, client):
        room = await conversation(client)
        store = api.state.store
        sent = []
        committed = store.streams.committed

        def record(notices):
            batch = list(notices)
            sent.extend(batch)
            committed(batch)

        monkeypatch.setattr(store.streams, "committed", record)
        with pytest.raises(RuntimeError):
            async with store.transaction() as db:
                db.info["stream_notices"][("rolled-back", "run.created")] = Wake(
                    room, "rolled-back", 0, "run.created"
                )
                assert not sent
                raise RuntimeError("Rollback")
        assert not sent
        mid = await receipt(client, room, "Committed", "command")
        rid = (await inspect_message(store, mid))["run_id"]
        assert Wake(room, rid, 0, "run.created") in sent


async def test_standalone_api_and_worker_share_the_redis_feed(tmp_path, redis_container):
    settings = await redis_settings(tmp_path, redis_container)
    model = Upstream()
    model.waiting.add("redis-probe")
    async with upstream_server(model) as base:
        harness = ProcessHarness(settings, tmp_path, base)
        harness.env.update(
            P04_REDIS_URL=settings.redis_url,
            P04_REDIS_RECHECK_SECONDS="0.15",
        )
        try:
            await harness.start_api()
            await harness.worker("publisher", P32_LEASE_SECONDS="12")
            room = await conversation(harness.client)
            mid = await receipt(harness.client, room, "P32 redis-probe", "process")
            rid = (await inspect_message(harness.store, mid))["run_id"]
            async with open_redis_streams(settings) as observer:

                async def has_body():
                    rows = await observer.client.xrange(observer.key(rid, 1))
                    return any(
                        WorkerEvent.decode(fields["event"]).kind == "message.delta"
                        for _, fields in rows
                    )

                await wait_condition(has_body, "Standalone Worker did not publish Redis output")
            async with harness.client.stream(
                "GET", f"/conversations/{room}/stream?stream_version=3", headers=headers()
            ) as response:
                feed = receive(response)
                baseline = (await anext(feed))["data"]["baseline"]
                assert baseline["source"] == "redis" and baseline["text"] == "Started redis-probe. "
                model.release["redis-probe"].set()
                assert (await until(feed, "run.finished"))["data"]["state"] == "succeeded"
            assert (await transcript(harness.client, room))[-1][
                "content"
            ] == "Started redis-probe. Finished."
            assert model.calls["redis-probe"] == 1
        finally:
            model.release["redis-probe"].set()
            await harness.close()


async def test_only_the_active_pg_model_can_extend_the_live_draft(tmp_path, redis_container):
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (api, client):
        room = await conversation(client)
        store = api.state.store
        mid = await receipt(client, room, "Bound draft", "step-filter")
        rid = (await inspect_message(store, mid))["run_id"]
        run = await store.claim_run("worker", 30, run_id=rid)
        writer = store.streams.writer(run)
        done = await store.start_step(run, "model", 1)
        await writer.publish(WorkerEvent.body(done, "From Redis only"))
        await store.finish_step(
            RunLease.from_run(run), done, output=ModelResponse(text="From PostgreSQL. ")
        )
        active = await store.start_step(run, "model", 2)
        await writer.publish(WorkerEvent.body("unrelated", "Ignore this."))
        await writer.publish(WorkerEvent.body(active, "Live. "))
        path = f"/conversations/{room}/stream?stream_version=3"
        async with client.stream("GET", path, headers=headers()) as response:
            feed = receive(response)
            assert (await anext(feed))["data"]["baseline"]["text"] == "From PostgreSQL. Live. "
            await writer.publish(WorkerEvent.body(done, "Late completed body"))
            await writer.publish(WorkerEvent.body("unrelated", "Not a PG model"))
            await writer.publish(WorkerEvent.body(active, "Tail."))
            delta = await until(feed, "message.delta")
            assert delta["step_id"] == active and delta["data"]["text"] == "Tail."
        async with client.stream("GET", path, headers=headers()) as reopened:
            baseline = (await anext(receive(reopened)))["data"]["baseline"]
            assert baseline["text"] == "From PostgreSQL. Live. Tail."
