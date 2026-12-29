import asyncio
import os
from contextlib import aclosing
from dataclasses import replace
from time import monotonic, perf_counter

import pytest
import sqlalchemy as sa
from app.contracts import ModelResponse, ToolCall, failure
from app.db.run_lease import LeaseLost, RunLease
from app.db.schema import memberships, messages, runs
from app.streaming import conversation_events as sse
from app.streaming import redis_streams
from app.streaming.stream_protocol import WorkerEvent
from app.worker import running_worker
from conftest import (
    FakeWebSearch,
    StubModel,
    auth,
    conversation,
    database_settings,
    headers,
    parse_sse,
    wait_run,
)
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings, requires_redis
from test_auth_sessions import browser_cookie, login, register, write_scope
from test_chat_history import inspect_message, receipt, transcript
from test_file_upload_http import live_api


async def receive(response):
    async for line in response.aiter_lines():
        if line.startswith("data: "):
            (event,) = parse_sse(line)
            yield event


async def until(events, kind):
    async with asyncio.timeout(8):
        async for event in events:
            if event["type"] == kind:
                return event
    pytest.fail(f"Stream closed before {kind}")


async def queued_run(api, client, cid, key):
    mid = await receipt(client, cid, key, key)
    return (await inspect_message(api.state.store, mid))["run_id"]


@requires_redis
async def test_reconnect_uses_durable_prefix_and_replaces_generation(tmp_path, redis_container):
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        rid = await queued_run(api, client, cid, "first")
        store = api.state.store
        row = await store.claim_run("first", 30, run_id=rid)
        lease = RunLease.from_run(row)
        step = await store.start_step(row, "model", 1)
        writer = store.streams.writer(row)
        await writer.publish(WorkerEvent.body(step, "prefix "))
        original_watch = (await sse.read_conversation_batch(store, auth(), cid)).watch
        path = f"/conversations/{cid}/stream?stream_version=3"
        cursor = {"Last-Event-ID": "999999"}
        async with client.stream("GET", path, headers=headers() | cursor) as response:
            assert response.status_code == 200
            events = receive(response)
            snapshot = (await anext(events))["data"]
            prefix = snapshot["baseline"]
            assert prefix["text"] == "prefix " and prefix["run_id"] == rid
            assert prefix["generation"] == lease.token
            assert prefix["active_step"]["stepId"] == step
            await writer.publish(WorkerEvent.body(step, "suffix"))
            event = await until(events, "message.delta")
            assert event["stream_id"] == "2-0" and event["generation"] == lease.token
            assert "pg_seq" not in event and "seq" not in event
            await store.finish_step(lease, step, output=ModelResponse(text="prefix suffix"))
            async with store.engine.connect() as db:
                saved_id, published = (
                    await db.execute(
                        sa.select(messages.c.id, messages.c.published).where(
                            messages.c.source_step_id == step
                        )
                    )
                ).one()
                assert not published
            assert event["data"]["text"] == "suffix"

            async with store.transaction() as db:
                await db.execute(
                    runs.update()
                    .where(runs.c.id == rid)
                    .values(lease_until=sa.func.clock_timestamp())
                )
            recovered = (await store.reap_expired("second", 30)).run
            replacement = (await until(events, "conversation.snapshot"))["data"]["baseline"]
            assert replacement["generation"] == recovered["fencing_token"] > lease.token
            assert replacement["text"] == "prefix suffix"
            with pytest.raises(LeaseLost):
                await store.mark_first_output(lease, step, 1)

        async with client.stream("GET", path, headers=headers() | cursor) as response:
            cold = (await anext(receive(response)))["data"]["baseline"]
            assert cold == replacement

        recovered_lease = RunLease.from_run(recovered)
        await store.fail_run(
            recovered_lease, failure("internal", "fixture", "Finished", "runtime").error
        )
        stale_view = await sse.read_conversation_batch(store, auth(), cid, original_watch)
        terminal, snapshot, idle = stale_view.events
        assert (
            terminal["type"] == "run.finished" and terminal["generation"] == recovered_lease.token
        )
        assert snapshot["data"]["latest_message_id"] == terminal["data"]["message_id"]
        assert idle["type"] == "conversation.idle"
        formal = next(
            message
            for message in await transcript(client, cid)
            if message["id"] == terminal["data"]["message_id"]
        )
        assert formal["content"] == "prefix suffix" and formal["interrupted"]
        assert formal["published"] and formal["id"] == saved_id
        assert formal["parts"] == [
            {"type": "text", "message_id": saved_id, "content": "prefix suffix"}
        ]


async def test_terminal_then_successor_on_one_connection(tmp_path):
    settings = await database_settings(tmp_path)
    async with live_api(settings, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        first = await queued_run(api, client, cid, "first")
        store = api.state.store
        lease = RunLease.from_run(await store.claim_run("first", 30, run_id=first))
        async with client.stream(
            "GET", f"/conversations/{cid}/stream?stream_version=3", headers=headers()
        ) as res:
            events = receive(res)
            initial = (await anext(events))["data"]
            assert initial["cancellable_run_ids"] == [first]
            stopped = await client.post(f"/runs/{first}/cancel", headers=headers())
            assert stopped.status_code == 202
            second = await queued_run(api, client, cid, "successor")
            while True:
                view = (await until(events, "conversation.snapshot"))["data"]
                if len(view["active_runs"]) == 2:
                    break
            assert view["stream_run_id"] == first and view["cancellable_run_ids"] == [second]
            await store.fail_run(lease, None)
            terminal = await until(events, "run.finished")
            assert (terminal["run_id"], terminal["data"]["state"]) == (first, "cancelled")
            successor = (await until(events, "conversation.snapshot"))["data"]
            assert successor["stream_run_id"] == second
            assert successor["baseline"]["text"] == ""
            async with running_worker(store, settings, model=StubModel(), search=FakeWebSearch()):
                result = await until(events, "run.finished")
                assert result["run_id"] == second and result["data"]["state"] == "succeeded"
                final = (await anext(events))["data"]
                assert final["latest_message_id"] == result["data"]["message_id"]
                assert final["active_runs"] == []
                assert (await anext(events))["type"] == "conversation.idle"
                with pytest.raises(StopAsyncIteration):
                    await anext(events)
            messages = await transcript(client, cid)
            assert [m["id"] for m in messages if m["role"] == "assistant"] == [
                result["data"]["message_id"]
            ]


@pytest.mark.parametrize("failed", [False, True])
async def test_first_frame_exposes_already_committed_terminal_result(tmp_path, failed):
    class InstantModel(StubModel):
        async def complete(self, request):
            if failed:
                raise failure(
                    "upstream_permanent", "model_fixture_error", "Fixture failed", "model"
                )
            return ModelResponse(text="Formal answer")

    settings = await database_settings(tmp_path)
    async with live_api(settings, model=InstantModel()) as (api, client):
        cid = await conversation(client)
        rid = await queued_run(api, client, cid, "instant")
        terminal = await wait_run(client, rid)
        assert terminal["state"] == ("failed" if failed else "succeeded")
        response = await client.get(
            f"/conversations/{cid}/stream?stream_version=3", headers=headers()
        )
        snapshot, idle = parse_sse(response.text)
        assert snapshot["type"] == "conversation.snapshot" and idle["type"] == "conversation.idle"
        view = snapshot["data"]
        assert view["active_runs"] == [] and view["baseline"] is None
        assert view["latest_finished_run_id"] == rid
        messages = await transcript(client, cid)
        assert view["latest_message_id"] == (None if failed else messages[-1]["id"])


async def test_snapshot_recovers_task_proposal_after_fast_terminal_commit(tmp_path):
    class ProposalModel(StubModel):
        async def complete(self, request):
            if request.tool_results:
                return ModelResponse(text="Awaiting confirmation")
            return ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="task-fixture",
                        name="create_task",
                        arguments={
                            "title": "Recurring task",
                            "instruction": "Check the report",
                            "mode": "immediate",
                        },
                    )
                ]
            )

    settings = await database_settings(tmp_path)
    async with live_api(settings, model=ProposalModel()) as (api, client):
        cid = await conversation(client)
        rid = await queued_run(api, client, cid, "task proposal")
        assert (await wait_run(client, rid))["state"] == "succeeded"
        response = await client.get(
            f"/conversations/{cid}/stream?stream_version=3", headers=headers()
        )
        snapshot, idle = parse_sse(response.text)
        (proposal_id,) = snapshot["data"]["pending_proposal_ids"]
        proposal = await client.get(f"/task-proposals/{proposal_id}", headers=headers())
        assert proposal.json()["status"] == "pending" and idle["type"] == "conversation.idle"


@requires_redis
async def test_suspended_reader_releases_connection_and_replays_bounded_pages(
    tmp_path, monkeypatch, redis_container
):
    monkeypatch.setattr(redis_streams, "READ_PAGE_SIZE", 2)
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        rid = await queued_run(api, client, cid, "slow")
        store = api.state.store
        run = await store.claim_run("writer", 30, run_id=rid)
        writer = store.streams.writer(run)
        step = await store.start_step(run, "model", 1)
        owner = auth()
        initial = await sse.read_conversation_batch(store, owner, cid)
        slow_reader = sse.conversation_stream(
            store,
            owner,
            cid,
            initial,
            settings,
            api.state.conversation_access,
            api.state.degraded_polls,
        )
        async with aclosing(slow_reader):
            assert parse_sse(await anext(slow_reader))[0]["data"]["baseline"]["text"] == ""
            assert store.engine.sync_engine.pool.checkedout() == 0
            parts = [str(i) for i in range(7)]
            for part in parts:
                await writer.publish(WorkerEvent.body(step, part))
            async with client.stream(
                "GET", f"/conversations/{cid}/stream?stream_version=3", headers=headers()
            ) as fast:
                assert (await anext(receive(fast)))["data"]["baseline"]["text"] == "".join(parts)
            replayed = []
            async with asyncio.timeout(2):
                for _ in parts:
                    (event,) = parse_sse(await anext(slow_reader))
                    replayed.append(event["data"]["text"])
                    assert store.engine.sync_engine.pool.checkedout() == 0
            assert replayed == parts


@pytest.mark.parametrize("drop_notice", [False, True])
async def test_subscription_stops_when_membership_is_revoked(tmp_path, monkeypatch, drop_notice):
    if drop_notice:
        from app.streaming.conversation_access import ConversationAccess

        monkeypatch.setattr(ConversationAccess, "notice", lambda *_: None)
    settings = replace(
        await database_settings(tmp_path),
        stream_auth_interval=0.3,
        stream_auth_max_age=0.6,
        degraded_poll_interval=0.2,
    )
    async with live_api(settings, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        await queued_run(api, client, cid, "protected")
        path = f"/conversations/{cid}/stream?stream_version=3"
        for foreign in ("user-a2", "user-b"):
            assert (await client.get(path, headers=headers(foreign))).status_code == 404
        async with client.stream("GET", path, headers=headers()) as response:
            events = receive(response)
            assert (await anext(events))["type"] == "conversation.snapshot"
            started = perf_counter()
            async with api.state.store.transaction() as db:
                await db.execute(
                    memberships.update()
                    .where(
                        memberships.c.tenant_id == "tenant-a",
                        memberships.c.user_id == "user-a",
                    )
                    .values(status="inactive")
                )
            async with asyncio.timeout(3):
                async for frame in events:
                    assert drop_notice and frame["type"] == "conversation.snapshot"
                    assert frame["data"]["status_only"] and not frame["data"]["baseline"]["text"]
            elapsed = (perf_counter() - started) * 1000
            print(f"R04_STOP scope=demo-membership notice_dropped={drop_notice} ms={elapsed:.1f}")
        assert (await client.get(path, headers=headers())).status_code == 401


async def test_subscription_rechecks_cookie_logout(tmp_path):
    settings = await database_settings(tmp_path)
    async with live_api(settings, login=True, embedded_worker=False) as (_api, client):
        await register(client, "live-stream-user")
        scope = write_scope(await login(client, "live-stream-user"))
        room = await client.post("/conversations", headers=scope, json={})
        assert room.status_code == 201
        cid = room.json()["id"]
        response = await client.post(
            f"/conversations/{cid}/messages",
            headers=scope | {"Idempotency-Key": "logout-probe"},
            json={"message": "Queued while authenticated"},
        )
        assert response.status_code == 202
        path = f"/conversations/{cid}/stream?stream_version=3"
        async with client.stream("GET", path, headers=scope) as response:
            events = receive(response)
            assert (await anext(events))["type"] == "conversation.snapshot"
            assert (await client.post("/auth/logout", headers=scope)).status_code == 204
            with pytest.raises(StopAsyncIteration):
                async with asyncio.timeout(3):
                    await anext(events)


@pytest.mark.parametrize("change", ["logout", "tenant", "membership"])
async def test_identity_notice_scopes_active_connections_across_apis(tmp_path, change):
    settings = await database_settings(tmp_path)
    async with live_api(settings, login=True, embedded_worker=False) as (writer, first):
        async with live_api(settings, login=True, embedded_worker=False) as (reader, second):
            await register(first, "stream-actor-r04d")
            principal = await login(first, "stream-actor-r04d")
            scope = write_scope(principal)
            alternate = await login(second, "stream-actor-r04d")
            room = (await first.post("/conversations", headers=scope, json={})).json()["id"]
            reply = await first.post(
                f"/conversations/{room}/messages",
                headers=scope | {"Idempotency-Key": "hold-active"},
                json={"message": "Keep the Run active"},
            )
            assert reply.status_code == 202
            run = await writer.state.store.claim_run("fixture", 30)
            assert run is not None
            name, cookie = browser_cookie(first)
            affected = scope | {"Cookie": f"{name}={cookie}"}
            path = f"/conversations/{room}/stream?stream_version=3"
            async with asyncio.timeout(3):
                await reader.state.conversation_access.connected.wait()
            async with (
                second.stream("GET", path, headers=affected) as a,
                second.stream("GET", path, headers=write_scope(alternate)) as b,
            ):
                original, other = receive(a), receive(b)
                for feed in (original, other):
                    assert (await anext(feed))["data"]["stream_run_id"] == run["id"]
                started = perf_counter()
                if change == "logout":
                    assert (await first.post("/auth/logout", headers=scope)).status_code == 204
                elif change == "tenant":
                    team = await first.post("/teams", json={"name": "Other room"}, headers=scope)
                    assert team.status_code == 201
                    response = await first.post(
                        "/auth/tenant", headers=scope, json={"tenant_id": team.json()["id"]}
                    )
                    assert response.status_code == 200
                else:
                    async with writer.state.store.transaction() as db:
                        await db.execute(
                            memberships.update()
                            .where(
                                memberships.c.tenant_id == principal["tenant_id"],
                                memberships.c.user_id == principal["user_id"],
                            )
                            .values(status="inactive")
                        )
                with pytest.raises(StopAsyncIteration):
                    async with asyncio.timeout(2):
                        await anext(original)
                if change == "membership":
                    with pytest.raises(StopAsyncIteration):
                        async with asyncio.timeout(2):
                            await anext(other)
                print(f"R04_STOP scope={change} ms={(perf_counter() - started) * 1000:.1f}")
                if change != "membership":
                    step = await writer.state.store.start_step(run, "model", 1)
                    await writer.state.store.succeed_run(run, step, "Still authorized")
                    async with asyncio.timeout(6):
                        async for next_event in other:
                            if next_event["type"] == "run.finished":
                                assert next_event["data"]["state"] == "succeeded"
                                break
                        else:
                            pytest.fail("Unrelated login lost its stream")


@pytest.mark.parametrize(
    "restore,auth_interval,max_age",
    [
        (False, 0.1, 0.35),
        (True, 0.1, 0.35),
        pytest.param(
            False,
            10,
            15,
            marks=pytest.mark.skipif(
                os.getenv("P04_JOINT_ACCEPTANCE") != "1",
                reason="Times the default authorization window",
            ),
        ),
    ],
)
async def test_pg_unavailable_preserves_run_and_enforces_auth_window(
    tmp_path, monkeypatch, restore, auth_interval, max_age
):
    settings = replace(
        await database_settings(tmp_path),
        degraded_poll_interval=0.05,
        heartbeat_interval=1,
        stream_auth_interval=auth_interval,
        stream_auth_max_age=max_age,
    )
    async with live_api(settings, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        rid = await queued_run(api, client, cid, "pg-offline")
        read = sse.read_conversation_batch
        async with client.stream(
            "GET", f"/conversations/{cid}/stream?stream_version=3", headers=headers()
        ) as r:
            events = receive(r)
            assert (await anext(events))["data"]["stream_run_id"] == rid
            actor = next(iter(api.state.conversation_access.actors.values()))
            last_success = actor.checked_at

            async def unavailable(*_args, **_kwargs):
                raise TimeoutError("PostgreSQL is unavailable")

            with monkeypatch.context() as fault:
                fault.setattr(sse, "read_conversation_batch", unavailable)
                fault.setattr(api.state.store, "revalidate_chat_actor", unavailable)
                await until(events, "stream.unavailable")
                if not restore:
                    with pytest.raises(StopAsyncIteration):
                        async with asyncio.timeout(max_age + 2):
                            await anext(events)
                    elapsed = monotonic() - last_success
                    assert max_age <= elapsed <= max_age + 1.5
                    print(f"R04_STOP scope=auth-window max_age={max_age}s ms={elapsed * 1000:.1f}")
            if restore:
                await until(events, "stream.available")
            batch = await read(api.state.store, auth(), cid)
            assert batch.events[0]["data"]["stream_run_id"] == rid
            assert batch.events[0]["data"]["latest_finished_run_id"] is None


async def test_concurrent_subscribers_share_inflight_identity_check(tmp_path, monkeypatch):
    settings = await database_settings(tmp_path)
    async with live_api(settings, embedded_worker=False) as (api, _):
        access = api.state.conversation_access
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []
        verify = api.state.store.revalidate_chat_actor

        async def hold_check(db, actor):
            calls.append(actor)
            entered.set()
            await release.wait()
            await verify(db, actor)

        monkeypatch.setattr(api.state.store, "revalidate_chat_actor", hold_check)
        owner = auth()
        async with asyncio.timeout(3), asyncio.TaskGroup() as checks:
            await access.connected.wait()
            with (
                access.watch(owner, asyncio.Event()) as a,
                access.watch(owner, asyncio.Event()) as b,
            ):
                first = checks.create_task(access.verify(owner, a))
                await entered.wait()
                second = checks.create_task(access.verify(owner, b))
                await asyncio.sleep(0)
                assert not second.done()
                release.set()
                assert await first and await second
        assert len(calls) == 1


@requires_redis
async def test_identity_revocation_discards_the_unsent_tail_of_an_sse_page(
    tmp_path, redis_container
):
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        rid = await queued_run(api, client, cid, "buffered-revocation")
        store = api.state.store
        run = await store.claim_run("writer", 30, run_id=rid)
        writer = store.streams.writer(run)
        step = await store.start_step(run, "model", 1)
        owner = auth()
        access = api.state.conversation_access
        async with asyncio.timeout(3):
            await access.connected.wait()
        initial = await sse.read_conversation_batch(store, owner, cid)
        stream = sse.conversation_stream(
            store, owner, cid, initial, settings, access, api.state.degraded_polls
        )
        async with aclosing(stream) as sender:
            assert parse_sse(await anext(sender))[0]["type"] == "conversation.snapshot"
            await writer.publish(WorkerEvent.body(step, "First authorized part."))
            await writer.publish(WorkerEvent.body(step, "Unsent after revocation."))
            assert parse_sse(await anext(sender))[0]["data"]["text"] == "First authorized part."
            actor = next(iter(access.actors.values()))
            wake = next(iter(actor.waiters))
            wake.clear()
            async with store.transaction() as db:
                await db.execute(
                    memberships.update()
                    .where(
                        memberships.c.tenant_id == owner.tenant_id,
                        memberships.c.user_id == owner.user_id,
                    )
                    .values(status="inactive")
                )
            async with asyncio.timeout(2):
                await wake.wait()
            assert actor.dirty
            with pytest.raises(StopAsyncIteration):
                await anext(sender)


@requires_redis
async def test_overflow_resynchronizes_only_the_slow_reader(tmp_path, redis_container):
    settings = await redis_settings(tmp_path, redis_container)
    async with live_api(settings, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        rid = await queued_run(api, client, cid, "overflow")
        store = api.state.store
        run = await store.claim_run("writer", 30, run_id=rid)
        writer = store.streams.writer(run)
        step = await store.start_step(run, "model", 1)
        owner = auth()
        slow_reader = sse.conversation_stream(
            store,
            owner,
            cid,
            None,
            settings,
            api.state.conversation_access,
            api.state.degraded_polls,
        )
        async with aclosing(slow_reader):
            assert parse_sse(await anext(slow_reader))[0]["data"]["baseline"]["text"] == ""
            for _ in range(129):
                await writer.publish(WorkerEvent.body(step, "x"))
            url = f"/conversations/{cid}/stream?stream_version=3"
            async with client.stream("GET", url, headers=headers()) as fast:
                assert (await anext(receive(fast)))["data"]["baseline"]["text"] == "x" * 129
            assert parse_sse(await anext(slow_reader))[0]["type"] == "stream.degraded"
            with pytest.raises(StopAsyncIteration):
                await anext(slow_reader)
