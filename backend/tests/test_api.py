import asyncio

import pytest
import sqlalchemy as sa
from app.auth import AuthContext, FakeIdentity
from app.db.schema import messages, run_events, runs
from conftest import (
    TEST_ORIGIN,
    auth,
    conversation,
    expire_legacy_lease,
    headers,
    message_run_id,
    open_store,
    persisted_events,
    post_message,
    queue_chat,
    running_app,
    submit,
    wait_persisted_event,
    wait_run,
)
from test_schedules import create


async def test_successful_chat_trace_and_saved_message(harness):
    api, client, model, search = harness
    conv = await conversation(client)
    request_headers = headers(key="successful-chat")
    accepted = await post_message(client, conv, "搜索 P0 Agent", request_headers)
    assert accepted.status_code == 202
    assert accepted.json() == {"conversation_id": conv, "message_id": accepted.json()["message_id"]}
    run_id = await message_run_id(client, conv, accepted.json()["message_id"], request_headers)
    run = await wait_run(client, run_id)
    assert run["state"] == "succeeded" and run["error"] is None
    assert run["usage"] == {"input_tokens": 20, "output_tokens": 10, "total_tokens": 30}
    assert run["tenant_id"] == "tenant-a" and run["user_id"] == "user-a"
    assert "request_fingerprint" not in run
    assert run["conversation_id"] == conv and run["trigger"] == "message"
    assert run["created_at"] and run["started_at"] and run["finished_at"]
    steps = await api.state.store.list_steps(run_id)
    assert [s["kind"] for s in steps] == ["model", "tool", "model"]
    assert all(s["state"] == "succeeded" and s["attempt"] == 1 for s in steps)
    assert steps[1]["parent_step_id"] == steps[0]["id"]
    assert search.queries == ["搜索 P0 Agent"]
    assert len(model.contexts) == 2
    assert model.contexts[1].tool_results[0].trusted is False
    response = await client.get(f"/conversations/{conv}/messages", headers=headers())
    messages = response.json()["messages"]
    assert [m["role"] for m in messages] == ["user", "assistant"]
    assert all(m["run_id"] == run_id and m["tenant_id"] == "tenant-a" for m in messages)
    events = await persisted_events(api.state.store, run_id)
    assert events[0]["type"] == "run.created"
    assert events[-1]["type"] == "run.finished"
    seqs = [e["seq"] for e in events]
    assert seqs == sorted(set(seqs))
    assert all(e["run_id"] == run_id and e["ts"] and e["v"] == 1 for e in events)
    assert {e["step_id"] for e in events if e["type"] == "step.started"} == {
        e["step_id"] for e in events if e["type"] == "step.finished"
    }
    assert not any(event["type"] == "message.delta" for event in events)
    assert events[-1]["data"]["message_id"] == messages[1]["id"]
    trace = await client.get(f"/runs/{run_id}/trace", headers=headers())
    assert trace.status_code == 200
    assert trace.json()["events"][-1]["type"] == "run.finished"
    assert messages[1]["content"].strip()


async def test_list_conversations_restores_titles_and_scopes_by_tenant_and_user(harness):
    _api, client, *_ = harness
    old = await conversation(client)
    empty = await conversation(client)
    same_tenant = await conversation(client, "user-a2")
    other_tenant = await conversation(client, "user-b")
    text = "  First\nquestion " + "x" * 30
    run_id = (await submit(client, old, text)).json()["run_id"]
    assert (await wait_run(client, run_id))["state"] == "succeeded"

    reply = await client.get("/conversations", headers=headers())
    assert reply.status_code == 200
    populated, blank = reply.json()["conversations"]
    assert populated["id"] == old and populated["last_message_at"]
    assert populated["title"] == ("First question " + "x" * 30)[:26] + "…"
    assert blank["id"] == empty and blank["title"] == "新对话"
    assert blank["last_message_at"] is None
    for user, expected in (("user-a2", same_tenant), ("user-b", other_tenant)):
        scoped = await client.get("/conversations", headers=headers(user))
        assert scoped.status_code == 200
        assert [item["id"] for item in scoped.json()["conversations"]] == [expected]
    assert (await client.get("/conversations")).status_code == 401


async def test_two_tenants_cannot_read_or_write_each_others_resources(harness):
    api, client, _model, _search = harness
    conv_a, conv_b = await conversation(client), await conversation(client, "user-b")
    accepted_a = await submit(client, conv_a, "tenant-a-private")
    accepted_b = await submit(client, conv_b, "tenant-b-private", user="user-b")
    run_a, run_b = accepted_a.json()["run_id"], accepted_b.json()["run_id"]
    await wait_run(client, run_a)
    await wait_run(client, run_b, "user-b")
    for user, foreign_conv, foreign_run in [("user-a", conv_b, run_b), ("user-b", conv_a, run_a)]:
        for path in [
            f"/conversations/{foreign_conv}",
            f"/conversations/{foreign_conv}/messages",
            f"/conversations/{foreign_conv}/stream?stream_version=2",
            f"/runs/{foreign_run}",
            f"/runs/{foreign_run}/trace",
        ]:
            response = await client.get(path, headers=headers(user))
            assert response.status_code == 404
        assert (await submit(client, foreign_conv, user=user)).status_code == 404
    own_a = await client.get(f"/runs/{run_a}/trace", headers=headers())
    own_b = await client.get(f"/runs/{run_b}/trace", headers=headers("user-b"))
    assert own_a.status_code == own_b.status_code == 200
    assert "tenant-b-private" not in own_a.text and "tenant-a-private" not in own_b.text
    events_a = await persisted_events(api.state.store, run_a)
    events_b = await persisted_events(api.state.store, run_b, actor=auth("user-b"))
    assert "tenant-b-private" not in str(events_a) and "tenant-a-private" not in str(events_b)
    assert len(await api.state.store.list_messages(auth(), conv_a)) == 2


async def test_owner_isolation_within_same_tenant(tmp_path):
    identity = FakeIdentity(
        {
            "user-a": AuthContext("user-a", "tenant-a", ("tenant-a",)),
            "other": AuthContext("other", "tenant-a", ("tenant-a",)),
        }
    )
    async with running_app(tmp_path / "db", identity=identity) as (_api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv)).json()["run_id"]
        for path in [
            f"/conversations/{conv}",
            f"/conversations/{conv}/messages",
            f"/conversations/{conv}/stream?stream_version=2",
            f"/runs/{run_id}",
            f"/runs/{run_id}/trace",
        ]:
            assert (await client.get(path, headers=headers("other"))).status_code == 404
        assert (await submit(client, conv, user="other")).status_code == 404


async def test_fake_identity_is_required_and_validates_membership(harness, tmp_path):
    _api, client, *_ = harness
    assert (await client.post("/conversations", json={})).status_code == 403
    assert (
        await client.post("/conversations", json={}, headers={"Origin": TEST_ORIGIN})
    ).status_code == 401
    assert (
        await client.post("/conversations", json={}, headers=headers("unknown"))
    ).status_code == 401
    invalid = FakeIdentity({"bad": AuthContext("bad", "tenant-b", ("tenant-a",))})
    async with running_app(tmp_path / "other", identity=invalid) as (_api, other):
        assert (
            await other.post("/conversations", json={}, headers=headers("bad"))
        ).status_code == 401


async def test_same_key_same_content_reuses_completed_run(harness):
    api, client, model, search = harness
    conv = await conversation(client)
    first = await submit(client, conv, key="request-1")
    run_id = first.json()["run_id"]
    await wait_run(client, run_id)
    repeat = await submit(client, conv, key="request-1")
    assert repeat.status_code == 202 and repeat.json()["run_id"] == run_id
    assert repeat.json()["message_id"] == first.json()["message_id"]
    assert len(await api.state.store.list_messages(auth(), conv)) == 2
    assert len(model.contexts) == 2 and len(search.queries) == 1


async def test_concurrent_duplicate_requests_create_one_run(harness):
    api, client, _model, search = harness
    conv = await conversation(client)
    responses = await asyncio.gather(*(submit(client, conv, key="same") for _ in range(12)))
    assert all(r.status_code == 202 for r in responses)
    ids = {r.json()["run_id"] for r in responses}
    assert len(ids) == 1
    await wait_run(client, ids.pop())
    assert len(search.queries) == 1 and len(await api.state.store.list_messages(auth(), conv)) == 2


async def test_same_key_different_content_or_conversation_conflicts(harness):
    api, client, *_ = harness
    conv = await conversation(client)
    second_conv = await conversation(client)
    await submit(client, conv, "original", key="same")
    assert (await submit(client, conv, "changed", key="same")).status_code == 409
    assert (await submit(client, second_conv, "original", key="same")).status_code == 409
    assert (
        len([m for m in (await api.state.store.list_messages(auth(), conv)) if m["role"] == "user"])
        == 1
    )
    assert not (await api.state.store.list_messages(auth(), second_conv))


async def test_idempotency_keys_are_scoped_to_subject(harness):
    _api, client, *_ = harness
    a, b = await conversation(client), await conversation(client, "user-b")
    first, second = (
        await submit(client, a, key="same"),
        await submit(client, b, user="user-b", key="same"),
    )
    assert first.status_code == second.status_code == 202
    assert first.json()["run_id"] != second.json()["run_id"]


async def test_chat_requires_an_idempotency_key_and_preserves_distinct_inputs(harness):
    api, client, _model, search = harness
    conv = await conversation(client)
    assert (await post_message(client, conv, "No key", headers())).status_code == 422
    first = await submit(client, conv, key="first-turn")
    await wait_run(client, first.json()["run_id"])
    second = await submit(client, conv, key="second-turn")
    assert first.json()["message_id"] != second.json()["message_id"]
    assert first.json()["run_id"] != second.json()["run_id"]
    await wait_run(client, second.json()["run_id"])
    assert len(search.queries) == 2 and len(await api.state.store.list_messages(auth(), conv)) == 4


async def test_retired_run_events_endpoint_requires_auth_returns_410_and_hides_from_schema(
    harness,
):
    _api, client, *_ = harness
    conv = await conversation(client)
    run_id = (await submit(client, conv)).json()["run_id"]
    await wait_run(client, run_id)

    assert (await client.get(f"/runs/{run_id}/events")).status_code == 401
    assert (await client.get(f"/runs/{run_id}/events", headers=headers("unknown"))).status_code == (
        401
    )

    for target, user, suffix, extra in [
        (run_id, "user-a", "", {}),
        (run_id, "user-b", "", {}),
        ("missing-run-id", "user-a", "", {}),
        (run_id, "user-a", "?after=0", {}),
        (run_id, "user-a", "?after=-1", {}),
        (run_id, "user-a", "?after=abc", {}),
        (run_id, "user-a", "?after=999999999999999999999", {}),
        (run_id, "user-a", "", {"Last-Event-ID": "bad"}),
        (run_id, "user-a", "", {"Last-Event-ID": "-1"}),
        (run_id, "user-a", "?after=0", {"Last-Event-ID": "bad"}),
    ]:
        response = await client.get(
            f"/runs/{target}/events{suffix}", headers={**headers(user), **extra}
        )
        assert response.status_code == 410
        assert not response.headers.get("content-type", "").startswith("text/event-stream")
        detail = response.json()["detail"]
        assert "/conversations/{id}/stream?stream_version=2" in detail
        assert "/runs/{id}/trace" in detail

    schema = (await client.get("/openapi.json")).json()
    assert "/runs/{run_id}/events" not in schema["paths"]


@pytest.mark.parametrize("total", [0, 100, 101, 250])
async def test_persisted_events_paginates_without_truncation_gaps_or_duplicates(tmp_path, total):
    async with running_app(tmp_path / f"pages-{total}", embedded_worker=False) as (api, client):
        store = api.state.store
        conv = await conversation(client)
        run_id = await queue_chat(store, conv, f"paginate-{total}")
        if total == 0:
            async with store.transaction() as db:
                await db.execute(run_events.delete().where(run_events.c.run_id == run_id))
            assert await persisted_events(store, run_id) == []
            assert await persisted_events(store, run_id, after=5) == []
            return
        async with store.transaction() as db:
            for index in range(total - 2):
                await store._event(db, run_id, "step.started", {"kind": "tool", "index": index})
        await store.cancel_run(auth(), run_id)
        events = await persisted_events(store, run_id)
        assert len(events) == total
        assert [event["seq"] for event in events] == list(range(1, total + 1))
        assert sum(event["type"] == "run.finished" for event in events) == 1
        assert events[-1]["type"] == "run.finished"
        for after in (1, 50, 99, 100, total - 1, total):
            if after <= total:
                sliced = await persisted_events(store, run_id, after=after)
                assert sliced == events[after:]
                assert [event["seq"] for event in sliced] == list(range(after + 1, total + 1))


async def test_wait_persisted_event_handles_empty_pages_and_pagination(tmp_path):
    async with running_app(tmp_path / "wait-events", embedded_worker=False) as (api, client):
        store = api.state.store
        conv = await conversation(client)
        run_id = await queue_chat(store, conv, "wait-probe")

        async def append_later():
            await asyncio.sleep(0.05)
            async with store.transaction() as db:
                for index in range(105):
                    await store._event(db, run_id, "step.started", {"index": index})
                await store._event(db, run_id, "context.stats", {"marker": "target"})

        writer = asyncio.create_task(append_later())
        try:
            found = await wait_persisted_event(
                store,
                run_id,
                lambda event: event["type"] == "context.stats",
                after=1,
                timeout=5.0,
                interval=0.01,
            )
            assert found["seq"] == 107 and found["data"]["marker"] == "target"
        finally:
            await writer


@pytest.mark.parametrize("message", ["", "   ", "x" * 4001])
async def test_message_size_and_blank_validation(harness, message):
    api, client, *_ = harness
    conv = await conversation(client)
    assert (await submit(client, conv, message)).status_code == 422
    assert not (await api.state.store.list_messages(auth(), conv))


async def test_client_cannot_set_resource_tenant_or_trigger(harness):
    _api, client, *_ = harness
    assert (
        await client.post("/conversations", json={"tenant_id": "tenant-b"}, headers=headers())
    ).status_code == 422
    conv = await conversation(client)
    response = await client.post(
        f"/conversations/{conv}/messages",
        json={
            "message": "hello",
            "tenant_id": "tenant-b",
            "trigger": "schedule",
        },
        headers=headers(key="forbidden-fields"),
    )
    assert response.status_code == 422


async def test_persistence_and_idempotency_across_restart(tmp_path):
    path = tmp_path / "db"
    async with running_app(path) as (api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv, key="durable")).json()["run_id"]
        await wait_run(client, run_id)
        original = await persisted_events(api.state.store, run_id)
        original_trace = (await client.get(f"/runs/{run_id}/trace", headers=headers())).json()
    async with running_app(path) as (api, client):
        repeated = await submit(client, conv, key="durable")
        assert repeated.json()["run_id"] == run_id
        assert len(await api.state.store.list_messages(auth(), conv)) == 2
        replay = await persisted_events(api.state.store, run_id)
        assert original == replay
        assert (await client.get(f"/runs/{run_id}/trace", headers=headers())).json() == (
            original_trace
        )


async def test_queued_run_survives_worker_absence(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        conv = await conversation(client)
        response = await submit(client, conv, key="durable-without-worker")
        assert response.status_code == 202
        run_id = response.json()["run_id"]
        assert (await api.state.store.get_run(auth(), run_id))["state"] == "queued"
        assert len(await api.state.store.list_messages(auth(), conv)) == 1
    async with running_app(tmp_path) as (_api, client):
        assert (await wait_run(client, run_id))["state"] == "succeeded"


async def test_startup_scans_durable_queued_runs(tmp_path):
    path = tmp_path / "db"
    store = await open_store(path)
    conv = (await store.create_conversation(auth()))["id"]
    run_id = await queue_chat(store, conv, "queued before crash", key="durable")
    (await store.close())
    async with running_app(path) as (_api, client):
        assert (await wait_run(client, run_id))["state"] == "succeeded"


async def test_interrupted_running_run_is_failed_not_replayed(tmp_path):
    path = tmp_path / "db"
    store = await open_store(path)
    conv = (await store.create_conversation(auth()))["id"]
    run_id = await queue_chat(store, conv, "crash")
    run = await store.claim_run("old-worker", 30, run_id=run_id)
    (await store.start_step(run, "tool", 1, tool_name="web_search", tool_call_id="old"))
    await expire_legacy_lease(store, run["id"])
    await store.close()
    async with running_app(path) as (api, client):
        recovered = await wait_run(client, run["id"])
        assert recovered["state"] == "failed" and recovered["error"]["code"] == "worker_interrupted"
        assert (await api.state.store.list_steps(run["id"]))[0]["state"] == "failed"
        assert len(await api.state.store.list_messages(auth(), conv)) == 1


async def test_submission_transaction_rolls_back_message_run_key_and_event(harness, monkeypatch):
    api, client, *_ = harness
    conv = await conversation(client)
    original = api.state.store._event

    def broken(*_args, **_kwargs):
        raise RuntimeError("Injected database write failure")

    monkeypatch.setattr(api.state.store, "_event", broken)
    with pytest.raises(RuntimeError):
        await submit(client, conv, key="rollback")
    assert not (await api.state.store.list_messages(auth(), conv))
    async with api.state.store.engine.connect() as db:
        assert await db.scalar(sa.select(sa.func.count()).select_from(runs)) == 0
        assert await db.scalar(sa.select(sa.func.count()).select_from(messages)) == 0
    monkeypatch.setattr(api.state.store, "_event", original)
    assert (await submit(client, conv, key="rollback")).status_code == 202


async def test_scheduled_task_can_queue_independently_of_chat_submission(harness):
    _api, client, *_ = harness
    conv = await conversation(client)
    schedule = await create(client, conv, instruction="Independent task probe")
    assert schedule.status_code == 201
    task_id = schedule.json()["task_id"]
    started = await client.post(f"/tasks/{task_id}/runs", headers=headers(key="task-probe"))
    assert started.status_code == 202, started.text
    run = await wait_run(client, started.json()["run_id"])
    assert run["state"] == "succeeded" and run["trigger"] == "task"
    assert run["task_id"] == task_id and run["input_message_id"] is None
    history = await client.get(f"/conversations/{conv}/messages", headers=headers())
    assert [(row["role"], row["run_id"]) for row in history.json()["messages"]] == [
        ("assistant", run["id"])
    ]
