"""Exercise publication through the real Agent loop and a second database connection."""

import asyncio

import pytest
import sqlalchemy as sa
from app.contracts import ModelResponse, ToolCall
from app.db import quota
from app.db.schema import file_objects, files, messages, run_events, runs
from app.workspace.objects import Unknown
from conftest import (
    StubModel,
    auth,
    conversation,
    headers,
    persisted_events,
    queue_chat,
    running_app,
    wait_run,
)

BODIES = ("# First\n实验一\n", "# Second\n实验二\n")


class Pair(StubModel):
    async def complete(self, context):
        count = len(context.tool_results)
        if count == len(BODIES):
            return ModelResponse(text="Report generation finished")
        return ModelResponse(
            tool_calls=[
                ToolCall(
                    id=f"write-{count}",
                    name="create_report",
                    arguments={"title": "Evidence", "markdown": BODIES[count]},
                )
            ]
        )


class InjectedFailure(Exception):
    pass


async def assert_unpublished(store, run_id, ids):
    async with store.engine.connect() as db:
        assert await db.scalar(sa.select(runs.c.state).where(runs.c.id == run_id)) == "running"
        rows = await db.execute(sa.select(files.c.id, files.c.state).where(files.c.id.in_(ids)))
        assert dict(rows.all()) == dict.fromkeys(ids, "staged")
        # Both tool declarations are durable before the reply and artifacts publish.
        assistants = (
            await db.execute(
                sa.select(
                    messages.c.published, messages.c.tool_calls, messages.c.history_seq
                ).where(messages.c.run_id == run_id, messages.c.role == "assistant")
            )
        ).all()
        assert len(assistants) == len(BODIES) + 1
        assert all(not row.published for row in assistants)
        assert sum(bool(row.tool_calls) for row in assistants) == len(BODIES)
        assert all((row.history_seq is not None) == bool(row.tool_calls) for row in assistants)
        assert not await db.scalar(
            sa.select(run_events.c.seq).where(
                run_events.c.run_id == run_id,
                run_events.c.payload["type"].astext.in_(("artifact.created", "run.finished")),
            )
        )
        total = sum(len(body.encode()) for body in BODIES)
        assert await quota.balance(db, auth()) == (total, total)


async def retire_active(db, file_id):
    removed = await db.scalar(
        file_objects.update()
        .where(file_objects.c.file_id == file_id, file_objects.c.state == "active")
        .values(state="cleanup")
        .returning(file_objects.c.id)
    )
    assert removed


@pytest.mark.parametrize("fault", ["event", "missing_active", "retired_during_head"])
async def test_pair_is_visible_only_after_atomic_publication(tmp_path, monkeypatch, fault):
    async with running_app(tmp_path, model=Pair()) as (api, client):
        store = api.state.store
        publish = store.succeed_run
        pending = asyncio.get_running_loop().create_future()
        resume = asyncio.Event()
        checked = set()
        retired = asyncio.Event()

        async def hold(*args, **kwargs):
            pending.set_result((args, kwargs))
            await resume.wait()
            return await publish(*args, **kwargs)

        monkeypatch.setattr(store, "succeed_run", hold)
        run_id = await queue_chat(store, await conversation(client), "create two reports")
        try:
            args, kwargs = await asyncio.wait_for(pending, 10)
            async with store.engine.connect() as db:
                ids = list(await db.scalars(sa.select(files.c.id).where(files.c.run_id == run_id)))
            assert len(ids) == 2
            await assert_unpublished(store, run_id, ids)
            for fid in ids:
                assert (
                    await client.get(f"/files/{fid}/content", headers=headers())
                ).status_code == 404

            if fault == "event":
                event = store._event
                emitted = []

                async def fail_second(db, rid, kind, data, step_id=None):
                    result = await event(db, rid, kind, data, step_id)
                    if rid == run_id and kind == "artifact.created":
                        emitted.append(data["file_id"])
                        if len(emitted) == 2:
                            await assert_unpublished(store, run_id, ids)
                            raise InjectedFailure
                    return result

                with monkeypatch.context() as patch:
                    patch.setattr(store, "_event", fail_second)
                    with pytest.raises(InjectedFailure):
                        await publish(*args, **kwargs)
                assert set(emitted) == set(ids)
                await assert_unpublished(store, run_id, ids)
            elif fault == "missing_active":
                async with store.transaction() as db:
                    await retire_active(db, ids[1])
            else:
                objects = store.workspace.objects
                head = objects.head

                async def stale_head(key):
                    info = await head(key)
                    # A valid HEAD response can be stale before the transaction begins.
                    async with store.transaction() as db:
                        for table in (runs, files, file_objects):
                            await db.execute(sa.select(table.c.id).with_for_update(nowait=True))
                        checked.add(key)
                        if len(checked) == 2:
                            await retire_active(db, ids[1])
                    if len(checked) == 2:
                        retired.set()
                    return info

                monkeypatch.setattr(objects, "head", stale_head)
        finally:
            resume.set()

        result = await wait_run(client, run_id)
        events = await persisted_events(store, run_id)
        created = [
            event["data"]["file_id"] for event in events if event["type"] == "artifact.created"
        ]
        assert sum(event["type"] == "run.finished" for event in events) == 1
        if fault == "retired_during_head":
            assert len(checked) == 2 and retired.is_set()
        if fault != "event":
            assert result["state"] == "failed"
            assert not created
            for fid in ids:
                assert (
                    await client.get(f"/files/{fid}/content", headers=headers())
                ).status_code == 404
        else:
            assert result["state"] == "succeeded"
            assert sorted(created) == sorted(ids)
            downloads = [
                await client.get(f"/files/{fid}/content", headers=headers()) for fid in ids
            ]
            assert all(response.status_code == 200 for response in downloads)
            assert {response.content for response in downloads} == {
                body.encode() for body in BODIES
            }


async def test_explicit_quota_rejection_does_not_discard_other_success(tmp_path):
    size = len(BODIES[0].encode())
    async with running_app(tmp_path, model=Pair(), file_quota_bytes=size) as (api, client):
        store = api.state.store
        run_id = await queue_chat(store, await conversation(client), "two reports, quota for one")
        result = await wait_run(client, run_id)
        assert result["state"] == "succeeded", result.get("error")
        events = await persisted_events(store, run_id)
        (created,) = [e["data"] for e in events if e["type"] == "artifact.created"]
        steps = [
            step for step in await store.list_steps(run_id) if step["tool_name"] == "create_report"
        ]
        assert len(steps) == 2
        assert sum("file_quota_exceeded" in step["output"] for step in steps) == 1
        response = await client.get(f"/files/{created['file_id']}/content", headers=headers())
        assert response.status_code == 200 and response.content == BODIES[0].encode()
        async with store.engine.connect() as db:
            assert await quota.balance(db, auth()) == (size, size)


async def test_cancel_during_preflight_seals_both_drafts(tmp_path, monkeypatch):
    async with running_app(tmp_path, model=Pair()) as (api, client):
        store = api.state.store
        reports = store.workspace.reports
        preflight = reports.preflight
        entered, release = asyncio.Event(), asyncio.Event()

        async def paused(manifest):
            await preflight(manifest)
            assert len(manifest) == 2
            entered.set()
            await release.wait()

        monkeypatch.setattr(reports, "preflight", paused)
        run_id = await queue_chat(store, await conversation(client), "cancel after verification")
        try:
            await asyncio.wait_for(entered.wait(), 10)
            await asyncio.wait_for(store.cancel_run(auth(), run_id), 3)
        finally:
            release.set()
        assert (await wait_run(client, run_id))["state"] == "cancelled"
        assert not any(
            e["type"] == "artifact.created" for e in await persisted_events(store, run_id)
        )
        async with store.engine.connect() as db:
            assert not await db.scalar(sa.select(files.c.id).where(files.c.state != "deleted"))
            assert not await db.scalar(
                sa.select(file_objects.c.id).where(file_objects.c.state != "cleanup")
            )


@pytest.mark.parametrize("boundary", ["verify", "publish", "deadline"])
async def test_unknown_head_keeps_original_write_until_recovery_or_deadline(
    tmp_path, monkeypatch, boundary
):
    async with running_app(
        tmp_path,
        model=Pair(),
        lease_seconds=1.5,
        lease_heartbeat_interval=0.3,
        run_execution_seconds=4 if boundary == "deadline" else 30,
    ) as (api, client):
        store = api.state.store
        objects = store.workspace.objects
        head, put = objects.head, objects.put
        writes, checks = [], []

        async def counted(key, data, digest):
            writes.append(key)
            await put(key, data, digest)

        async def uncertain(key):
            checks.append(key)
            if boundary == "deadline" or (boundary == "verify" and len(checks) <= 2):
                raise Unknown
            if boundary == "publish" and len(checks) == 3:
                raise TimeoutError
            return await head(key)

        monkeypatch.setattr(objects, "head", uncertain)
        monkeypatch.setattr(objects, "put", counted)
        rid = await queue_chat(store, await conversation(client), "verify without rewriting")
        result = await wait_run(client, rid)
        events = await persisted_events(store, rid)
        assert any(e["type"] == "run.recovered" for e in events)
        created = [e for e in events if e["type"] == "artifact.created"]
        if boundary == "deadline":
            assert result["state"] == "failed" and not created
            assert result["error"]["code"] == "execution_timeout"
            assert len(writes) == 1 and set(checks) == set(writes)
            async with store.engine.connect() as db:
                assert not await db.scalar(sa.select(files.c.id).where(files.c.state != "deleted"))
        else:
            assert result["state"] == "succeeded", result.get("error")
            assert len(created) == len(writes) == len(set(writes)) == 2
            assert set(checks) == set(writes)
            assert len([s for s in await store.list_steps(rid) if s["kind"] == "model"]) == 3
