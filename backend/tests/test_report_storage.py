"""PG report fault boundaries with deterministic object-store failures."""

import asyncio

import pytest
import sqlalchemy as sa
from app.contracts import ExecutionError, ToolResult
from app.db import quota
from app.db.execution import interrupted
from app.db.schema import file_objects, files, runs, steps, workspace_quotas
from app.workspace.io import FileError
from app.workspace.objects import Conflict, Unknown
from conftest import auth, conversation, headers, migrate, queue_chat, running_app
from report_fixture import finish_report, selected_key, start_report
from test_object_schema import downgrade

DATA = b"body"


async def attempt(store, client):
    rid = await queue_chat(store, await conversation(client), "export")
    run = await store.claim_run("worker", 120, run_id=rid)
    return run, await start_report(store, run, "sample", DATA.decode())


async def accounting(store, size):
    async with store.engine.connect() as db:
        assert await quota.balance(db, auth()) == (size, size)


@pytest.mark.parametrize("lost", [Unknown, Conflict])
async def test_lost_put_receipt_rechecks_and_never_rotates_on_head_timeout(
    tmp_path, monkeypatch, lost
):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        run, ctx = await attempt(store, client)
        ws = store.workspace
        put, head = ws.objects.put, ws.objects.head
        written = []

        async def ambiguous(key, *args):
            await put(key, *args)
            written.append(key)
            raise lost

        async def timeout(key):
            async with store.transaction() as db:
                for table in (runs, steps, files, file_objects, workspace_quotas):
                    assert list(
                        await db.scalars(
                            sa.select(
                                table.c.id if "id" in table.c else table.c.user_id
                            ).with_for_update(nowait=True)
                        )
                    )
                assert await db.scalar(sa.select(file_objects.c.state)) == "writing"
            raise TimeoutError

        monkeypatch.setattr(ws.objects, "put", ambiguous)
        monkeypatch.setattr(ws.objects, "head", timeout)
        for _ in range(2):
            with pytest.raises(FileError, match="unavailable"):
                await ws.reports.stage_report(ctx, "sample.md", DATA)
        assert len(written) == 1
        with pytest.raises(ExecutionError):
            await ws.reports.stage_report(ctx, "sample.md", b"fake")
        monkeypatch.setattr(ws.objects, "head", head)
        row = await ws.reports.verify_report(ctx, "sample.md", DATA)
        assert await selected_key(store, row["id"]) == written[0]
        await accounting(store, len(DATA))
        await finish_report(store, ctx, row)
        final = await store.start_step(run, "model", 2)
        await store.succeed_run(run, final, "done")
        url = f"/files/{row['id']}/content"
        response = await client.get(url, headers=headers() | {"Range": "bytes=1-2"})
        assert response.status_code == 206 and response.content == DATA[1:3]
        assert "private" in response.headers["cache-control"]
        ws.objects.data[written[0]] = b"fake"
        response = await client.get(url, headers=headers())
        assert response.status_code == 503 and written[0] not in response.text
        with pytest.raises(sa.exc.DBAPIError, match="Cannot discard structured history"):
            async with store.transaction() as db:
                await db.run_sync(downgrade)
        await store.check_schema()


async def test_wrong_digest_rotates_once_and_error_receipt_seals_all_attempts(
    tmp_path, monkeypatch
):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        run, ctx = await attempt(store, client)
        ws = store.workspace
        row = await ws.reports.stage_report(ctx, "sample.md", DATA)
        old = await selected_key(store, row["id"])
        ws.objects.data[old] = b"fake"
        assert await ws.reports.verify_report(ctx, "sample.md", DATA) is None
        replay = await ws.reports.stage_report(ctx, "sample.md", DATA)
        assert replay["id"] == row["id"]
        new = await selected_key(store, row["id"])
        assert old != new
        await accounting(store, len(DATA))
        await store.finish_step(
            ctx.lease,
            ctx.step_id,
            output=ToolResult(
                tool_call_id=ctx.tool_call_id,
                name="create_report",
                result={"error": {"code": "explicit"}},
            ),
        )

        async def unexpected(*args):
            raise AssertionError("No successful receipt should require preflight")

        monkeypatch.setattr(ws.objects, "head", unexpected)
        final = await store.start_step(run, "model", 2)
        await store.succeed_run(run, final, "main answer")
        events, state = await store.read_events(auth(), run["id"], 0)
        assert state == "succeeded" and not any(e["type"] == "artifact.created" for e in events)
        async with store.engine.connect() as db:
            attempts = (await db.execute(sa.select(file_objects))).all()
            assert len(attempts) == 2 and all(item.state == "cleanup" for item in attempts)
            assert (
                await db.execute(sa.select(files.c.state, files.c.run_id, files.c.step_id))
            ).one() == ("deleted", None, None)
        await ws.cleanup._remove_object(attempts[0])
        await accounting(store, len(DATA))
        await asyncio.gather(*(ws.cleanup._remove_object(attempts[1]) for _ in range(2)))
        assert not ws.objects.data
        await accounting(store, 0)


async def test_empty_cleanup_is_idempotent(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        _, ctx = await attempt(store, client)
        ws = store.workspace
        row = await ws.reports.stage_report(ctx, "sample.md", DATA)
        key = await selected_key(store, row["id"])
        await store.fail_run(ctx.lease, interrupted().error)
        await ws.objects.delete(key)
        async with store.transaction() as db:
            await db.execute(file_objects.delete().where(file_objects.c.state == "cleanup"))
        await accounting(store, len(DATA))
        await asyncio.gather(ws.cleanup.collect_deleted(), ws.cleanup.collect_deleted())
        await accounting(store, 0)


async def test_pending_local_cleanup_refuses_upgrade(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, _):
        store = api.state.store
        async with store.transaction() as db:
            await db.run_sync(downgrade)
            await db.run_sync(downgrade)
            await db.run_sync(downgrade)
            await db.run_sync(downgrade)
            await db.execute(
                sa.text(
                    "INSERT INTO file_cleanup(storage_key,id,tenant_id,user_id,"
                    "run_id,size_bytes) VALUES('k','f','t','u','r',4)"
                )
            )
        with pytest.raises(sa.exc.DBAPIError, match="cannot migrate local reports"):
            async with store.transaction() as db:
                await db.run_sync(migrate)
        async with store.engine.connect() as db:
            assert await db.scalar(sa.text("SELECT size_bytes FROM file_cleanup")) == 4


async def test_object_reports_still_block_0026_downgrade(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, _):
        store = api.state.store
        with pytest.raises(sa.exc.DBAPIError, match="Cannot downgrade 0026"):
            async with store.transaction() as db:
                await db.run_sync(downgrade)
                await db.run_sync(downgrade)
                await db.run_sync(downgrade)
                await db.execute(
                    files.insert().values(
                        id="old",
                        tenant_id="tenant-a",
                        user_id="user-a",
                        name="sample.md",
                        media_type="text/markdown",
                        size_bytes=4,
                        kind="artifact",
                        state="deleted",
                        artifact_sha256="a" * 64,
                        created_at="fixture",
                    )
                )
                await db.run_sync(downgrade)
        await store.check_schema()
