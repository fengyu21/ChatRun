import asyncio
import hashlib

import pytest
import sqlalchemy as sa
from app.db import quota
from app.db.execution import interrupted
from app.db.schema import file_objects, files, memberships
from app.db.schema import workspace_quotas as q
from app.db.store import IdempotencyConflict
from app.workspace.io import FileError
from app.workspace.objects import ConfigurationError, Unknown
from conftest import auth, conversation, headers, queue_chat, running_app
from report_fixture import start_report
from test_file_upload_http import paper, pdf_upload
from test_object_schema import downgrade

DATA = b"x" * 60
DIGEST = hashlib.sha256(DATA).hexdigest()


async def usage(store):
    async with store.engine.connect() as db:
        recorded, billable = await quota.balance(db, auth())
        assert recorded == billable
        return recorded


async def reserve(ws, key="one", name="test.pdf"):
    row, created = await ws.uploads.reserve_upload(auth(), key, name, 60, DIGEST)
    assert created and "storage_key" not in row
    return row


async def test_inflight_upload_blocks_downgrade(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        row = await reserve(store.workspace)
        with pytest.raises(
            sa.exc.DBAPIError, match="Cannot downgrade 0025 with object-backed uploads"
        ):
            async with store.transaction() as db:
                await db.run_sync(downgrade)
                await db.run_sync(downgrade)
                await db.run_sync(downgrade)
                await db.run_sync(downgrade)
                await db.run_sync(downgrade)
        await store.check_schema()
        assert await usage(store) == row["size_bytes"]


async def expire(store, row):
    async with store.transaction() as db:
        await db.execute(
            files.update()
            .where(files.c.id == row["id"])
            .values(upload_deadline=sa.func.clock_timestamp())
        )


async def report_context(store, client):
    rid = await queue_chat(store, await conversation(client), "test")
    run = await store.claim_run("worker", 120, run_id=rid)
    return await start_report(store, run, "test", DATA.decode())


async def test_mixed_race_and_step_replay(tmp_path, monkeypatch):
    async with running_app(tmp_path, file_quota_bytes=100, embedded_worker=False) as (
        api,
        client,
        *_,
    ):
        store = api.state.store
        ws = store.workspace
        ctx = await report_context(store, client)
        barrier = asyncio.Barrier(2)
        original = quota.reserve

        async def race(*args):
            await asyncio.wait_for(barrier.wait(), 4)
            await original(*args)

        with monkeypatch.context() as patch:
            patch.setattr(quota, "reserve", race)
            upload, report = await asyncio.gather(
                reserve(ws), ws.reports.stage_report(ctx, "test.md", DATA), return_exceptions=True
            )
        assert await usage(store) == 60
        if isinstance(upload, dict):
            assert report.code == "file_quota_exceeded"
            await ws.cleanup.collect_uploads(upload["upload_attempt"])
            assert await usage(store) == 0
            report = await ws.reports.stage_report(ctx, "test.md", DATA)
        else:
            assert upload.code == "file_quota_exceeded"
        replay = await ws.reports.stage_report(ctx, "test.md", DATA)
        assert replay["id"] == report["id"] and await usage(store) == 60
        await store.fail_run(ctx.lease, interrupted().error)
        await ws.cleanup.collect_deleted()
        assert await usage(store) == 0


async def test_key_race_expiry_takeover_and_stale_writer(tmp_path):
    async with running_app(tmp_path, file_quota_bytes=60, embedded_worker=False) as (api, *_):
        store = api.state.store
        ws = store.workspace
        results = await asyncio.gather(reserve(ws), reserve(ws), return_exceptions=True)
        (old,) = [item for item in results if isinstance(item, dict)]
        (failure,) = [item for item in results if isinstance(item, FileError)]
        assert failure.code == "upload_in_progress"
        with pytest.raises(IdempotencyConflict):
            await reserve(ws, name="other.pdf")
        old_key = await ws.uploads.register_object(auth(), old)
        await expire(store, old)
        with pytest.raises(FileError):
            await ws.uploads.publish_upload(auth(), old, old_key)
        fresh = await reserve(ws)
        assert fresh["id"] == old["id"] and fresh["upload_attempt"] != old["upload_attempt"]
        assert fresh["upload_deadline"] > old["upload_deadline"]
        await ws.cleanup.invalidate(file_id=old["id"])
        key = await ws.uploads.register_object(auth(), fresh)
        assert old_key != key
        await ws.objects.put(key, DATA, DIGEST)
        await ws.objects.put(old_key, DATA, DIGEST)
        with pytest.raises(FileError):
            await ws.uploads.publish_upload(auth(), old, old_key)
        await ws.cleanup.collect_uploads(old["upload_attempt"])
        assert ws.objects.data == {key: DATA}
        await ws.uploads.publish_upload(auth(), fresh, key)
        await ws.cleanup.collect_uploads(fresh["upload_attempt"])
        assert await usage(store) == 60
        async with store.engine.connect() as db:
            assert (await db.execute(sa.select(file_objects.c.state))).scalars().all() == ["active"]


async def test_reap_first_no_copy_duplicate_delete_and_rollback(tmp_path, monkeypatch):
    async with running_app(tmp_path, file_quota_bytes=60, embedded_worker=False) as (api, *_):
        store = api.state.store
        ws = store.workspace
        first = await reserve(ws)
        await expire(store, first)
        await ws.cleanup.collect_uploads()
        assert await usage(store) == 0
        row = await reserve(ws)
        assert first["id"] != row["id"]
        key = await ws.uploads.register_object(auth(), row)
        await ws.objects.put(key, DATA, DIGEST)
        await expire(store, row)
        await ws.cleanup.invalidate(file_id=row["id"])
        async with store.engine.connect() as db:
            record = (await db.execute(sa.select(file_objects))).one()
        assert record.state == "cleanup"

        async def unavailable(*args):
            raise Unknown

        with monkeypatch.context() as patch:
            patch.setattr(ws.objects, "delete", unavailable)
            await ws.cleanup.collect_uploads()
        assert await usage(store) == 60 and key in ws.objects.data

        async def fail(*args):
            raise RuntimeError("rollback")

        with monkeypatch.context() as patch:
            patch.setattr("app.db.quota.release_deleted", fail)
            with pytest.raises(RuntimeError, match="rollback"):
                await ws.cleanup._remove_object(record)
        assert await usage(store) == 60 and key not in ws.objects.data
        await asyncio.gather(ws.cleanup._remove_object(record), ws.cleanup._remove_object(record))
        assert await usage(store) == 0
        async with store.engine.connect() as db:
            assert not await db.scalar(sa.select(files.c.id))
            assert not await db.scalar(sa.select(file_objects.c.id))


async def test_publication_unknown_and_read_fail_closed(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, client, *_):
        store = api.state.store
        ws = store.workspace
        data = paper("test")
        publish = ws.uploads.publish_upload

        async def lose(*args):
            await publish(*args)
            raise sa.exc.OperationalError("publish", None, OSError())

        monkeypatch.setattr(ws.uploads, "publish_upload", lose)
        result = await pdf_upload(client, data)
        assert result.status_code == 201
        assert await usage(store) == len(data)
        url = "/files/" + result.json()["id"] + "/content"
        assert (await client.get(url, headers=headers())).content == data
        (key,) = ws.objects.data
        ws.objects.data[key] = b"-" * len(data)
        bad = await client.get(url, headers=headers())
        assert bad.status_code == 503 and key not in bad.text
        ws.objects.data.clear()
        assert (await client.get(url, headers=headers())).status_code == 503
        async with store.transaction() as db:
            await db.execute(file_objects.update().values(state="cleanup"))
        assert (await client.get(url, headers=headers())).status_code == 503


async def test_reservation_rollback_and_unverified_put(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, client, *_):
        store = api.state.store
        ws = store.workspace
        original = quota.reserve

        async def rollback(*args):
            await original(*args)
            raise RuntimeError

        with monkeypatch.context() as patch:
            patch.setattr(quota, "reserve", rollback)
            with pytest.raises(RuntimeError):
                await reserve(ws)
        assert await usage(store) == 0

        async def forbidden(*args):
            raise ConfigurationError

        monkeypatch.setattr(ws.objects, "head", forbidden)
        assert (await pdf_upload(client, paper("test"))).status_code == 503
        async with store.engine.connect() as db:
            assert (await db.execute(sa.select(file_objects.c.state))).scalars().all() == [
                "cleanup"
            ]
        await ws.cleanup.collect_uploads()
        assert not ws.objects.data and await usage(store) == 0
        async with store.transaction() as db:
            assert not await db.scalar(sa.select(files.c.id))
            await db.execute(q.delete().where(store._scope(q, auth())))
        with pytest.raises(FileError) as exc:
            await reserve(ws)
        assert exc.value.code == "quota_missing"


async def test_registration_rollback_and_member_restoration(tmp_path, monkeypatch):
    async with running_app(tmp_path, file_quota_bytes=100, embedded_worker=False) as (api, *_):
        store = api.state.store

        async def abort(*args, **kwargs):
            raise RuntimeError("abort registration")

        monkeypatch.setattr("app.accounts.write_request_event", abort)
        with pytest.raises(RuntimeError, match="abort registration"):
            await api.state.accounts.register("rollback", b"fixture-only", "local")
        await reserve(store.workspace)
        async with store.transaction() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(q)) == 3
            for status in ("inactive", "active"):
                await db.execute(
                    memberships.update()
                    .where(store._scope(memberships, auth()))
                    .values(status=status)
                )
        assert await usage(store) == 60


async def test_no_store_does_not_block_text_or_write_local_pdf(tmp_path):
    from conftest import database_settings
    from test_file_upload_http import live_api

    settings = await database_settings(tmp_path)
    async with live_api(settings, objects=None, embedded_worker=False) as (_, client):
        assert await conversation(client)
        result = await pdf_upload(client, paper("offline"))
        assert result.status_code == 503
        assert not settings.file_root.exists()


async def test_timeout_cancels_write_and_no_lock_survives(tmp_path, monkeypatch):
    async with running_app(tmp_path, upload_timeout=2, embedded_worker=False) as (api, client, *_):
        store = api.state.store
        ws = store.workspace
        started = asyncio.Event()

        async def hang(*args):
            started.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(ws.objects, "put", hang)
        response = await pdf_upload(client, paper("timeout"))
        assert started.is_set() and response.status_code == 408
        async with store.engine.connect() as db:
            assert await db.scalar(sa.select(files.c.upload_attempt)) is None
            assert (await db.execute(sa.select(file_objects.c.state))).scalars().all() == [
                "cleanup"
            ]
        await ws.cleanup.collect_uploads()
        assert await usage(store) == 0
        async with store.engine.connect() as db:
            assert not await db.scalar(sa.select(file_objects.c.id))


async def test_two_different_uploads_compete(tmp_path):
    async with running_app(tmp_path, file_quota_bytes=100, embedded_worker=False) as (api, *_):
        store = api.state.store
        ws = store.workspace
        results = await asyncio.gather(reserve(ws), reserve(ws, "two"), return_exceptions=True)
        assert sum(isinstance(x, dict) for x in results) == 1
        (error,) = [x for x in results if isinstance(x, FileError)]
        assert error.code == "file_quota_exceeded"
        assert await usage(store) == 60
