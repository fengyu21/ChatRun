"""Cleanup fault injection using real PostgreSQL and deterministic object operations."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
import sqlalchemy as sa
from app.db import quota
from app.db.schema import file_objects as objects
from app.db.schema import files
from app.db.schema import workspace_quotas as quotas
from app.workspace.cleanup import BATCH, ObjectCleanup
from app.workspace.objects import S3Objects, Unknown
from app.workspace.reconcile import candidates, primary
from conftest import auth, running_app
from test_object_store import CONFIG
from test_object_upload import DATA, DIGEST, reserve, usage


async def revoked(store, keys, *, fid="revoked", report=False):
    values = dict(
        id=fid,
        name="fixture",
        tenant_id="tenant-a",
        user_id="user-a",
        created_at="fixture",
        size_bytes=len(DATA),
    )
    if report:
        values.update(
            kind="artifact", state="deleted", media_type="text/markdown", artifact_sha256=DIGEST
        )
    else:
        values.update(
            kind="upload",
            state="uploading",
            media_type="application/pdf",
            upload_key=fid,
            sha256=DIGEST,
        )
    async with store.transaction() as db:
        await db.execute(files.insert().values(**values))
        await quota.reserve(db, auth(), len(DATA))
        if keys:
            await db.execute(
                objects.insert(),
                [
                    dict(
                        file_id=fid,
                        id=oid,
                        storage_key=key,
                        size_bytes=len(DATA),
                        sha256=DIGEST,
                        state="cleanup",
                    )
                    for oid, key in keys.items()
                ],
            )


@pytest.mark.parametrize("report", [True, False])
async def test_skipped_front_batch_does_not_block_empty_reservations(tmp_path, report):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        clean = store.workspace.cleanup
        sweep = clean.collect_deleted if report else clean.collect_uploads
        for i in range(BATCH + 1):
            await revoked(store, {}, fid=f"f{i:03}", report=report)
        async with store.transaction() as blocker:
            await blocker.execute(
                sa.select(files).order_by(files.c.id).limit(BATCH).with_for_update()
            )
            await sweep()
            await sweep()
            assert await usage(store) == BATCH * len(DATA)
        await asyncio.gather(sweep(), sweep())
        assert await usage(store) == 0


async def test_duplicate_scans_claim_once_and_expired_claim_is_recoverable(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        ws = store.workspace
        key = ws.objects.new_key()
        await revoked(store, {"old": key})
        await ws.objects.put(key, DATA, DIGEST)
        other = ObjectCleanup(store, ws.objects)
        async with store.engine.connect() as db:
            record = (await db.execute(sa.select(objects))).one()
        # Simulate both processes already holding the same candidate before either claims.
        claims = await asyncio.gather(
            ws.cleanup._claim_delete(record), other._claim_delete(record)
        )
        assert sum(value is not None for value in claims) == 1
        delete = AsyncMock(wraps=ws.objects.delete)
        monkeypatch.setattr(ws.objects, "delete", delete)
        await other.collect_uploads()
        delete.assert_not_called()
        # The claimant crashes. Recovery requires no in-memory state from that worker.
        async with store.transaction() as db:
            await db.execute(objects.update().values(cleanup_after=sa.func.clock_timestamp()))
        await asyncio.gather(ws.cleanup.collect_uploads(), other.collect_uploads())
        delete.assert_awaited_once_with(key)
        assert await usage(store) == 0


async def test_backoff_and_due_retry_progress_despite_new_failures(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        ws = store.workspace
        keys = {f"object{i:03}": ws.objects.new_key() for i in range(BATCH + 1)}
        await revoked(store, keys)
        for key in keys.values():
            await ws.objects.put(key, DATA, DIGEST)
        last = max(keys)
        async with store.transaction() as db:
            await db.execute(
                objects.update()
                .where(objects.c.id == last)
                .values(cleanup_after=sa.func.clock_timestamp() - timedelta(minutes=1))
            )
        attempted = []
        delete = ws.objects.delete

        async def failing(key):
            if key != keys[last]:
                attempted.append(key)
                raise Unknown
            await delete(key)

        with monkeypatch.context() as patch:
            patch.setattr(ws.objects, "delete", failing)
            await ws.cleanup.collect_uploads()
            assert len(attempted) == BATCH
            async with store.engine.connect() as db:
                assert (
                    len(
                        list(
                            await db.scalars(
                                sa.select(objects.c.id).where(
                                    objects.c.cleanup_after > sa.func.clock_timestamp()
                                )
                            )
                        )
                    )
                    == BATCH
                )
            await ws.cleanup.collect_uploads()
            assert keys[last] not in ws.objects.data
            await ObjectCleanup(store, ws.objects).collect_uploads()
            assert len(attempted) == BATCH
        assert await usage(store) == len(DATA)
        async with store.transaction() as db:
            await db.execute(objects.update().values(cleanup_after=sa.func.clock_timestamp()))
        await ws.cleanup.collect_uploads()
        assert await usage(store) == 0 and not ws.objects.data


async def test_quota_missing_or_wrong_is_observed_without_repair(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        await revoked(store, {"one": "key1", "two": "key2"})
        await reserve(store.workspace)
        async with store.transaction() as db:
            await db.execute(
                quotas.update().where(quotas.c.user_id == "user-a").values(allocated_bytes=1)
            )
            await db.execute(quotas.delete().where(quotas.c.user_id == "user-a2"))
        async with primary(store.engine) as db:
            assert await db.scalar(sa.text("SHOW transaction_read_only")) == "on"
            rows = {r.user_id: r for r in await db.execute(quota.balances("tenant-a"))}
            assert rows["user-a"].allocated_bytes == 1
            assert rows["user-a"].billable_bytes == 2 * len(DATA)
            assert rows["user-a"].mismatch and rows["user-a2"].mismatch
            assert rows["user-a2"].allocated_bytes is None
            assert rows["user-a2"].billable_bytes == 0
            assert list(await db.execute(quota.balances("tenant-a", "user-a"))) == [rows["user-a"]]


async def test_orphans_skip_invalid_dates_and_keys_recheck_registration_after_list(tmp_path):
    async with running_app(tmp_path, embedded_worker=False, enable_scheduler=False) as (api, *_):
        store = api.state.store
        client = AsyncMock()
        s3 = S3Objects(CONFIG, client)
        now = datetime.now(UTC)
        old = now - timedelta(days=3)
        orphan, registered, concurrent = [s3.new_key() for _ in range(3)]
        await revoked(store, {"old": registered})

        def item(key, date=old):
            return {"Key": key, "LastModified": date}

        async def page(**params):
            assert params["Prefix"] == CONFIG.prefix
            assert store.engine.pool.checkedout() == 0
            if "ContinuationToken" not in params:
                return dict(
                    Contents=[
                        item("outside/" + "b" * 32),
                        item(CONFIG.prefix + "a" * 33),
                        item(CONFIG.prefix + "../invalid"),
                        item(s3.new_key(), now),
                        item(s3.new_key(), now + timedelta(days=1)),
                        item(s3.new_key(), old.replace(tzinfo=None)),
                        {"Key": s3.new_key()},
                        item(registered),
                    ],
                    IsTruncated=True,
                    NextContinuationToken="second",
                )
            assert params["ContinuationToken"] == "second"
            result = dict(Contents=[item(orphan), item(concurrent)])
            await revoked(store, {"new": concurrent}, fid="new")
            return result

        client.list_objects_v2.side_effect = page
        assert [r async for r in candidates(store.engine, s3, timedelta(days=1), 10)] == [
            {"candidate": orphan, "last_modified": old.isoformat()}
        ]
        client.delete_object.assert_not_called()
        assert await usage(store) == 2 * len(DATA)


async def test_primary_rechecked_after_list_and_standby_fails_closed(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        client = AsyncMock()
        s3 = S3Objects(CONFIG, client)
        client.list_objects_v2.return_value = {
            "Contents": [
                {"Key": s3.new_key(), "LastModified": datetime.now(UTC) - timedelta(days=3)}
            ]
        }
        checks = 0

        @sa.event.listens_for(store.engine.sync_engine, "before_cursor_execute", retval=True)
        def standby(conn, cursor, statement, parameters, context, executemany):
            nonlocal checks
            if statement == "SELECT pg_is_in_recovery()":
                checks += 1
                if checks == 2:
                    return "SELECT true", parameters
            return statement, parameters

        with pytest.raises(RuntimeError, match="Primary required"):
            await anext(candidates(store.engine, s3, timedelta(days=1), 2))
        assert checks == 2
        client.delete_object.assert_not_called()


async def test_zero_copy_failed_refund_backs_off_and_rolls_back(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        await revoked(store, {}, report=True)
        clean = store.workspace.cleanup
        owner = sa.and_(quotas.c.tenant_id == "tenant-a", quotas.c.user_id == "user-a")
        async with store.transaction() as db:
            await db.execute(quotas.update().where(owner).values(allocated_bytes=0))
        tick = 1.0
        monkeypatch.setattr("app.workspace.cleanup.monotonic", lambda: tick)
        await clean.collect_deleted()
        async with store.transaction() as db:
            assert await db.scalar(sa.select(files.c.state)) == "deleted"
            await db.execute(quotas.update().where(owner).values(allocated_bytes=len(DATA)))
        await clean.collect_deleted()
        assert await usage(store) == len(DATA)
        tick += 6
        await clean.collect_deleted()
        assert await usage(store) == 0


async def test_delete_finishes_after_reuse_without_refunding_new_attempt(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        ws = store.workspace
        old = ws.objects.new_key()
        await revoked(store, {"old": old})
        await ws.objects.put(old, DATA, DIGEST)
        delete = ws.objects.delete

        async def reuse(key):
            assert key == old
            await delete(key)
            row = await reserve(ws, key="revoked", name="fixture")
            assert row["id"] == "revoked"
            fresh = await ws.uploads.register_object(auth(), row)
            await ws.objects.put(fresh, DATA, DIGEST)
            await ws.uploads.publish_upload(auth(), row, fresh)

        monkeypatch.setattr(ws.objects, "delete", reuse)
        await ws.cleanup.collect_uploads()
        assert await usage(store) == len(DATA)
        async with store.engine.connect() as db:
            assert await db.scalar(sa.select(files.c.state)) == "ready"
            record = (await db.execute(sa.select(objects))).one()
        assert record.state == "active" and ws.objects.data == {record.storage_key: DATA}
        await ws.cleanup._remove_object(record)
        assert ws.objects.data == {record.storage_key: DATA}


async def test_lost_commit_ack_does_not_refund_again(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, *_):
        store = api.state.store
        ws = store.workspace
        key = ws.objects.new_key()
        await revoked(store, {"old": key})
        await ws.objects.put(key, DATA, DIGEST)
        kept = await reserve(ws)
        transaction = store.transaction
        lost = False

        @asynccontextmanager
        async def uncertain():
            nonlocal lost
            async with transaction() as db:
                yield db
            if not lost:
                lost = True
                raise TimeoutError

        with monkeypatch.context() as patch:
            patch.setattr(store, "transaction", uncertain)
            await ws.cleanup.collect_uploads()
        assert lost and not ws.objects.data
        await ws.cleanup.collect_uploads()
        assert await usage(store) == len(DATA)
        async with store.engine.connect() as db:
            assert (await db.scalars(sa.select(files.c.id))).one() == kept["id"]


async def test_pagination_cycle_fails_closed():
    client = AsyncMock()
    client.list_objects_v2.side_effect = [
        dict(Contents=[], IsTruncated=True, NextContinuationToken=token)
        for token in ("a", "b", "a")
    ]
    with pytest.raises(Unknown):
        _ = [page async for page in S3Objects(CONFIG, client).pages(3)]
    assert client.list_objects_v2.await_count == 3
