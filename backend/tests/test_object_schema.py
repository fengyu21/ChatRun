import asyncio

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from app.db.schema import file_objects, files, memberships, users, workspace_quotas
from conftest import ROOT, database_settings, migrate, open_store


def downgrade(conn):
    config = Config(str(ROOT / "alembic.ini"))
    config.attributes["connection"] = conn
    command.downgrade(config, "-1")


async def test_empty_round_trip(tmp_path):
    await database_settings(tmp_path, seed=False)
    store = await open_store(tmp_path)

    try:
        async with store.transaction() as db:
            assert await db.scalar(sa.text("SELECT to_regclass('file_cleanup')")) is None
            await db.run_sync(downgrade)
            assert await db.scalar(sa.text("SELECT version_num FROM alembic_version")) == (
                "0028_message_batches"
            )
            await db.run_sync(downgrade)
            assert await db.scalar(sa.text("SELECT version_num FROM alembic_version")) == (
                "0027_scheduler_quota"
            )
            await db.run_sync(downgrade)
            assert await db.scalar(sa.text("SELECT version_num FROM alembic_version")) == (
                "0026_report_objects"
            )
            assert await db.scalar(sa.text("SELECT to_regclass('schedule_scan_cursor')")) is None
            await db.run_sync(downgrade)
            assert (
                await db.scalar(sa.text("SELECT version_num FROM alembic_version"))
                == "0025_upload_attempts"
            )
            assert await db.scalar(sa.text("SELECT to_regclass('file_cleanup')")) is not None
            await db.run_sync(downgrade)
            assert await db.scalar(sa.text("SELECT version_num FROM alembic_version")) == (
                "0024_workspace_objects"
            )
            assert await db.scalar(sa.text("SELECT to_regclass('file_objects')")) is not None
            await db.run_sync(downgrade)
            assert await db.scalar(sa.text("SELECT version_num FROM alembic_version")) == (
                "0023_run_queue_indexes"
            )
            for name in ("workspace_quotas", "file_objects"):
                assert await db.scalar(sa.text("SELECT to_regclass(:name)"), {"name": name}) is None
        with pytest.raises(RuntimeError, match="version mismatch"):
            await store.check_schema()
        async with store.transaction() as db:
            await db.run_sync(migrate)
        await store.check_schema()
    finally:
        await store.close()


async def test_unconfigured_membership_writer_cannot_grant_quota(tmp_path):
    settings = await database_settings(tmp_path)
    engine = sa.ext.asyncio.create_async_engine(
        settings.database_url,
        connect_args={"server_settings": {"search_path": settings.database_schema}},
    )
    try:
        async with engine.begin() as db:
            assert (
                await db.scalar(sa.text("SELECT current_setting('chatrun.quota_bytes', true)"))
                is None
            )
            for uid in ("missing", "empty"):
                if uid == "empty":
                    await db.execute(sa.text("SET LOCAL chatrun.quota_bytes = ''"))
                await db.execute(users.insert().values(id=uid, display_name=uid, created_at="t"))
                await db.execute(
                    memberships.insert().values(
                        tenant_id="tenant-a", user_id=uid, status="active", created_at="t"
                    )
                )
                assert (
                    await db.scalar(
                        sa.select(workspace_quotas.c.quota_bytes).where(
                            workspace_quotas.c.user_id == uid
                        )
                    )
                    == 0
                )
    finally:
        await engine.dispose()


async def rejected(db, stmt, code):
    with pytest.raises(sa.exc.IntegrityError) as error:
        async with db.begin_nested():
            await db.execute(stmt)
    assert error.value.orig.sqlstate == code


owner = dict(tenant_id="tenant-a", user_id="user-a")


async def test_object_identity(tmp_path):
    store = await open_store(tmp_path)
    try:
        async with store.transaction() as db:
            await db.execute(
                files.insert().values(
                    **owner,
                    id="file",
                    name="test",
                    media_type="application/pdf",
                    size_bytes=1,
                    state="ready",
                    kind="upload",
                    upload_key="upload",
                    sha256="a" * 64,
                    created_at="fixture",
                )
            )
            attempt = dict(file_id="file", size_bytes=1, sha256="a" * 64, state="active")
            states = ("active", "writing", "available", "cleanup", "writing")
            for index, state in enumerate(states):
                key = str(index)
                await db.execute(
                    file_objects.insert().values(
                        attempt | dict(id=key, storage_key=key, state=state)
                    )
                )
            candidate = attempt | dict(id="other", storage_key="new", state="writing")
            for changes, code in [
                (dict(state="active"), "23505"),
                (dict(storage_key="0"), "23505"),
                (dict(file_id="absent"), "23503"),
                (dict(size_bytes=0), "23514"),
                (dict(state="ready"), "23514"),
                (dict(sha256="A" * 64), "23514"),
            ]:
                await rejected(db, file_objects.insert().values(candidate | changes), code)
            await rejected(db, file_objects.update().values(storage_key="replace"), "23514")
            await rejected(db, file_objects.update().values(file_id="other"), "23514")
            await rejected(db, files.delete(), "23503")
            await db.execute(
                workspace_quotas.delete().where(workspace_quotas.c.user_id == "user-a")
            )
            for changes, code in [
                (dict(user_id="user-b"), "23503"),
                (dict(quota_bytes=-1), "23514"),
                (dict(allocated_bytes=-1), "23514"),
            ]:
                await rejected(
                    db,
                    workspace_quotas.insert().values(owner | dict(quota_bytes=100) | changes),
                    code,
                )
    finally:
        await store.close()


async def test_quota_contention(tmp_path):
    store = await open_store(tmp_path)
    q = workspace_quotas
    barrier = asyncio.Barrier(2)

    async def reserve():
        async with store.transaction() as db:
            pid = await db.scalar(sa.text("SELECT pg_backend_pid()"))
            await asyncio.wait_for(barrier.wait(), 10)
            result = await db.scalar(
                q.update()
                .where(
                    q.c.tenant_id == "tenant-a",
                    q.c.user_id == "user-a",
                    q.c.quota_bytes - q.c.allocated_bytes >= 60,
                )
                .values(allocated_bytes=q.c.allocated_bytes + 60)
                .returning(q.c.allocated_bytes)
            )
            return pid, result

    try:
        async with store.transaction() as db:
            await db.execute(q.update().where(q.c.user_id == "user-a").values(quota_bytes=100))
        a, b = await asyncio.gather(reserve(), reserve())
        assert a[0] != b[0]
        assert {a[1], b[1]} == {None, 60}
        async with store.transaction() as db:
            await db.execute(q.update().values(quota_bytes=50))
            assert (
                await db.scalar(sa.select(q.c.allocated_bytes).where(q.c.user_id == "user-a")) == 60
            )
    finally:
        await store.close()
