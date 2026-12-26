"""Run only with a fresh R14 private test bucket. Intentionally retain the orphan for inspection."""

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
import sqlalchemy as sa
from app.db.schema import file_objects, files, workspace_quotas
from app.db.store import Store
from app.workspace.cleanup import ObjectCleanup
from app.workspace.objects import Missing, S3Config, open_objects
from conftest import ROOT, database_settings
from test_object_cleanup import revoked
from test_object_upload import DATA, DIGEST, usage

pytestmark = pytest.mark.skipif(os.getenv("R14_LIVE") != "1", reason="Requires isolated R14 RustFS")


@asynccontextmanager
async def isolated(tmp_path):
    settings = await database_settings(tmp_path)
    config = S3Config(
        "http://127.0.0.1:" + str(int(os.environ["R11_PORT"])),
        os.environ["R14_TEST_BUCKET"],
        "r14/" + uuid4().hex + "/",
        os.environ["R11_ACCESS"],
        os.environ["R11_SECRET"],
    )
    assert config.bucket.startswith("r14-test-")
    env = os.environ | dict(
        PYTHONPATH=str(ROOT / "backend"),
        PYTHON_DOTENV_DISABLED="1",
        DATABASE_URL=settings.database_url,
        P0_DATABASE_SCHEMA=settings.database_schema,
        P1_S3_ENDPOINT=config.endpoint,
        P1_S3_BUCKET=config.bucket,
        P1_S3_PREFIX=config.prefix,
        P1_S3_ACCESS_KEY=config.access_key,
        P1_S3_SECRET_KEY=config.secret_key,
        R14_GATE=str(tmp_path),
    )
    store = Store(settings.database_url, settings.database_schema)
    try:
        async with open_objects(config) as objects:
            yield store, objects, env
    finally:
        await store.close()


async def process(env, *args):
    return await asyncio.create_subprocess_exec(
        sys.executable,
        *args,
        cwd=ROOT,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


async def cli(env, *args, ok=True):
    child = await process(env, "-m", "app.workspace.reconcile", *args)
    try:
        output, err = await asyncio.wait_for(child.communicate(), 30)
        assert (child.returncode == 0) == ok
        assert all(
            env[key].encode() not in output + err
            for key in ("P1_S3_ACCESS_KEY", "P1_S3_SECRET_KEY", "DATABASE_URL")
        )
        if not ok:
            assert not output and b"check incomplete" in err
        return [json.loads(line) for line in output.splitlines()]
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()


@pytest.mark.parametrize("duplicate", [False, True])
async def test_real_two_cleaners_finalize_one_refund(tmp_path, duplicate):
    async with isolated(tmp_path) as (store, objects, env):
        keys = {"a": objects.new_key()}
        if not duplicate:
            keys["b"] = objects.new_key()
        await revoked(store, keys, report=True)
        for key in keys.values():
            await objects.put(key, DATA, DIGEST)
        children = []
        try:
            for name, oid in [("left", "a"), ("right", "a" if duplicate else "b")]:
                children.append(
                    await process(env, str(ROOT / "backend/tests/r14_cleanup_probe.py"), name, oid)
                )
            async with asyncio.timeout(24):
                while not all((tmp_path / name).exists() for name in ("left", "right")):
                    assert all(child.returncode is None for child in children)
                    await asyncio.sleep(0.03)
            for key in keys.values():
                with pytest.raises(Missing):
                    await objects.head(key)
            async with store.transaction() as db:
                for table in (files, file_objects, workspace_quotas):
                    assert (await db.execute(sa.select(table).with_for_update(nowait=True))).all()
            assert await usage(store) == len(DATA)
            (tmp_path / "go").touch()
            for child in children:
                assert await asyncio.wait_for(child.wait(), 15) == 0
        finally:
            for child in children:
                if child.returncode is None:
                    child.kill()
                    await child.wait()
        assert await usage(store) == 0
        async with store.engine.connect() as db:
            assert await db.scalar(sa.select(files.c.id)) is None
            assert await db.scalar(sa.select(file_objects.c.id)) is None


async def test_rollback_after_real_delete_late_put_and_read_only_cli(tmp_path, monkeypatch):
    async with isolated(tmp_path) as (store, objects, env):
        key = objects.new_key()
        await revoked(store, {"first": key})
        await objects.put(key, DATA, DIGEST)
        cleanup = ObjectCleanup(store, objects)
        transaction = store.transaction
        failed = False

        @asynccontextmanager
        async def rollback():
            nonlocal failed
            async with transaction() as db:
                yield db
                if not failed:
                    assert not await db.scalar(sa.select(files.c.id))
                    failed = True
                    raise RuntimeError("before commit")

        with monkeypatch.context() as patch:
            patch.setattr(store, "transaction", rollback)
            await cleanup.collect_uploads()
        assert failed and await usage(store) == len(DATA)
        with pytest.raises(Missing):
            await objects.head(key)
        async with transaction() as db:
            assert await db.scalar(sa.select(file_objects.c.cleanup_after))
            await db.execute(file_objects.update().values(cleanup_after=sa.func.clock_timestamp()))
        await ObjectCleanup(store, objects).collect_uploads()
        assert await usage(store) == 0
        # The late writer lands only after finalization. Leave the unregistered key untouched.
        await objects.put(key, DATA, DIGEST)
        pending = {"later": objects.new_key(), "another": objects.new_key()}
        await revoked(store, pending)
        for registered in pending.values():
            await objects.put(registered, DATA, DIGEST)
        assert not await cli(env, "orphans", "--page-size", "1")
        await asyncio.sleep(1.1)
        result = await cli(env, "orphans", "--page-size", "1", "--min-age-seconds", "1")
        assert [row["candidate"] for row in result] == [key]
        assert len([name async for name in objects.keys(page_size=1)]) == 3
        (row,) = await cli(env, "quotas", "--tenant", "tenant-a", "--user", "user-a")
        assert not row["mismatch"] and row["billable_bytes"] == row["allocated_bytes"] == len(DATA)
        await cli(
            env | {"DATABASE_URL": "postgresql://private:fixture@127.0.0.1:1/test"},
            "orphans",
            ok=False,
        )
        await cleanup.collect_uploads()
        assert await usage(store) == 0
        assert [name async for name in objects.keys()] == [key]
