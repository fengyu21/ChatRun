"""Only generated objects in a new private local bucket and per-test random prefix."""

import os
from dataclasses import replace

import pytest
import sqlalchemy as sa
from app.db.schema import database_engine
from app.workspace import reconcile
from app.workspace.objects import ConfigurationError, Missing, S3Objects, open_objects
from test_object_cleanup import revoked
from test_object_cleanup_live import cli, isolated
from test_object_upload import DATA, DIGEST, usage

pytestmark = pytest.mark.skipif(
    os.getenv("R14_ORPHAN_LIVE") != "1", reason="Requires a new isolated R14b bucket"
)


async def test_private_orphan_delete(tmp_path, monkeypatch):
    async with isolated(tmp_path) as (store, objects, env):
        assert not [key async for key in objects.keys()]
        keep = objects.new_key()
        orphan = objects.new_key()
        second = objects.new_key()
        await revoked(store, {"keep": keep})
        for key in (keep, orphan, second):
            await objects.put(key, DATA, DIGEST)
        async with open_objects(replace(objects._config, retries=0)) as probe:
            item = next(
                item
                for page in [page async for page in probe.pages(2)]
                for item in page
                if item.key == orphan
            )
            statuses = []

            def observe(http_response, **kwargs):
                statuses.append(http_response.status_code)

            probe._client.meta.events.register("after-call.s3.DeleteObject", observe)
            with pytest.raises(ConfigurationError):
                await probe.delete_orphan(replace(item, etag='"00000000000000000000000000000000"'))
            assert statuses == [412]
            assert (await probe.head(orphan)).sha256 == DIGEST
        assert not await cli(env, "orphans")
        (young,) = await cli(env, "orphans", "--delete", "--page-size", "1")
        assert young["complete"] and young["deleted"] == 0
        assert len([key async for key in objects.keys()]) == 3

        # Advance only the test command's cutoff, never change the server clock.
        for key in (
            "DATABASE_URL",
            "P0_DATABASE_SCHEMA",
            "P1_S3_ENDPOINT",
            "P1_S3_BUCKET",
            "P1_S3_PREFIX",
            "P1_S3_ACCESS_KEY",
            "P1_S3_SECRET_KEY",
        ):
            monkeypatch.setenv(key, env[key])

        def future(*args):
            engine = database_engine(*args)

            @sa.event.listens_for(engine.sync_engine, "before_cursor_execute", retval=True)
            def advance(conn, cursor, statement, parameters, context, executemany):
                return statement.replace(
                    "clock_timestamp()", "(clock_timestamp() + interval '2 days')"
                ), parameters

            return engine

        monkeypatch.setattr(reconcile, "database_engine", future)
        calls = []
        original = S3Objects.delete_orphan

        async def guarded(self, item):
            assert item.key in (orphan, second)
            calls.append(item.key)
            await original(self, item)

        monkeypatch.setattr(S3Objects, "delete_orphan", guarded)

        async def execute(limit):
            progress = reconcile.Progress()
            args = reconcile.arguments(
                ["orphans", "--delete", "--page-size", "1", "--max-delete", str(limit)]
            )
            await reconcile.run(args, progress)
            return progress

        with pytest.raises(RuntimeError, match="Too many"):
            await execute(1)
        assert not calls
        done = await execute(2)
        assert done.deleted == 2 and set(calls) == {orphan, second}
        assert [key async for key in objects.keys()] == [keep]
        for key in (orphan, second):
            with pytest.raises(Missing):
                await objects.head(key)
        assert (await execute(2)).deleted == 0
        assert await usage(store) == len(DATA)
