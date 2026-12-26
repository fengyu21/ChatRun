import asyncio

import pytest
import sqlalchemy as sa
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from app.api import create_app
from app.auth import AuthContext, FakeIdentity
from app.db.schema import memberships, metadata, run_events
from app.db.store import Store
from conftest import RecordingModel, database_settings, headers, migrate, open_store, queue_chat


async def test_migration_is_repeatable_and_matches_metadata(tmp_path):
    settings = await database_settings(tmp_path / "migrations")
    store = Store(settings.database_url, settings.database_schema)
    try:
        async with store.transaction() as db:
            await db.run_sync(migrate)
            differences = await db.run_sync(
                lambda connection: compare_metadata(
                    MigrationContext.configure(connection), metadata
                )
            )
            assert differences == []
            names = await db.run_sync(lambda connection: sa.inspect(connection).get_table_names())
            assert {
                "tenants",
                "users",
                "memberships",
                "conversations",
                "messages",
                "runs",
                "steps",
                "run_events",
                "idempotency_keys",
                "alembic_version",
            } <= set(names)
        await store.check_schema()
    finally:
        await store.close()


async def test_application_refuses_missing_schema_and_does_not_create_tables(tmp_path):
    settings = await database_settings(tmp_path / "empty")
    store = Store(settings.database_url, settings.database_schema)
    model = RecordingModel()
    try:
        async with store.transaction() as db:
            await db.execute(sa.text("DROP TABLE alembic_version"))
        api = create_app(settings, model=model)
        with pytest.raises(RuntimeError, match="alembic upgrade head"):
            async with api.router.lifespan_context(api):
                pytest.fail("Application must not start on an unmigrated database")
        async with store.engine.connect() as db:
            assert await db.scalar(sa.text("SELECT to_regclass('alembic_version')")) is None
    finally:
        await model.close()
        await store.close()


async def test_header_identity_without_database_membership_is_rejected(tmp_path):
    import httpx

    settings = await database_settings(tmp_path / "unseeded")
    identity = FakeIdentity(
        {"unknown-db-user": AuthContext("unknown-db-user", "tenant-a", ("tenant-a",))}
    )
    model = RecordingModel()
    api = create_app(settings, model=model, identity=identity)
    try:
        async with api.router.lifespan_context(api):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/conversations", json={}, headers=headers("unknown-db-user")
                )
                assert response.status_code == 401
    finally:
        await model.close()


async def test_inactive_membership_cannot_create_or_read_resources(harness):
    from conftest import conversation, submit, wait_run

    api, client, *_ = harness
    conv = await conversation(client)
    run_id = (await submit(client, conv)).json()["run_id"]
    await wait_run(client, run_id)
    async with api.state.store.transaction() as db:
        await db.execute(
            memberships.update().where(memberships.c.user_id == "user-a").values(status="inactive")
        )
    for path in [
        f"/conversations/{conv}",
        f"/conversations/{conv}/messages",
        f"/conversations/{conv}/stream?stream_version=2",
        f"/runs/{run_id}",
        f"/runs/{run_id}/trace",
        f"/runs/{run_id}/events",
    ]:
        assert (await client.get(path, headers=headers())).status_code == 401
    assert (await client.post("/conversations", json={}, headers=headers())).status_code == 401
    assert (await submit(client, conv)).status_code == 401


async def test_database_rejects_event_owned_by_another_user_in_same_tenant(harness):
    from conftest import conversation, submit, wait_run

    api, client, *_ = harness
    conv = await conversation(client)
    run_id = (await submit(client, conv)).json()["run_id"]
    await wait_run(client, run_id)
    with pytest.raises(sa.exc.IntegrityError):
        async with api.state.store.transaction() as db:
            await db.execute(
                run_events.insert().values(
                    run_id=run_id, seq=1000, tenant_id="tenant-a", user_id="user-a2", payload={}
                )
            )


async def test_waiting_for_database_does_not_block_other_requests(harness):
    api, client, *_ = harness
    started = asyncio.Event()

    async def slow_query():
        async with api.state.store.engine.connect() as db:
            started.set()
            await db.execute(sa.text("SELECT pg_sleep(0.5)"))

    task = asyncio.create_task(slow_query())
    try:
        await started.wait()
        assert (await client.get("/healthz")).status_code == 200
        assert not task.done()
    finally:
        await task


async def test_concurrent_event_writers_allocate_unique_monotonic_sequences(tmp_path):
    from app.contracts import RunError
    from app.db.run_lease import RunLease
    from conftest import auth

    store = await open_store(tmp_path / "event-writers")
    try:
        conv = (await store.create_conversation(auth()))["id"]
        run_id = await queue_chat(store, conv, "events")
        run = await store.claim_run("event-writer", 30, run_id=run_id)
        step_id = await store.start_step(run, "model", 1)
        lease = RunLease.from_run(run)
        await asyncio.gather(
            *[
                store.step_event(lease, step_id, "context.stats", {"probe": index})
                for index in range(20)
            ]
        )
        await store.fail_run(
            lease,
            RunError(
                category="internal", code="test_end", message="End test run", source="runtime"
            ),
        )
        events, state = await store.read_events(auth(), run["id"], 0)
        assert state == "failed"
        assert [event["seq"] for event in events] == list(range(1, len(events) + 1))
        assert len([event for event in events if event["type"] == "context.stats"]) == 20
        assert events[-1]["type"] == "run.finished"
    finally:
        await store.close()


async def test_application_refuses_an_unknown_schema_revision(tmp_path):
    store = await open_store(tmp_path / "wrong-revision")
    try:
        async with store.transaction() as db:
            await db.execute(sa.text("UPDATE alembic_version SET version_num='unknown'"))
        with pytest.raises(RuntimeError, match="version mismatch"):
            await store.check_schema()
    finally:
        await store.close()
