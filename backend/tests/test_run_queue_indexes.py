import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from app.db.run_lease import lock_expired_run, lock_next_conversation
from app.db.schema import SCHEMA_REVISION, database_engine, runs
from app.db.store import Store
from app.seed import seed_identities
from conftest import ROOT, database_settings, migrate

QUEUE = "runs_queued_conversation_idx"
LEASE = "runs_running_lease_idx"


def downgrade(connection):
    config = Config(str(ROOT / "alembic.ini"))
    config.attributes["connection"] = connection
    command.downgrade(config, "0022_stream_identity")


async def check_indexes(db, installed):
    revision = await db.scalar(sa.text("SELECT version_num FROM alembic_version"))
    assert revision == (SCHEMA_REVISION if installed else "0022_stream_identity")
    indexes = await db.run_sync(lambda conn: sa.inspect(conn).get_indexes("runs"))
    actual = {idx["name"]: idx for idx in indexes}
    assert actual["runs_one_running_per_conversation"]["unique"]
    for name in (QUEUE, LEASE):
        assert (name in actual) == installed
        if installed:
            index = next(idx for idx in runs.indexes if idx.name == name)
            assert actual[name]["column_names"] == list(index.columns.keys())
            assert actual[name]["include_columns"] == (["conversation_id"] if name == LEASE else [])
            predicate = actual[name]["dialect_options"]["postgresql_where"]
            assert ("'queued'" if name == QUEUE else "'running'") in predicate


async def seed_queue(db):
    await db.exec_driver_sql("""
        INSERT INTO conversations (id, tenant_id, user_id, created_at)
        SELECT 'c'||i, 'tenant-a', 'user-a', 'fixture' FROM generate_series(1, 512) i
    """)
    await db.exec_driver_sql("""
        INSERT INTO runs (id, tenant_id, user_id, conversation_id, input_message_id,
                          trigger, state, request_fingerprint, created_at, input_version,
                          history_cutoff, worker_id, fencing_token, lease_until)
        SELECT 'r'||i, 'tenant-a', 'user-a', 'c'||(1+(i-1)%512), 'm'||i, 'message',
               CASE WHEN i <= 128 THEN 'running' WHEN i <= 512 THEN 'queued'
                    ELSE 'succeeded' END, 'fixture', lpad(i::text, 5, '0'), 2, 0,
               CASE WHEN i <= 128 THEN 'worker' END, 1,
               CASE WHEN i <= 128 THEN now() + interval '1 hour' END
        FROM generate_series(1, 8192) i
    """)
    await db.exec_driver_sql("""
        INSERT INTO messages (id, tenant_id, user_id, conversation_id, run_id,
                              role, content, created_at)
        SELECT input_message_id, tenant_id, user_id, conversation_id, id,
               'user', 'fixture', created_at FROM runs
    """)


async def check_plans(db):
    await db.exec_driver_sql("ANALYZE conversations")

    probes = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        probes.append((statement, parameters))

    sa.event.listen(db.sync_connection, "before_cursor_execute", capture)
    try:
        assert await lock_next_conversation(db) == "c129"
        assert await lock_expired_run(db) is None
    finally:
        sa.event.remove(db.sync_connection, "before_cursor_execute", capture)

    for (sql, params), name in zip(probes, (QUEUE, LEASE), strict=True):
        result = await db.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS) " + sql, params)
        plan = "\n".join(result.scalars())
        print(plan)
        assert name in plan, plan
        if name == LEASE:
            assert "Index Cond: (lease_until <= statement_timestamp())" in plan, plan


async def test_run_queue_indexes_round_trip_and_plans(tmp_path):
    settings = await database_settings(tmp_path, seed=False)
    engine = database_engine(settings.database_url, settings.database_schema)
    try:
        async with engine.begin() as db:
            await check_indexes(db, True)
            await db.run_sync(downgrade)
            await check_indexes(db, False)
        async with engine.begin() as db:
            await db.run_sync(migrate)
            await check_indexes(db, True)
        store = Store(settings.database_url, settings.database_schema)
        try:
            await seed_identities(store)
        finally:
            await store.close()
        async with engine.begin() as db:
            await seed_queue(db)
        # Populate the visibility map so the planner can cost index-only scans.
        async with engine.connect() as db:
            await db.execution_options(isolation_level="AUTOCOMMIT")
            await db.exec_driver_sql("VACUUM ANALYZE runs")
        async with engine.begin() as db:
            await check_plans(db)
        with pytest.raises(sa.exc.DBAPIError, match="active executions"):
            async with engine.begin() as db:
                await db.run_sync(downgrade)
        async with engine.begin() as db:
            await db.execute(
                runs.update()
                .where(runs.c.state == "running")
                .values(state="cancelled", worker_id=None, lease_until=None)
            )
        async with engine.begin() as db:
            await db.run_sync(downgrade)
            await check_indexes(db, False)
            assert await db.scalar(sa.select(sa.func.count()).select_from(runs)) == 8192
    finally:
        await engine.dispose()
