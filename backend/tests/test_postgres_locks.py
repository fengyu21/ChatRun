"""Exercise PostgreSQL lock outcomes and the Run checkpoint retry boundary."""

import asyncio
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from app.agent.context import RunContext
from app.agent.tools import ToolRegistry
from app.db import store as store_module
from app.db.execution import RunExecution
from app.db.run_lease import LeaseLost, RunCancelled
from app.db.schema import execution_parts, messages, run_events, runs, steps
from conftest import StubModel, conversation, headers, running_app


@pytest.fixture
async def lock_rows(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, _):
        engine = api.state.store.engine
        async with engine.begin() as db:
            await db.execute(sa.text("CREATE TABLE lock_probe (id integer PRIMARY KEY, n integer)"))
            await db.execute(sa.text("INSERT INTO lock_probe VALUES (1, 0), (2, 0)"))
        yield engine


async def increment(db, row):
    await db.execute(sa.text("UPDATE lock_probe SET n = n + 1 WHERE id = :id"), {"id": row})


async def counts(engine):
    async with engine.connect() as db:
        return (await db.scalars(sa.text("SELECT n FROM lock_probe ORDER BY id"))).all()


async def test_reverse_lock_order_aborts_one_transaction_and_same_order_serializes(lock_rows):
    both_locked = asyncio.Barrier(2)

    async def reversed_order(first, second):
        async with lock_rows.begin() as db:
            await db.execute(sa.text("SET LOCAL statement_timeout = '8s'"))
            await increment(db, first)
            await both_locked.wait()
            await increment(db, second)

    async with asyncio.timeout(10):
        results = await asyncio.gather(
            reversed_order(1, 2), reversed_order(2, 1), return_exceptions=True
        )
    assert results.count(None) == 1
    (failure,) = [result for result in results if result is not None]
    assert isinstance(failure, sa.exc.DBAPIError) and failure.orig.sqlstate == "40P01"
    assert await counts(lock_rows) == [1, 1]

    async with lock_rows.connect() as owner, lock_rows.connect() as waiter:
        async with owner.begin(), waiter.begin():
            await waiter.execute(sa.text("SET LOCAL statement_timeout = '8s'"))
            owner_pid = await owner.scalar(sa.text("SELECT pg_backend_pid()"))
            waiter_pid = await waiter.scalar(sa.text("SELECT pg_backend_pid()"))
            assert owner_pid != waiter_pid
            await increment(owner, 1)
            pending = asyncio.create_task(increment(waiter, 1))
            try:
                async with asyncio.timeout(5):
                    while owner_pid not in await owner.scalar(
                        sa.text("SELECT pg_blocking_pids(:pid)"), {"pid": waiter_pid}
                    ):
                        assert not pending.done()
                        await asyncio.sleep(0.01)
                await increment(owner, 2)
                await owner.commit()
            finally:
                if not pending.done() and owner.in_transaction():
                    await owner.rollback()
                await pending
            await increment(waiter, 2)
    assert await counts(lock_rows) == [3, 3]


async def test_postgres_distinguishes_lock_unavailable_and_serialization_failure(lock_rows):
    async with lock_rows.begin() as owner:
        await increment(owner, 1)
        with pytest.raises(sa.exc.DBAPIError) as busy:
            async with lock_rows.begin() as waiter:
                await waiter.execute(
                    sa.text("SELECT id FROM lock_probe WHERE id=1 FOR UPDATE NOWAIT")
                )
        assert busy.value.orig.sqlstate == "55P03"
    assert await counts(lock_rows) == [1, 0]

    async with lock_rows.connect() as stale:
        await stale.execution_options(isolation_level="SERIALIZABLE")
        with pytest.raises(sa.exc.DBAPIError) as conflict:
            async with stale.begin():
                assert await stale.scalar(sa.text("SELECT n FROM lock_probe WHERE id=1")) == 1
                async with lock_rows.begin() as newer:
                    await increment(newer, 1)
                await increment(stale, 1)
        assert conflict.value.orig.sqlstate == "40001"
    assert await counts(lock_rows) == [2, 0]


@pytest.mark.parametrize(
    ("outcome", "error", "attempts", "backoffs"),
    [
        ("exhausted", sa.exc.DBAPIError, 3, 2),
        ("cancelled", RunCancelled, 1, 1),
        ("lease_lost", LeaseLost, 1, 1),
    ],
)
async def test_chat_checkpoint_retry_stops_without_committing(
    tmp_path, monkeypatch, outcome, error, attempts, backoffs
):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        accepted = await client.post(
            f"/conversations/{cid}/messages",
            headers=headers(key="checkpoint-retry"),
            json={"message": "Input for checkpoint"},
        )
        assert accepted.status_code == 202, accepted.text
        mid = accepted.json()["message_id"]
        store = api.state.store
        run = await store.claim_run("original-worker", 60)
        assert run["conversation_id"] == cid
        rid = run["id"]
        context = await RunContext.load(store, StubModel(), ToolRegistry(), api.state.settings, run)
        step_id, request = await context.prepare_model_step(1, 0)
        assert list(context.prepared_inputs) == [mid]

        async def assert_unconsumed():
            async with store.engine.connect() as db:
                step = (
                    (await db.execute(sa.select(steps).where(steps.c.id == step_id)))
                    .mappings()
                    .one()
                )
                assert step["execution"] is None
                assert step["attempt"] == 1
                assert not await db.scalar(
                    sa.select(sa.exists().where(execution_parts.c.run_id == rid))
                )
                message = (
                    (await db.execute(sa.select(messages).where(messages.c.id == mid)))
                    .mappings()
                    .one()
                )
                assert message["consumed_step_id"] is None and message["history_seq"] is None
                assert not await db.scalar(
                    sa.select(
                        sa.exists().where(
                            run_events.c.run_id == rid,
                            run_events.c.payload["type"].astext == "inputs.applied",
                        )
                    )
                )

        consume = store.consume_chat_inputs
        conflicts, delays = [], []
        sleeping, resume = asyncio.Event(), asyncio.Event()

        async def serialization_failure(db, *args):
            await consume(db, *args)
            try:
                await db.execute(sa.text("DO $$ BEGIN RAISE SQLSTATE '40001'; END $$"))
            except sa.exc.DBAPIError as exc:
                conflicts.append(exc)
                raise

        async def hold_backoff(delay):
            delays.append(delay)
            sleeping.set()
            await resume.wait()

        monkeypatch.setattr(store, "consume_chat_inputs", serialization_failure)
        monkeypatch.setattr(store_module, "asyncio", SimpleNamespace(sleep=hold_backoff))
        checkpoint = asyncio.create_task(
            RunExecution(store, run).checkpoint_model(step_id, request, context, {})
        )
        try:
            async with asyncio.timeout(10):
                await sleeping.wait()
                await assert_unconsumed()
                if outcome == "cancelled":
                    cancelled = await client.post(f"/runs/{rid}/cancel", headers=headers())
                    assert cancelled.status_code == 202, cancelled.text
                    assert cancelled.json()["cancel_requested_at"]
                elif outcome == "lease_lost":
                    async with store.transaction() as db:
                        await db.execute(
                            runs.update()
                            .where(runs.c.id == rid)
                            .values(lease_until=sa.func.clock_timestamp())
                        )
                    recovery = await store.reap_expired("replacement-worker", 60)
                    assert recovery.run["id"] == rid
                    assert recovery.run["fencing_token"] == run["fencing_token"] + 1
                resume.set()
                with pytest.raises(error) as stopped:
                    await checkpoint
        finally:
            checkpoint.cancel()
            await asyncio.gather(checkpoint, return_exceptions=True)
        assert [exc.orig.sqlstate for exc in conflicts] == ["40001"] * attempts
        assert len(delays) == backoffs
        if outcome == "exhausted":
            assert stopped.value is conflicts[-1]
        await assert_unconsumed()
