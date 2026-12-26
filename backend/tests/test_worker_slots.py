"""Worker admission and handoff tests against isolated PostgreSQL."""

import asyncio
from collections import defaultdict
from time import perf_counter
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from app.config import Settings
from app.contracts import ModelResponse
from app.db.run_lease import RunLease
from app.db.schema import runs
from app.streaming.run_publisher import PublishLease
from app.worker import Worker, running_worker
from conftest import (
    StubModel,
    auth,
    conversation,
    headers,
    queue_chat,
    running_app,
    submit,
    wait_run,
)


class Gates(StubModel):
    def __init__(self):
        self.started = defaultdict(asyncio.Event)
        self.release = defaultdict(asyncio.Event)

    async def complete(self, request):
        marker = request.messages[-1].content
        self.started[marker].set()
        await self.release[marker].wait()
        return ModelResponse(text=f"answer {marker}")


@pytest.mark.parametrize("value", [0, -1, True, 1.5])
def test_invalid_concurrency(value):
    with pytest.raises(ValueError, match="worker_concurrency"):
        Settings(worker_concurrency=value)


async def test_slots_limit_claims_and_cancel_only_one_run(tmp_path):
    model = Gates()
    async with running_app(tmp_path, model=model, worker_concurrency=2, shutdown_timeout=0.1) as (
        api,
        client,
    ):
        rooms = [await conversation(client) for _ in range(3)]
        ids = [
            (await submit(client, room, name)).json()["run_id"]
            for room, name in zip(rooms, "abc", strict=True)
        ]
        for name in "ab":
            await asyncio.wait_for(model.started[name].wait(), 4)
        assert (await api.state.store.get_run(auth(), ids[2]))["state"] == "queued"
        assert not model.started["c"].is_set()
        response = await client.post(f"/runs/{ids[0]}/cancel", headers=headers())
        assert response.status_code in (200, 202)
        await asyncio.wait_for(model.started["c"].wait(), 4)
        assert (await wait_run(client, ids[0]))["state"] == "cancelled"
        assert (await api.state.store.get_run(auth(), ids[1]))["state"] == "running"
        for name in "bc":
            model.release[name].set()
        for rid in ids[1:]:
            assert (await wait_run(client, rid))["state"] == "succeeded"


async def test_handoff_cannot_expire_a_successor_even_with_same_worker_id(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        rid = await queue_chat(store, await conversation(client), "handoff")
        first = await store.claim_run("shared", 30)
        lease = RunLease.from_run(first)
        assert await store.relinquish_lease(lease)
        assert not await store.renew_lease(lease, 30)
        assert not await store.relinquish_lease(lease)
        recovered = await store.reap_expired("shared", 30)
        assert recovered.run_id == rid and recovered.run["fencing_token"] == lease.token + 1
        assert not await store.relinquish_lease(lease)
        assert await store.renew_lease(RunLease.from_run(recovered.run), 30)


async def test_handoff_database_failure_leaves_run_for_natural_expiry(tmp_path, monkeypatch):
    model = Gates()
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        rid = await queue_chat(store, await conversation(client), "hold")
        tried = []

        async def unavailable(lease):
            tried.append(lease.run_id)
            raise TimeoutError

        monkeypatch.setattr(store, "relinquish_lease", unavailable)
        async with running_worker(store, Settings(shutdown_timeout=0.1), model=model):
            await asyncio.wait_for(model.started["hold"].wait(), 4)
        assert tried == [rid]
        assert (await store.get_run(auth(), rid))["state"] == "running"
        async with store.transaction() as db:
            await db.execute(
                runs.update().where(runs.c.id == rid).values(lease_until=sa.func.clock_timestamp())
            )
        assert (await store.reap_expired("next", 30)).run["fencing_token"] == 2


@pytest.mark.parametrize("slots", [1, 2, 4])
async def test_parallel_run_batch(tmp_path, slots):
    class TimedModel(StubModel):
        active = peak = 0

        async def complete(self, request):
            self.active += 1
            self.peak = max(self.peak, self.active)
            try:
                await asyncio.sleep(0.35)
                return ModelResponse(text="done")
            finally:
                self.active -= 1

    model = TimedModel()
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        ids = [await queue_chat(store, await conversation(client), "sample") for _ in range(12)]
        started = perf_counter()
        async with running_worker(
            store, Settings(worker_concurrency=slots, worker_poll_interval=0.03), model=model
        ):
            async with asyncio.timeout(40):
                while True:
                    async with store.engine.connect() as db:
                        states = list(
                            await db.scalars(sa.select(runs.c.state).where(runs.c.id.in_(ids)))
                        )
                    if states == ["succeeded"] * len(ids):
                        break
                    assert set(states) <= {"queued", "running", "succeeded"}
                    await asyncio.sleep(0.02)
            elapsed = perf_counter() - started
            assert model.peak == slots
            print(
                f"BENCH slots={slots} runs={len(ids)} peak={model.peak} "
                f"elapsed={elapsed:.3f} throughput={len(ids) / elapsed:.2f}"
            )


@pytest.mark.parametrize("watcher", ["heartbeat", "cancellation"])
async def test_rollback_error_cannot_restart_a_cancelled_watcher(watcher):
    entered = asyncio.Event()

    class Store:
        async def interrupted_query(self, *args):
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise sa.exc.PendingRollbackError("rollback after cancellation") from None

        renew_lease = cancellation_requested = interrupted_query

    worker = Worker(Store(), None, Settings(lease_heartbeat_interval=0.01))
    lease = RunLease("run", worker.id, 1)
    worker.cancel_checks[lease] = asyncio.Event()
    worker.cancel_checks[lease].set()
    allowed = asyncio.Event()
    if watcher == "heartbeat":
        operation = worker._heartbeat(lease, allowed, PublishLease(perf_counter(), 30, allowed))
    else:
        operation = worker._watch_cancellation(lease)
    task = asyncio.create_task(operation)
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 1)


async def test_shutdown_stops_cleanup_when_rollback_masks_cancellation():
    entered = asyncio.Event()

    class Cleanup:
        async def collect_deleted(self):
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise sa.exc.PendingRollbackError("cancelled during cleanup") from None

        async def collect_uploads(self):
            pytest.fail("shutdown must not start another cleanup query")

    store = SimpleNamespace(workspace=SimpleNamespace(cleanup=Cleanup()))
    worker = Worker(store, None, Settings(repair_interval=60))
    task = asyncio.create_task(worker._cleanup())
    await asyncio.wait_for(entered.wait(), 2)
    worker.stopping.set()
    task.cancel()
    await asyncio.wait_for(task, 1)
