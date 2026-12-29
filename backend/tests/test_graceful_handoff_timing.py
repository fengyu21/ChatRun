"""Explicit opt-in process timing, independent of the hard-kill benchmark."""

import asyncio
import json
import os
from pathlib import Path
from time import perf_counter

import pytest
import sqlalchemy as sa
from app.config import Settings
from app.db.schema import runs
from conftest import conversation, headers, persisted_events
from test_worker_processes import p32 as p32
from test_worker_processes import reached

pytestmark = pytest.mark.skipif(
    os.getenv("P32_PROCESS_ACCEPTANCE") != "1" or not os.getenv("CHATRUN_BOUNDARY_OUTPUT"),
    reason="Requires isolated process fixtures and an explicit timing output path",
)


@pytest.mark.parametrize("sample", [1, 2, 3])
async def test_default_graceful_handoff(p32, sample):
    h, upstream = p32
    for key in list(h.env):
        if key.startswith("P32_") or key in (
            "P1_SCHEDULE_SCAN_INTERVAL",
            "P0_MODEL_TIMEOUT",
            "LLM_TIMEOUT",
        ):
            del h.env[key]
    h.env["P04_REDIS_URL"] = ""
    assert (
        Settings.lease_seconds,
        Settings.lease_heartbeat_interval,
        Settings.shutdown_timeout,
        Settings.worker_poll_interval,
        Settings.worker_concurrency,
    ) == (30, 10, 10, 0.25, 2)
    await h.start_api()
    a = await h.worker("source")
    room = await conversation(h.client)
    marker = "pre-output-boundary"
    start = perf_counter()
    rid = await h.send(room, marker)
    await reached(upstream, marker)
    b = await h.worker("replacement")
    assert a.process.pid != b.process.pid
    assert upstream.calls[marker] == 1
    (step,) = await h.store.list_steps(rid)
    assert step["first_output_at"] is None

    async def observe():
        remaining = runs.c.lease_until - sa.func.clock_timestamp()
        async with h.store.engine.connect() as db:
            result = await db.execute(
                sa.select(runs, remaining.label("remaining")).where(runs.c.id == rid)
            )
            return result.mappings().one()

    old = await observe()
    assert old["state"] == "running" and old["fencing_token"] == 1
    assert int(old["worker_id"].split("_")[1]) == a.process.pid
    left = old["remaining"].total_seconds()
    assert 15 < left <= Settings.lease_seconds
    renewed = False
    released = None
    signal_at = perf_counter()
    a.stop()

    async def wait_exit():
        assert await a.process.wait() == 0
        return perf_counter() - signal_at

    try:
        async with asyncio.timeout(25), asyncio.TaskGroup() as group:
            exited = group.create_task(wait_exit())
            while True:
                row = await observe()
                elapsed = perf_counter() - signal_at
                if row["fencing_token"] != 1:
                    break
                renewed |= row["lease_until"] > old["lease_until"]
                if released is None and row["remaining"].total_seconds() <= 0:
                    released = elapsed
                await asyncio.sleep(0.025)
            takeover = elapsed
            assert row["fencing_token"] == 2 and row["state"] == "running"
            assert int(row["worker_id"].split("_")[1]) == b.process.pid
            assert takeover < left
            for key in ("execution_deadline", "history_cutoff"):
                assert row[key] == old[key]
            upstream.release[marker].set()
            while True:
                final = await h.row(runs, rid)
                if final["state"] != "running":
                    break
                await asyncio.sleep(0.025)
            terminal = perf_counter() - signal_at
            assert final["state"] == "succeeded" and final["fencing_token"] == 2
            reply = await h.client.get(f"/conversations/{room}/messages", headers=headers())
            reply.raise_for_status()
            (message,) = [m for m in reply.json()["messages"] if m["role"] == "assistant"]
            assert message["published"] and message["run_id"] == rid
            assert message["content"] == f"Started {marker}. Finished."
            readable = perf_counter() - signal_at
    finally:
        upstream.release[marker].set()

    events = await persisted_events(h.store, rid)
    for kind in ("run.recovered", "run.finished"):
        assert sum(e["type"] == kind for e in events) == 1
    assert upstream.calls[marker] == 2
    data = dict(
        sample=sample,
        remaining=left,
        renewed=renewed,
        released=released,
        exited=exited.result(),
        takeover=takeover,
        terminal=terminal,
        readable=readable,
        total=signal_at - start + readable,
        requests=upstream.calls[marker],
    )
    await asyncio.to_thread(append_sample, data)


def append_sample(data):
    with Path(os.environ["CHATRUN_BOUNDARY_OUTPUT"]).open("a", encoding="utf-8") as output:
        print(json.dumps(data), file=output)
