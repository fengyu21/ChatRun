"""Opt-in single-worker benchmark. Run separately with PYTHON_DOTENV_DISABLED=1."""

import asyncio
import json
import math
import os
import platform
import subprocess
from statistics import median
from time import perf_counter_ns

import pytest
import sqlalchemy as sa
from app.config import Settings
from app.contracts import ModelResponse
from app.db.schema import runs
from app.worker import running_worker
from conftest import ROOT, StubModel, conversation, queue_chat, running_app

ENABLED = os.getenv("CHATRUN_WORKER_BENCH") == "1"
pytestmark = pytest.mark.skipif(not ENABLED, reason="set CHATRUN_WORKER_BENCH=1")
# Fail before conftest's session fixture can load dotenv or select an existing DB.
if ENABLED and (os.getenv("PYTHON_DOTENV_DISABLED") != "1" or os.getenv("TEST_DATABASE_URL")):
    raise pytest.UsageError("Set PYTHON_DOTENV_DISABLED=1 and unset TEST_DATABASE_URL")

SIZE = 12
WAIT_MS = 350
ORDERS = ((1, 2, 4), (2, 4, 1), (4, 1, 2))
METRICS = {
    "latency_ms": "Batch start before running_worker to successful succeed_run return",
    "queue_ms": "Batch start to claim_run return, including worker startup and PG claim",
    "model_ms": "Observed elapsed time around asyncio.sleep, including scheduling delay",
    "commit_ms": "Entire Store.succeed_run including checks, SQL and commit, not SQL COMMIT alone",
    "residual_ms": "Latency less queue, model and commit (setup, streaming and orchestration)",
}


class TimedModel(StubModel):
    def __init__(self):
        self.active = self.peak = 0
        self.windows = {}

    async def complete(self, request):
        marker = request.messages[-1].content
        assert marker not in self.windows
        self.windows[marker] = None
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            before = perf_counter_ns()
            # Windows event-loop timers can fire one clock tick early.
            deadline = before + WAIT_MS * 1_000_000
            while (remaining := deadline - perf_counter_ns()) > 0:  # noqa: ASYNC110
                await asyncio.sleep(remaining / 1e9)
            self.windows[marker] = (before, perf_counter_ns())
            return ModelResponse(text="done")
        finally:
            self.active -= 1


def sample(index, start, claimed, model, commit):
    entered, returned = model
    saving, done = commit
    assert start <= claimed <= entered < returned <= saving < done
    assert returned - entered >= WAIT_MS * 1_000_000
    return {
        "index": index,
        "latency_ms": (done - start) / 1e6,
        "queue_ms": (claimed - start) / 1e6,
        "model_ms": (returned - entered) / 1e6,
        "commit_ms": (done - saving) / 1e6,
        "residual_ms": (entered - claimed + saving - returned) / 1e6,
    }


async def batch(path, number, slots, patch):
    model = TimedModel()
    async with running_app(path, embedded_worker=False, model=model) as (api, client):
        store = api.state.store
        rooms = [await conversation(client) for _ in range(SIZE)]
        assert len(set(rooms)) == SIZE
        markers = [f"sample-{i:02}" for i in range(SIZE)]
        ids = [await queue_chat(store, rooms[i], marker) for i, marker in enumerate(markers)]
        assert len(set(ids)) == SIZE
        claims, commits = {}, {}
        finished = asyncio.Event()
        claim_run, succeed_run = store.claim_run, store.succeed_run

        async def claim(*args, **kwargs):
            row = await claim_run(*args, **kwargs)
            if row is not None:
                assert row["id"] not in claims
                claims[row["id"]] = perf_counter_ns()
            return row

        async def succeed(run, *args, **kwargs):
            before = perf_counter_ns()
            result = await succeed_run(run, *args, **kwargs)
            commits[run["id"]] = (before, perf_counter_ns())
            if len(commits) == SIZE:
                finished.set()
            return result

        patch.setattr(store, "claim_run", claim)
        patch.setattr(store, "succeed_run", succeed)
        settings = Settings(worker_concurrency=slots, worker_poll_interval=0.03)
        start = perf_counter_ns()
        async with running_worker(store, settings, model=model):
            async with asyncio.timeout(40):
                await finished.wait()

        async with store.engine.connect() as db:
            states = dict((await db.execute(sa.select(runs.c.id, runs.c.state))).all())
        assert states == dict.fromkeys(ids, "succeeded")
        assert set(claims) == set(commits) == set(ids)
        assert set(model.windows) == set(markers)
        assert model.peak == slots
        samples = [
            sample(i, start, claims[rid], model.windows[markers[i]], commits[rid])
            for i, rid in enumerate(ids)
        ]
        elapsed = max(row["latency_ms"] for row in samples)
        rate = SIZE * 1000 / elapsed
        print(f"BENCH round={number} slots={slots} peak={model.peak} runs/s={rate:.3f}")
        return dict(
            round=number,
            slots=slots,
            peak=model.peak,
            elapsed_ms=elapsed,
            runs_per_second=rate,
            samples=samples,
        )


def summarize(batches, slots):
    group = [b for b in batches if b["slots"] == slots]
    rows = [row for b in group for row in b["samples"]]
    assert len(rows) == SIZE * len(ORDERS)
    summary = {
        "count": len(rows),
        "median_runs_per_second": median(b["runs_per_second"] for b in group),
    }
    for metric in METRICS:
        values = sorted(row[metric] for row in rows)
        summary[metric] = {"median": median(values), "p95": values[math.ceil(0.95 * len(rows)) - 1]}
    return summary


@pytest.fixture
def revision():
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


async def test_worker_benchmark(tmp_path, monkeypatch, revision):
    batches = []
    for number, order in enumerate(ORDERS, 1):
        for slots in order:
            with monkeypatch.context() as patch:
                batches.append(await batch(tmp_path / f"{number}-{slots}", number, slots, patch))
    report = {
        "revision": revision,
        "python": platform.python_version(),
        "os": platform.system(),
        "database": "postgres:17-alpine tmpfs, fresh schema per batch",
        "workload": "One local worker, prequeued independent chats, no tools or Redis",
        "runs_per_batch": SIZE,
        "mock_sleep_ms": WAIT_MS,
        "metrics": METRICS,
        "throughput": "Runs per batch divided by max latency in seconds, median across rounds",
        "p95": "Nearest rank over pooled individual runs per slot setting",
        "summary": {slots: summarize(batches, slots) for slots in ORDERS[0]},
        "batches": batches,
    }
    target = ROOT / ".tmp" / "worker-benchmark.json"
    target.parent.mkdir(exist_ok=True)
    staging = target.with_suffix(".json.part")
    staging.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    staging.replace(target)
