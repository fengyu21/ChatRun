"""R0.4e delivery measurements. The three pre-cutover arms are in commit 072f3c2."""

import asyncio
import json
import os
import time
from collections import Counter
from contextlib import AsyncExitStack
from contextvars import ContextVar
from dataclasses import replace
from math import ceil

import pytest
import sqlalchemy as sa
from app.contracts import ModelDelta, ModelResponse
from app.db.schema import run_events, runs
from app.streaming import conversation_events
from app.worker import running_worker
from conftest import auth, conversation, database_settings, formal_answer, headers, parse_sse
from r04_fixtures import redis_container as redis_container
from test_chat_history import inspect_message, receipt
from test_file_upload_http import live_api

RUNS, READERS = 10, 2
CHUNK = "x" * 40
START_DELAY, CHUNK_DELAY = 0.15, 0.04
needs_redis = pytest.mark.skipif(
    os.getenv("P04_REDIS_ACCEPTANCE") != "1", reason="Requires isolated Redis"
)


class StreamingFixture:
    def __init__(self, chunks):
        self.chunks = chunks

    async def stream(self, _request):
        await asyncio.sleep(START_DELAY)
        for index in range(self.chunks):
            if index:
                await asyncio.sleep(CHUNK_DELAY)
            yield ModelDelta(text=CHUNK)
        yield ModelResponse(text=CHUNK * self.chunks)


async def read_stream(client, room, submitted, expected, realtime):
    first = finished = None
    visible = ""
    async with client.stream(
        "GET", f"/conversations/{room}/stream?stream_version=2", headers=headers()
    ) as response:
        assert response.status_code == 200
        async for line in response.aiter_lines():
            if not line.startswith("data: "):
                continue
            (event,) = parse_sse(line)
            elapsed = (time.perf_counter() - submitted) * 1000
            if event["type"] == "message.delta":
                assert "pg_seq" not in event
                visible += event["data"]["text"]
            if event["type"] == "conversation.snapshot" and (base := event["data"]["baseline"]):
                if not event["data"].get("status_only"):
                    visible = base["text"]
            if first is None and visible:
                first = elapsed
            if event["type"] == "run.finished":
                assert event["data"]["state"] == "succeeded" and finished is None
                finished = elapsed
            elif event["type"] == "conversation.snapshot" and event["data"]["latest_message_id"]:
                # A fast formal commit may cross the opening snapshot.
                finished = finished if finished is not None else elapsed
    assert expected.startswith(visible) and finished is not None
    if realtime:
        assert first is not None
    else:
        assert first is None
    return finished if first is None else first, finished


def p95(samples):
    return round(sorted(samples)[ceil(0.95 * len(samples)) - 1], 2)


@pytest.mark.parametrize(
    "mode,recheck,chunks,concurrent",
    [
        pytest.param("redis", 0.05, 6, 1, id="redis-50ms", marks=needs_redis),
        pytest.param("redis", 5.0, 6, 1, id="redis-default", marks=needs_redis),
        pytest.param("redis", 5.0, 40, 3, id="redis-long-concurrent", marks=needs_redis),
        pytest.param("formal", 5.0, 6, 1, id="formal-no-redis"),
    ],
)
async def test_cutover_delivery_baseline(
    tmp_path, monkeypatch, request, mode, recheck, chunks, concurrent
):
    realtime = mode == "redis"
    url = request.getfixturevalue("redis_container")[1] if realtime else ""
    settings = replace(
        await database_settings(tmp_path),
        schedule_scan_interval=3600,
        redis_url=url,
        redis_recheck_interval=recheck,
    )
    expected = CHUNK * chunks
    async with AsyncExitStack() as stack:
        api, client = await stack.enter_async_context(
            live_api(settings, model=StreamingFixture(chunks))
        )
        store = api.state.store
        for _ in range(concurrent - 1):
            await stack.enter_async_context(
                running_worker(store, settings, model=StreamingFixture(chunks))
            )
        rooms = [await conversation(client) for _ in range(RUNS)]
        sql = Counter()
        sse_read = ContextVar("benchmark_sse_read", default=None)
        queue = store.engine.sync_engine.pool._pool
        get = queue.get
        queue_wait = []

        def measured_get(*args, **kwargs):
            started = time.perf_counter()
            try:
                return get(*args, **kwargs)
            finally:
                queue_wait.append((time.perf_counter() - started) * 1000)

        def count_sql(_conn, _cursor, statement, _parameters, context, _many):
            sql["application"] += 1
            if origin := sse_read.get():
                sql[f"{origin}_sql"] += 1
            sql["writes"] += bool(context.isinsert or context.isupdate or context.isdelete)
            sql["output_markers"] += statement.lstrip().startswith(
                "UPDATE steps SET first_output_at"
            )
            sql["event_inserts"] += statement.lstrip().startswith("INSERT INTO run_events")

        def measure_read(function, origin):
            async def measured(*args, **kwargs):
                sql[f"{origin}_calls"] += 1
                scope = sse_read.set(origin)
                try:
                    return await function(*args, **kwargs)
                finally:
                    sse_read.reset(scope)

            return measured

        async def sample(room):
            started = time.perf_counter()
            mid = await receipt(client, room, "SSE delivery baseline", f"bench-{room}")
            return (
                room,
                mid,
                await asyncio.gather(
                    *(
                        read_stream(client, room, started, expected, realtime)
                        for _ in range(READERS)
                    )
                ),
            )

        async with store.engine.connect() as db:
            start_lsn = await db.scalar(sa.text("SELECT pg_current_wal_insert_lsn()::text"))
        if realtime:
            memory_before = (await store.streams.client.info("memory"))["used_memory"]
        samples = []
        before = time.perf_counter()
        sa.event.listen(store.engine.sync_engine, "before_cursor_execute", count_sql)
        try:
            with monkeypatch.context() as timed:
                timed.setattr(queue, "get", measured_get)
                calibration = measure_read(conversation_events.read_conversation_batch, "sse_view")
                timed.setattr(conversation_events, "read_conversation_batch", calibration)
                boundary = measure_read(conversation_events.boundary_matches, "sse_boundary")
                timed.setattr(conversation_events, "boundary_matches", boundary)
                identity = measure_read(store.revalidate_chat_actor, "sse_identity")
                timed.setattr(store, "revalidate_chat_actor", identity)
                async with asyncio.timeout(100):
                    for i in range(0, RUNS, concurrent):
                        samples.extend(
                            await asyncio.gather(
                                *(sample(room) for room in rooms[i : i + concurrent])
                            )
                        )
        finally:
            sa.event.remove(store.engine.sync_engine, "before_cursor_execute", count_sql)
        elapsed = time.perf_counter() - before
        async with store.engine.connect() as db:
            wal = await db.scalar(
                sa.text(
                    "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), "
                    "CAST(CAST(:lsn AS text) AS pg_lsn))"
                ),
                {"lsn": start_lsn},
            )
            kind = run_events.c.payload["type"].astext
            counts = dict(
                (
                    await db.execute(
                        sa.select(kind, sa.func.count())
                        .join(runs, runs.c.id == run_events.c.run_id)
                        .where(runs.c.conversation_id.in_(rooms))
                        .group_by(kind)
                    )
                )
                .tuples()
                .all()
            )
        assert counts["run.finished"] == RUNS and counts.get("message.delta", 0) == 0
        for room, mid, _latencies in samples:
            run_id = (await inspect_message(store, mid))["run_id"]
            history, _ = await store.read_events(auth(), run_id, 0)
            assert (await formal_answer(client, room, run_id, history))["content"] == expected
        redis = None
        if realtime:
            info = await store.streams.client.info("memory")
            clients = await store.streams.client.info("clients")
            redis = dict(
                before_bytes=memory_before,
                after_bytes=info["used_memory"],
                peak_bytes=info["used_memory_peak"],
                connections=clients["connected_clients"],
                blocked=clients["blocked_clients"],
                counters=dict(store.streams.statistics),
            )
            assert redis["counters"]["body_batches_written"] > 0
        timings = [pair for _, _, pairs in samples for pair in pairs]
        print(
            json.dumps(
                dict(
                    mode=mode,
                    pg_calibration_seconds=recheck,
                    chunks=chunks,
                    chars_per_chunk=len(CHUNK),
                    runs=RUNS,
                    readers_per_run=READERS,
                    submitted_together=concurrent,
                    sql=dict(sql),
                    wal_bytes=int(wal),
                    event_rows=sum(counts.values()),
                    delta_rows=0,
                    delivered=len(timings),
                    failures=RUNS * READERS - len(timings),
                    first_p95_ms=p95([f for f, _ in timings]),
                    terminal_p95_ms=p95([t for _, t in timings]),
                    queue_get_p95_ms=p95(queue_wait),
                    queue_get_max_ms=round(max(queue_wait), 2),
                    redis=redis,
                    seconds=round(elapsed, 2),
                ),
                sort_keys=True,
            )
        )
