"""Opt-in R0.5 SQL attribution on the R0.4e synthetic HTTP workload."""

import asyncio
import json
import time
from collections import Counter
from dataclasses import replace

import pytest
import sqlalchemy as sa
from app.config import Settings
from conftest import auth, conversation, database_settings, formal_answer
from greenlet import getcurrent
from p0_stream_baseline import CHUNK, StreamingFixture, needs_redis, read_stream
from r04_fixtures import redis_container as redis_container
from test_chat_history import inspect_message, receipt
from test_file_upload_http import live_api


def call_path():
    # Async SQLAlchemy suspends the caller in the parent greenlet. Record only
    # application function names, never local variables, bind values or SQL text.
    parent = getcurrent().parent
    frame = parent.gr_frame if parent else None
    names = []
    while frame:
        if frame.f_globals.get("__name__", "").startswith("app."):
            names.append(frame.f_code.co_name)
        frame = frame.f_back
    return tuple(reversed(names))


def source(path):
    for name, group in (
        ("revalidate_chat_actor", "identity"),
        ("read_conversation_batch", "view"),
        ("boundary_matches", "boundary"),
        ("stream_conversation", "open"),
        ("authenticate", "auth"),
        ("submit_message", "submit"),
        ("reap_expired", "reap"),
        ("claim_run", "claim"),
        ("_cleanup", "cleanup"),
        ("_schedule", "scheduler"),
    ):
        if name in path:
            return group
    if path and path[0] in {
        "_poll",
        "_execute",
        "_run_agent",
        "_watch_cancellation",
        "read_stream",
    }:
        return "execution"
    return "unknown"


def breakdown(groups, paths, runs, readers):
    # One successful queue probe per fresh Run. All additional probes return
    # empty in this isolated single-worker fixture. No expired leases or retries.
    probes = paths["_poll>_database>claim_run>lock_next_conversation"]
    assert probes >= runs and not groups["unknown"]
    assert groups["auth"] == runs * (1 + readers)
    assert groups["open"] == runs * readers
    submit_identity = sum(
        n
        for path, n in paths.items()
        if "submit_message>" in path and path.endswith("revalidate_chat_actor")
    )
    empty = probes - runs
    result = {
        "submit": groups["submit"] + runs + submit_identity,
        "claim": groups["claim"] - empty,
        "execution": groups["execution"],
        "sse": sum(groups[k] for k in ("open", "view", "identity", "boundary"))
        + runs * readers
        - submit_identity,
        "background": empty + groups["reap"] + groups["cleanup"] + groups["scheduler"],
    }
    assert sum(result.values()) == groups.total()
    return result


@needs_redis
@pytest.mark.parametrize(
    "case,readers,chunks,batch",
    [
        ("historical", 2, 6, 80),
        ("fast-both", 2, 6, 80),
        ("fast-worker", 2, 6, 80),
        ("fast-sse", 2, 6, 80),
        ("default", 2, 6, 80),
        ("single", 1, 6, 80),
        ("four", 4, 6, 80),
        ("long", 2, 40, 80),
        ("long-fine", 2, 40, 1),
    ],
)
async def test_sql_attribution(tmp_path, redis_container, case, readers, chunks, batch):
    old = case == "historical"
    defaults = Settings()
    settings = replace(
        await database_settings(tmp_path),
        redis_url=redis_container[1],
        delta_chars=batch,
        redis_recheck_interval=0.05
        if old or case in {"fast-both", "fast-sse"}
        else defaults.redis_recheck_interval,
        worker_poll_interval=0.03
        if old or case in {"fast-both", "fast-worker"}
        else defaults.worker_poll_interval,
        schedule_scan_interval=3600 if old else defaults.schedule_scan_interval,
    )
    total = 10
    async with live_api(settings, model=StreamingFixture(chunks)) as (api, client):
        store = api.state.store
        rooms = [await conversation(client) for _ in range(total)]
        expected = CHUNK * chunks
        counts = Counter()

        def record(_conn, _cursor, _statement, _params, context, _many):
            path = call_path()
            write = bool(context.isinsert or context.isupdate or context.isdelete)
            counts[source(path), ">".join(path), write] += 1

        def report(window, start, bodies):
            groups = Counter()
            details = Counter()
            for (group, path, _), number in counts.items():
                groups[group] += number
                details[path] += number
            assert "" not in details
            row = dict(
                case=case,
                window=window,
                seconds=round(time.perf_counter() - start, 3),
                groups=groups,
                breakdown=breakdown(groups, details, total if window == "active" else 0, readers),
                paths=details,
                total=counts.total(),
                writes=sum(n for (_, _, write), n in counts.items() if write),
                batches=store.streams.statistics["body_batches_written"] - bodies,
            )
            print("AUDIT " + json.dumps(row, sort_keys=True), flush=True)
            counts.clear()

        receipts = []
        sa.event.listen(store.engine.sync_engine, "before_cursor_execute", record)
        try:
            if case in {"historical", "default"}:
                start = time.perf_counter()
                # Stay below the local HTTP server's five-second keep-alive.
                await asyncio.sleep(4)
                report("idle", start, 0)
            start = time.perf_counter()
            bodies = store.streams.statistics["body_batches_written"]
            async with asyncio.timeout(100):
                for room in rooms:
                    submitted = time.perf_counter()
                    mid = await receipt(client, room, "SSE delivery baseline", f"bench-{room}")
                    receipts.append((room, mid))
                    await asyncio.gather(
                        *(
                            read_stream(client, room, submitted, expected, True)
                            for _ in range(readers)
                        )
                    )
            report("active", start, bodies)
        finally:
            sa.event.remove(store.engine.sync_engine, "before_cursor_execute", record)

        for room, mid in receipts:
            rid = (await inspect_message(store, mid))["run_id"]
            history, _ = await store.read_events(auth(), rid, 0)
            assert not any(event["type"] == "message.delta" for event in history)
            assert (await formal_answer(client, room, rid, history))["content"] == expected
