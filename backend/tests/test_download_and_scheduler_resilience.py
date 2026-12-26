"""R1.7 Phase C hardening tests (C1, C2, C3-B, C4)."""

import asyncio
import importlib.util
import logging
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import sqlalchemy as sa
from app.config import Settings
from app.db import quota
from app.db.authorization_audit import write_best_effort_events
from app.db.schema import (
    authorization_audit,
    file_objects,
    files,
    memberships,
    run_events,
    runs,
    schedules,
)
from app.scheduler import serve as serve_scheduler
from app.service import SCHEDULE_SCAN_BATCH_SIZE, SCHEDULER_LOCK_CLASS, RunService
from app.workspace.objects import S3Config, Unknown
from botocore.exceptions import ClientError, EndpointConnectionError
from conftest import (
    ROOT,
    auth,
    conversation,
    database_settings,
    headers,
    queue_chat,
    running_app,
)
from report_fixture import selected_key
from sqlalchemy.ext.asyncio import create_async_engine
from test_file_upload_http import live_api, paper, pdf_upload
from test_schedule_lifecycle import FixtureModel, artifact
from test_schedules import FRIDAY, Clock
from test_schedules import create as create_schedule

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _load_start_demo():
    spec = importlib.util.spec_from_file_location(
        "start_demo_mod", ROOT / "scripts" / "start_demo.py"
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _http_scope(path: str, req_headers: dict[str, str], *, method: str = "GET") -> dict:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": "",
        "headers": [
            (k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in req_headers.items()
        ],
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8000),
        "extensions": {"http.response.pathsend": {}},
    }


async def _raw_asgi_request(app, path: str, req_headers: dict[str, str], *, send_hook=None):
    messages: list[dict] = []
    done = asyncio.Event()

    async def receive():
        await done.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)
        if send_hook is not None:
            await send_hook(message)
        if message["type"] == "http.response.body" and not message.get("more_body", False):
            done.set()

    try:
        await app(_http_scope(path, req_headers), receive, send)
    finally:
        done.set()
    return messages


def _status_and_body(messages: list[dict]) -> tuple[int, dict[str, str], bytes]:
    start = next(m for m in messages if m["type"] == "http.response.start")
    hdrs = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in start.get("headers", [])}
    body = b"".join(m.get("body", b"") for m in messages if m["type"] == "http.response.body")
    return start["status"], hdrs, body


def _temp_entries(root: Path) -> list[Path]:
    if not root.exists():
        return []
    return list(root.iterdir())


# ---------------------------------------------------------------------------
# C1: Download delivery slots, S3 slot release, response-boundary hardening
# ---------------------------------------------------------------------------


async def test_c1_slow_delivery_releases_download_slots_for_fifth_request(tmp_path):
    async with running_app(
        tmp_path,
        download_slots=4,
        download_delivery_slots=8,
        download_delivery_timeout=10.0,
        embedded_worker=False,
    ) as (api, client):
        settings = api.state.settings
        data = paper("c1-slow-delivery-test")
        uploaded = await pdf_upload(client, data)
        assert uploaded.status_code == 201
        file_id = uploaded.json()["id"]

        started_count = 0
        all_four_started = asyncio.Event()
        release = asyncio.Event()

        async def slow_send(message):
            nonlocal started_count
            if message["type"] == "http.response.start":
                started_count += 1
                if started_count == 4:
                    all_four_started.set()
                await release.wait()

        slow_tasks = [
            asyncio.create_task(
                _raw_asgi_request(
                    api,
                    f"/files/{file_id}/content",
                    headers(),
                    send_hook=slow_send,
                )
            )
            for _ in range(4)
        ]
        try:
            await asyncio.wait_for(all_four_started.wait(), 5)
            # All 4 slow clients are blocked in ASGI send(), after S3 download finished.
            # S3 download_slots (4) must already be released, so a 5th request succeeds promptly.
            fifth = await asyncio.wait_for(
                client.get(f"/files/{file_id}/content", headers=headers()), 3
            )
            assert fifth.status_code == 200
            assert fifth.content == data
            assert fifth.headers["cache-control"] == "private, no-store"
            assert fifth.headers["x-content-type-options"] == "nosniff"
            assert "etag" in fifth.headers
        finally:
            release.set()
        results = await asyncio.gather(*slow_tasks)
        for messages in results:
            status, _, body = _status_and_body(messages)
            assert status == 200
            assert body == data
        assert _temp_entries(settings.file_root) == []


async def test_c1_delivery_slot_timeout_returns_503_before_audit_tempdir_and_s3(
    tmp_path, monkeypatch
):
    async with running_app(
        tmp_path,
        download_slots=4,
        download_delivery_slots=1,
        download_delivery_wait=0.08,
        download_delivery_timeout=10.0,
        embedded_worker=False,
    ) as (api, client):
        settings = api.state.settings
        data = paper("c1-delivery-slot-wait")
        uploaded = await pdf_upload(client, data)
        assert uploaded.status_code == 201
        file_id = uploaded.json()["id"]
        # Grant read access to user-a2 so an allowed download writes an authorization_audit row.
        grant = await client.put(
            f"/files/{file_id}/grants",
            json={"kind": "member", "recipient_user_id": "user-a2"},
            headers=headers("user-a"),
        )
        assert grant.status_code == 204, grant.text

        ws = api.state.store.workspace
        s3_gets = 0
        orig_stream = ws.objects.stream

        @asynccontextmanager
        async def counting_stream(key):
            nonlocal s3_gets
            s3_gets += 1
            async with orig_stream(key) as chunks:
                yield chunks

        monkeypatch.setattr(ws.objects, "stream", counting_stream)

        held = asyncio.Event()
        release = asyncio.Event()

        async def hold_in_send(message):
            if message["type"] == "http.response.start":
                held.set()
                await release.wait()

        holder = asyncio.create_task(
            _raw_asgi_request(
                api, f"/files/{file_id}/content", headers("user-a"), send_hook=hold_in_send
            )
        )
        try:
            await asyncio.wait_for(held.wait(), 5)
            temp_before = list(_temp_entries(settings.file_root))
            assert len(temp_before) == 1
            assert s3_gets == 1

            # Second request (user-a2) times out waiting for the single HTTP delivery slot.
            rejected = await client.get(f"/files/{file_id}/content", headers=headers("user-a2"))
            assert rejected.status_code == 503
            assert rejected.json()["code"] == "file_storage_unavailable"
            assert s3_gets == 1
            assert list(_temp_entries(settings.file_root)) == temp_before

            # No 'allowed' download audit event was recorded for the rejected request.
            async with api.state.store.engine.connect() as db:
                allowed_count = await db.scalar(
                    sa.select(sa.func.count())
                    .select_from(authorization_audit)
                    .where(
                        authorization_audit.c.action == "download",
                        authorization_audit.c.result == "allowed",
                        authorization_audit.c.user_id == "user-a2",
                    )
                )
                assert allowed_count == 0

            # tool_copy must NOT be blocked by HTTP delivery_slots.
            row = await ws.download(auth("user-a"), file_id)
            async with ws.pdf.tool_copy(row, lease=None) as tool_path:
                assert tool_path.read_bytes() == data
            assert s3_gets == 2
        finally:
            release.set()

        status, _, body = _status_and_body(await holder)
        assert status == 200 and body == data
        assert _temp_entries(settings.file_root) == []

        # After holder releases the slot, user-a2 downloads cleanly and writes 1 allowed audit row.
        ok = await client.get(f"/files/{file_id}/content", headers=headers("user-a2"))
        assert ok.status_code == 200 and ok.content == data
        async with api.state.store.engine.connect() as db:
            allowed_count = await db.scalar(
                sa.select(sa.func.count())
                .select_from(authorization_audit)
                .where(
                    authorization_audit.c.action == "download",
                    authorization_audit.c.result == "allowed",
                    authorization_audit.c.user_id == "user-a2",
                )
            )
            assert allowed_count == 1


async def test_c1_send_timeout_cancel_and_cleanup_error_boundaries(tmp_path, monkeypatch):
    async with running_app(
        tmp_path,
        download_slots=1,
        download_delivery_slots=1,
        download_delivery_wait=0.2,
        download_delivery_timeout=0.08,
        download_timeout=0.08,
        embedded_worker=False,
    ) as (api, client):
        settings = api.state.settings
        data = paper("c1-boundary-" + "x" * 200)
        uploaded = await pdf_upload(client, data)
        assert uploaded.status_code == 201
        file_id = uploaded.json()["id"]

        # 1. Timeout AFTER http.response.start: no second start, no forged complete body tail,
        # temp dir cleaned, slot released.
        async def hang_after_start(message):
            if message["type"] == "http.response.start":
                await asyncio.sleep(5)

        msgs = await _raw_asgi_request(
            api, f"/files/{file_id}/content", headers(), send_hook=hang_after_start
        )
        starts = [m for m in msgs if m["type"] == "http.response.start"]
        bodies = [m for m in msgs if m["type"] == "http.response.body"]
        assert len(starts) == 1
        assert starts[0]["status"] == 200
        assert not any(not b.get("more_body", False) for b in bodies)
        assert _temp_entries(settings.file_root) == []

        # Slot must be reusable immediately.
        ok = await client.get(f"/files/{file_id}/content", headers=headers())
        assert ok.status_code == 200 and ok.content == data

        # 1b. Timeout BEFORE http.response.start maps to standard JSON 503 and releases slot.
        orig_file_response_call = None
        from fastapi.responses import FileResponse as _FR

        orig_file_response_call = _FR.__call__

        async def stall_before_start(self, scope, receive, send):
            await asyncio.sleep(5)

        monkeypatch.setattr(_FR, "__call__", stall_before_start)
        before_start_timeout = await client.get(f"/files/{file_id}/content", headers=headers())
        assert before_start_timeout.status_code == 503
        assert before_start_timeout.json()["code"] == "file_storage_unavailable"
        assert _temp_entries(settings.file_root) == []
        monkeypatch.setattr(_FR, "__call__", orig_file_response_call)

        # 2. External asyncio.CancelledError must NOT be swallowed; temp dir & slot cleaned.
        entered = asyncio.Event()

        async def block_until_cancelled(message):
            if message["type"] == "http.response.start":
                entered.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(
            _raw_asgi_request(
                api, f"/files/{file_id}/content", headers(), send_hook=block_until_cancelled
            )
        )
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert _temp_entries(settings.file_root) == []

        ok2 = await client.get(f"/files/{file_id}/content", headers=headers())
        assert ok2.status_code == 200 and ok2.content == data

        # 3. Bounded wait on download_slots: exhausting download_slots returns 503 after
        # download_timeout and releases delivery slot.
        ws = api.state.store.workspace
        await ws.pdf.download_slots.acquire()
        try:
            timed_out = await client.get(f"/files/{file_id}/content", headers=headers())
            assert timed_out.status_code == 503
            assert timed_out.json()["code"] == "file_storage_unavailable"
        finally:
            ws.pdf.download_slots.release()
        assert _temp_entries(settings.file_root) == []

        # 4. Cleanup OSError after response started still releases delivery slot cleanly.
        orig_local_copy = ws.pdf.local_copy

        @asynccontextmanager
        async def failing_cleanup_copy(row):
            async with orig_local_copy(row) as path:
                yield path
                raise OSError("simulated temp cleanup failure")

        monkeypatch.setattr(ws.pdf, "local_copy", failing_cleanup_copy)
        after_cleanup_err = await _raw_asgi_request(api, f"/files/{file_id}/content", headers())
        status, _, body = _status_and_body(after_cleanup_err)
        assert status == 200 and body == data
        monkeypatch.setattr(ws.pdf, "local_copy", orig_local_copy)

        ok3 = await client.get(f"/files/{file_id}/content", headers=headers())
        assert ok3.status_code == 200 and ok3.content == data


async def test_c1_real_uvicorn_range_etag_headers_and_disconnect(tmp_path):
    settings = replace(
        await database_settings(tmp_path),
        download_delivery_slots=1,
        download_delivery_wait=0.5,
        download_delivery_timeout=5.0,
    )
    async with live_api(settings, embedded_worker=False) as (api, client):
        data = paper(*[f"Page {i} " + ("content " * 40) for i in range(1, 20)])
        uploaded = await pdf_upload(client, data)
        assert uploaded.status_code == 201
        file_id = uploaded.json()["id"]
        url = f"/files/{file_id}/content"

        full = await client.get(url, headers=headers())
        assert full.status_code == 200
        assert full.content == data
        assert full.headers["cache-control"] == "private, no-store"
        assert full.headers["x-content-type-options"] == "nosniff"
        etag = full.headers["etag"]
        assert etag.startswith('"') and etag.endswith('"')

        partial = await client.get(url, headers=headers() | {"Range": "bytes=0-31"})
        assert partial.status_code == 206
        assert partial.content == data[:32]
        assert partial.headers["content-range"] == f"bytes 0-31/{len(data)}"
        assert partial.headers["etag"] == etag

        unsatisfiable = await client.get(
            url, headers=headers() | {"Range": f"bytes={len(data) + 10}-"}
        )
        assert unsatisfiable.status_code == 416

        # Real TCP disconnect mid-stream over Uvicorn releases delivery slot and temp dir.
        async with client.stream("GET", url, headers=headers()) as response:
            assert response.status_code == 200
            async for chunk in response.aiter_bytes(chunk_size=16):
                assert chunk
                break

        async with asyncio.timeout(5):
            while True:
                if not _temp_entries(settings.file_root):
                    break
                await asyncio.sleep(0.02)
        recovered = await client.get(url, headers=headers())
        assert recovered.status_code == 200 and recovered.content == data


# ---------------------------------------------------------------------------
# C2: Dedicated NullPool AUTOCOMMIT lock connection + orthogonal namespaces
# ---------------------------------------------------------------------------


async def test_c2_lock_connection_is_autocommit_and_pool_size_one_no_deadlock(
    tmp_path, monkeypatch
):
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=3600)
    clock = Clock()
    async with live_api(settings, clock=clock, embedded_worker=False) as (api, client):
        conv = await conversation(client)
        plan = (await create_schedule(client, conv, instruction="Pool size 1 check")).json()
        clock.now = FRIDAY

        # Shrink business pool to 1 connection (pool_size=1, max_overflow=0) to prove
        # the scheduler lock connection is completely isolated and cannot self-deadlock.
        store = api.state.store
        await store.engine.dispose()
        store.engine = create_async_engine(
            store.engine.url,
            pool_pre_ping=True,
            pool_size=1,
            max_overflow=0,
            pool_timeout=2,
            connect_args={
                "timeout": 5,
                "command_timeout": 5,
                "server_settings": {
                    "search_path": store.schema,
                    "chatrun.quota_bytes": str(settings.file_quota_bytes),
                },
            },
        )

        service = RunService(store, settings, clock=clock)
        observed = {}
        orig_scan = service.scan_due

        async def inspect_during_scan():
            lock_conn = service._lock_conn
            assert lock_conn is not None
            lock_pid = await lock_conn.scalar(sa.select(sa.func.pg_backend_pid()))
            async with store.engine.connect() as biz_db:
                biz_pid = await biz_db.scalar(sa.select(sa.func.pg_backend_pid()))
                lock_state = await biz_db.scalar(
                    sa.text("SELECT state FROM pg_stat_activity WHERE pid = :pid"),
                    {"pid": lock_pid},
                )
                lock_row = (
                    (
                        await biz_db.execute(
                            sa.text(
                                "SELECT objsubid, classid, granted FROM pg_locks "
                                "WHERE locktype = 'advisory' AND pid = :pid"
                            ),
                            {"pid": lock_pid},
                        )
                    )
                    .mappings()
                    .one()
                )
            observed["lock_pid"] = lock_pid
            observed["biz_pid"] = biz_pid
            observed["lock_state"] = lock_state
            observed["lock_row"] = dict(lock_row)
            return await orig_scan()

        monkeypatch.setattr(service, "scan_due", inspect_during_scan)
        try:
            await service._run_locked_scan()
            # Connection should remain open and reusable after clean unlock.
            assert service._lock_conn is not None
            first_conn = service._lock_conn
            await service._run_locked_scan()
            assert service._lock_conn is first_conn
        finally:
            await service.stop()

        assert observed["lock_pid"] != observed["biz_pid"]
        assert observed["lock_state"] == "idle"
        assert observed["lock_row"]["objsubid"] == 2
        assert observed["lock_row"]["classid"] == SCHEDULER_LOCK_CLASS
        assert observed["lock_row"]["granted"] is True

        # Verify due schedule was claimed cleanly even with pool_size=1.
        async with store.engine.connect() as db:
            run_count = await db.scalar(
                sa.select(sa.func.count()).select_from(runs).where(runs.c.schedule_id == plan["id"])
            )
            assert run_count == 1

        # Verify Store.advisory_lock uses 1-arg bigint namespace (objsubid == 1).
        async with store.transaction() as db:
            await store.advisory_lock(db, "schedule_create:t:u:k")
            pid = await db.scalar(sa.select(sa.func.pg_backend_pid()))
            lock_types = (
                (
                    await db.execute(
                        sa.text(
                            "SELECT objsubid FROM pg_locks "
                            "WHERE locktype = 'advisory' AND pid = :pid"
                        ),
                        {"pid": pid},
                    )
                )
                .scalars()
                .all()
            )
            assert lock_types == [1]


async def test_c2_unknown_acquire_unlock_failure_and_cancel_discard_connection(
    tmp_path, monkeypatch
):
    async with running_app(
        tmp_path,
        schedule_scan_interval=3600,
        worker_db_timeout=2.0,
        enable_scheduler=False,
        embedded_worker=False,
    ) as (api, _):
        store = api.state.store
        service = RunService(store, api.state.settings)

        async def independent_can_acquire() -> bool:
            # Use a fresh connection on the business engine (distinct PG backend PID)
            # to verify the scheduler lock is truly released at PostgreSQL level.
            async with store.engine.connect() as conn:
                auto = await conn.execution_options(isolation_level="AUTOCOMMIT")
                got = bool(
                    await auto.scalar(
                        sa.select(
                            sa.func.pg_try_advisory_lock(
                                sa.cast(SCHEDULER_LOCK_CLASS, sa.Integer),
                                sa.func.hashtext(store.schema),
                            )
                        )
                    )
                )
                if got:
                    await auto.scalar(
                        sa.select(
                            sa.func.pg_advisory_unlock(
                                sa.cast(SCHEDULER_LOCK_CLASS, sa.Integer),
                                sa.func.hashtext(store.schema),
                            )
                        )
                    )
                return got

        try:
            # Case 1: Acquire actually succeeds on PG, then reply is lost (TimeoutError).
            orig_acquire = service._acquire_scheduler_lock

            async def lost_acquire(conn):
                assert await orig_acquire(conn) is True
                raise TimeoutError("simulated lost acquire reply")

            monkeypatch.setattr(service, "_acquire_scheduler_lock", lost_acquire)
            with pytest.raises(TimeoutError):
                await service._run_locked_scan()
            assert service._lock_conn is None
            assert await independent_can_acquire() is True
            monkeypatch.setattr(service, "_acquire_scheduler_lock", orig_acquire)

            # Case 2: Unlock returns False -> physical connection must be discarded.
            orig_unlock = service._unlock_scheduler_lock
            monkeypatch.setattr(service, "_unlock_scheduler_lock", AsyncMock(return_value=False))
            await service._run_locked_scan()
            assert service._lock_conn is None
            assert await independent_can_acquire() is True
            monkeypatch.setattr(service, "_unlock_scheduler_lock", orig_unlock)

            # Case 3: Cancel during scan_due -> CancelledError propagates, connection discarded,
            # lock immediately released for independent session.
            in_scan = asyncio.Event()

            async def slow_scan():
                in_scan.set()
                await asyncio.Event().wait()

            orig_scan = service.scan_due
            monkeypatch.setattr(service, "scan_due", slow_scan)
            task = asyncio.create_task(service._run_locked_scan())
            await asyncio.wait_for(in_scan.wait(), 5)
            assert await independent_can_acquire() is False
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert service._lock_conn is None
            assert await independent_can_acquire() is True
            monkeypatch.setattr(service, "scan_due", orig_scan)

            # Case 4: Cancel during unlock -> CancelledError propagates, connection discarded,
            # lock immediately released for independent session.
            in_unlock = asyncio.Event()

            async def slow_unlock(_conn):
                in_unlock.set()
                await asyncio.Event().wait()

            monkeypatch.setattr(service, "_unlock_scheduler_lock", slow_unlock)
            task2 = asyncio.create_task(service._run_locked_scan())
            await asyncio.wait_for(in_unlock.wait(), 5)
            task2.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task2
            assert service._lock_conn is None
            assert await independent_can_acquire() is True
        finally:
            await service.stop()


async def test_c2_production_scan_uses_db_time_and_does_not_write_on_idle(tmp_path):
    async with running_app(tmp_path, embedded_worker=False, enable_scheduler=False) as (api, _):
        store = api.state.store
        statements = []

        def observe(conn, cursor, sql, parameters, context, many):
            statements.append(sql.lower())

        engine = store.engine.sync_engine
        sa.event.listen(engine, "before_cursor_execute", observe)
        try:
            assert await api.state.service.scan_due() == []
        finally:
            sa.event.remove(engine, "before_cursor_execute", observe)
        cursor_sql = [sql for sql in statements if "schedule_scan_cursor" in sql]
        assert len(cursor_sql) == 1 and "clock_timestamp()" in cursor_sql[0]


async def test_c2_concurrent_scanners_fault_injection_and_full_batch_pagination(
    tmp_path, monkeypatch
):
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=3600)
    clock = Clock()
    async with live_api(settings, clock=clock, embedded_worker=False) as (api, client):
        conv = await conversation(client)
        plan = (await create_schedule(client, conv, instruction="Concurrent claim")).json()
        clock.now = FRIDAY

        # Fault injection: two scanners bypass advisory lock and race on the same due schedule.
        s1 = RunService(api.state.store, settings, clock=clock)
        s2 = RunService(api.state.store, settings, clock=clock)
        r1, r2 = await asyncio.gather(s1.scan_due(), s2.scan_due())
        claimed = r1 + r2
        assert len(claimed) == 1
        async with api.state.store.engine.connect() as db:
            run_count = await db.scalar(
                sa.select(sa.func.count()).select_from(runs).where(runs.c.schedule_id == plan["id"])
            )
            assert run_count == 1
            next_run = await db.scalar(
                sa.select(schedules.c.next_run_at).where(schedules.c.id == plan["id"])
            )
            assert next_run == FRIDAY + timedelta(days=7)

        # Full batch of failing schedules must not starve schedule #33 on the next scan.
        failing_ids = set()
        for i in range(SCHEDULE_SCAN_BATCH_SIZE):
            p = (
                await create_schedule(
                    client,
                    conv,
                    key=f"fail-batch-{i}",
                    instruction=f"Fail batch {i}",
                )
            ).json()
            failing_ids.add(p["id"])
        tail_plan = (
            await create_schedule(client, conv, key="tail-plan", instruction="Tail plan")
        ).json()
        due_time = clock.now - timedelta(minutes=1)
        async with api.state.store.transaction() as db:
            await db.execute(
                schedules.update()
                .where(schedules.c.id.in_(failing_ids))
                .values(next_run_at=due_time - timedelta(seconds=10))
            )
            await db.execute(
                schedules.update()
                .where(schedules.c.id == tail_plan["id"])
                .values(next_run_at=due_time)
            )

        scanner = RunService(api.state.store, settings, clock=clock)
        orig_claim = scanner.schedules.claim_due

        async def fail_first_batch(schedule_id, now):
            if schedule_id in failing_ids:
                raise RuntimeError("injected schedule claim failure")
            return await orig_claim(schedule_id, now)

        monkeypatch.setattr(scanner.schedules, "claim_due", fail_first_batch)
        assert await scanner.scan_due() == []
        successor = RunService(api.state.store, settings, clock=clock)
        monkeypatch.setattr(successor.schedules, "claim_due", fail_first_batch)
        second_pass = await successor.scan_due()
        assert len(second_pass) == 1
        async with api.state.store.engine.connect() as db:
            assert (
                await db.scalar(sa.select(runs.c.schedule_id).where(runs.c.id == second_pass[0]))
                == tail_plan["id"]
            )


async def test_c2_standalone_scheduler_detects_crash_and_works_when_api_scheduler_disabled(
    tmp_path, monkeypatch
):
    settings = replace(
        await database_settings(tmp_path),
        enable_scheduler=False,
        schedule_scan_interval=0.05,
    )
    clock = Clock()
    async with live_api(settings, clock=clock, embedded_worker=False) as (api, client):
        # API with P1_ENABLE_SCHEDULER=0 does not run an embedded scanner.
        assert api.state.service.scheduler is None
        conv = await conversation(client)
        plan = (await create_schedule(client, conv, instruction="Standalone trigger")).json()
        clock.now = FRIDAY

        # Standalone RunService triggers the due schedule.
        standalone = RunService(api.state.store, settings, clock=clock)
        await standalone.start()
        try:
            async with asyncio.timeout(5):
                while True:
                    async with api.state.store.engine.connect() as db:
                        count = await db.scalar(
                            sa.select(sa.func.count())
                            .select_from(runs)
                            .where(runs.c.schedule_id == plan["id"])
                        )
                    if count == 1:
                        break
                    await asyncio.sleep(0.03)
        finally:
            await standalone.stop()

    # Standalone app.scheduler.serve() surfaces unexpected scanner crash immediately.
    crash_settings = replace(await database_settings(tmp_path), schedule_scan_interval=0.02)
    monkeypatch.setattr("app.scheduler.Settings.from_env", classmethod(lambda cls: crash_settings))

    async def crashing_schedule(self):
        raise RuntimeError("boom in scanner loop")

    monkeypatch.setattr(RunService, "_schedule", crashing_schedule)
    with pytest.raises(RuntimeError, match="boom in scanner loop"):
        await asyncio.wait_for(serve_scheduler(), timeout=5)


# ---------------------------------------------------------------------------
# C3-B: Pure async conversation deletion + invalidate-only upload finally
# ---------------------------------------------------------------------------


async def test_c3b_delete_conversation_never_calls_s3_delete_and_worker_refunds(
    tmp_path, monkeypatch
):
    settings = replace(
        await database_settings(tmp_path),
        schedule_scan_interval=3600,
        repair_interval=3600,
    )
    async with live_api(settings, model=FixtureModel()) as (api, client):
        store = api.state.store
        ws = store.workspace
        # Stop background cleaner so we can deterministically verify HTTP vs Worker phases.
        api.state.worker.cleaner.cancel()
        await asyncio.gather(api.state.worker.cleaner, return_exceptions=True)

        data = paper("c3b-source-pdf")
        uploaded = await pdf_upload(client, data)
        assert uploaded.status_code == 201
        pdf_id = uploaded.json()["id"]

        conv = await conversation(client)
        _, report_id = await artifact(client, conv, ids=[pdf_id])
        report_key = await selected_key(store, report_id)

        delete_calls = 0
        unblock_delete = asyncio.Event()
        orig_delete = ws.objects.delete

        async def blocking_delete(key):
            nonlocal delete_calls
            delete_calls += 1
            await unblock_delete.wait()
            await orig_delete(key)

        monkeypatch.setattr(ws.objects, "delete", blocking_delete)

        # DELETE /conversations/{id} must return 204 immediately with ZERO objects.delete calls.
        resp = await asyncio.wait_for(
            client.delete(f"/conversations/{conv}", headers=headers()), timeout=1.5
        )
        assert resp.status_code == 204
        assert delete_calls == 0

        # Report is immediately unreadable across APIs; source PDF remains intact.
        assert (
            await client.get(f"/files/{report_id}/content", headers=headers())
        ).status_code == 404
        assert (await client.get(f"/files/{pdf_id}/content", headers=headers())).content == data
        assert report_key in ws.objects.data

        # Worker cleanup later deletes the S3 object and refunds the report quota.
        unblock_delete.set()
        await ws.cleanup.collect_deleted()
        assert delete_calls == 1
        assert report_key not in ws.objects.data
        async with store.engine.connect() as db:
            assert await quota.balance(db, auth()) == (len(data), len(data))


async def test_c3b_upload_finally_invalidate_only_and_edge_cases(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        ws = store.workspace

        delete_calls = 0
        unblock = asyncio.Event()
        orig_delete = ws.objects.delete

        async def blocking_delete(key):
            nonlocal delete_calls
            delete_calls += 1
            await unblock.wait()
            await orig_delete(key)

        monkeypatch.setattr(ws.objects, "delete", blocking_delete)

        # Case 1: Fail BEFORE object registration (invalid PDF) -> immediate refund, 0 S3 deletes.
        bad = await pdf_upload(client, b"%PDF-broken", key="bad-pdf")
        assert bad.status_code == 422
        assert delete_calls == 0
        async with store.engine.connect() as db:
            assert await quota.balance(db, auth()) == (0, 0)
            assert await db.scalar(sa.select(sa.func.count()).select_from(files)) == 0

        # Case 2: Fail AFTER object registration (put fails) -> invalidate only, 0 S3 deletes,
        # upload_attempt cleared and file_objects marked cleanup.
        data = paper("c3b-upload-fail")
        orig_put = ws.objects.put

        async def fail_put(*_args):
            raise Unknown

        monkeypatch.setattr(ws.objects, "put", fail_put)
        failed = await asyncio.wait_for(pdf_upload(client, data, key="put-fail"), timeout=2.0)
        assert failed.status_code == 503
        assert delete_calls == 0
        async with store.engine.connect() as db:
            row = (
                (await db.execute(sa.select(files).where(files.c.upload_key == "put-fail")))
                .mappings()
                .one()
            )
            assert row["state"] == "uploading" and row["upload_attempt"] is None
            obj_state = await db.scalar(
                sa.select(file_objects.c.state).where(file_objects.c.file_id == row["id"])
            )
            assert obj_state == "cleanup"
        monkeypatch.setattr(ws.objects, "put", orig_put)

        # Case 3: Concurrent retry with same key interleaved with old finally does not clobber
        # the new attempt.
        first_put_started = asyncio.Event()
        finish_first_put = asyncio.Event()
        call_num = 0

        async def interleaved_put(key, content, sha):
            nonlocal call_num
            call_num += 1
            if call_num == 1:
                first_put_started.set()
                await finish_first_put.wait()
                raise Unknown
            await orig_put(key, content, sha)

        monkeypatch.setattr(ws.objects, "put", interleaved_put)
        old_upload = asyncio.create_task(pdf_upload(client, data, key="interleave-key"))
        await asyncio.wait_for(first_put_started.wait(), 5)
        # Expire old attempt so retry can take over the same files row with a new attempt_id.
        async with store.transaction() as db:
            await db.execute(
                files.update()
                .where(files.c.upload_key == "interleave-key")
                .values(upload_deadline=sa.func.clock_timestamp())
            )
        retry_resp = await pdf_upload(client, data, key="interleave-key")
        assert retry_resp.status_code == 201
        retry_id = retry_resp.json()["id"]
        # Now let old attempt fail and run its finally (invalidate(old_attempt_id)).
        finish_first_put.set()
        assert (await old_upload).status_code == 503
        assert delete_calls == 0
        # The new published file must remain intact and downloadable!
        assert (await client.get(f"/files/{retry_id}/content", headers=headers())).content == data
        monkeypatch.setattr(ws.objects, "put", orig_put)

        # Case 4: Lost commit ack on publish_upload still leaves published file intact.
        orig_publish = ws.uploads.publish_upload

        async def lost_ack(*args):
            await orig_publish(*args)
            raise sa.exc.OperationalError("publish", None, OSError("lost ack"))

        monkeypatch.setattr(ws.uploads, "publish_upload", lost_ack)
        ack_resp = await pdf_upload(client, data, key="lost-ack-key")
        assert ack_resp.status_code == 201
        assert (
            await client.get(f"/files/{ack_resp.json()['id']}/content", headers=headers())
        ).content == data
        assert delete_calls == 0

        # Worker cleanup clears the retired objects cleanly.
        unblock.set()
        await ws.cleanup.collect_uploads()
        assert delete_calls >= 2


# ---------------------------------------------------------------------------
# C4: Scoped savepoint audit degradation + create_bucket retries
# ---------------------------------------------------------------------------


async def test_c4_savepoint_audit_degradation_with_real_pg_trigger(tmp_path, caplog):
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=3600)
    clock = Clock()
    async with live_api(settings, clock=clock, embedded_worker=False) as (api, client):
        store = api.state.store
        pdf1 = (await pdf_upload(client, paper("doc1"), key="d1", user="user-a2")).json()["id"]
        conv = await conversation(client)
        plan = (await create_schedule(client, conv)).json()

        # Prepare a running Run for _fail_locked ('run_denied').
        conv2 = await conversation(client)
        run_id = await queue_chat(store, conv2, "fail with denied")
        claimed_run = await store.claim_run("worker-c4", 120, run_id=run_id)
        from app.db.run_lease import MEMBERSHIP_INACTIVE, RunLease

        lease = RunLease.from_run(claimed_run)

        # Install a REAL PG BEFORE INSERT trigger blocking inserts into authorization_audit.
        async with store.transaction() as db:
            await db.execute(
                sa.text(
                    "CREATE OR REPLACE FUNCTION reject_audit_insert() RETURNS trigger AS $$ "
                    "BEGIN RAISE EXCEPTION 'audit table unavailable' USING ERRCODE = 'P0001'; "
                    "END; $$ LANGUAGE plpgsql;"
                )
            )
            await db.execute(
                sa.text(
                    "CREATE TRIGGER block_audit_insert BEFORE INSERT ON authorization_audit "
                    "FOR EACH ROW EXECUTE FUNCTION reject_audit_insert();"
                )
            )

        try:
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger="app.db.authorization_audit"):
                # 1. A failed audit insert must not roll back a schedule disable.
                member = memberships.update().where(
                    memberships.c.tenant_id == "tenant-a", memberships.c.user_id == "user-a"
                )
                async with store.transaction() as db:
                    await db.execute(member.values(status="inactive"))
                clock.now = FRIDAY
                assert await api.state.service.scan_due() == []
                async with store.engine.connect() as db:
                    sched_row = (
                        (await db.execute(sa.select(schedules).where(schedules.c.id == plan["id"])))
                        .mappings()
                        .one()
                    )
                    assert sched_row["enabled"] is False
                    assert sched_row["disabled_reason"] == "membership_inactive"
                    assert sched_row["next_run_at"] is None
                    assert (
                        await db.scalar(
                            sa.select(sa.func.count())
                            .select_from(authorization_audit)
                            .where(authorization_audit.c.schedule_id == plan["id"])
                        )
                        == 0
                    )

                # 2. Store._fail_locked ('run_denied') degrades cleanly and commits terminal failed.
                await store.fail_run(lease, MEMBERSHIP_INACTIVE)
                async with store.engine.connect() as db:
                    run_row = (
                        (await db.execute(sa.select(runs).where(runs.c.id == run_id)))
                        .mappings()
                        .one()
                    )
                    assert run_row["state"] == "failed"
                    assert run_row["error"]["code"] == "membership_inactive"
                    finished = (
                        (
                            await db.execute(
                                sa.select(run_events.c.payload).where(
                                    run_events.c.run_id == run_id,
                                    run_events.c.payload["type"].astext == "run.finished",
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    assert len(finished) == 1
                    assert finished[0]["data"]["state"] == "failed"

            warnings = [
                rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING
            ]
            assert any(
                "action=schedule_disabled" in msg
                and f"schedule_id={plan['id']}" in msg
                and "reason=membership_inactive" in msg
                and "count=1" in msg
                for msg in warnings
            ), warnings
            assert any(
                "action=run_denied" in msg
                and f"run_id={run_id}" in msg
                and "reason=membership_inactive" in msg
                for msg in warnings
            ), warnings
            # Structured logs must not leak raw SQL statements.
            assert all("INSERT INTO" not in msg for msg in warnings)

            # 3. P4.4 strong audit paths (grant, shared download) MUST still fail closed (503).
            async with store.transaction() as db:
                await db.execute(member.values(status="active"))
            strong_grant = await client.put(
                f"/files/{pdf1}/grants",
                json={"kind": "member", "recipient_user_id": "user-a"},
                headers=headers("user-a2"),
            )
            assert strong_grant.status_code == 503
            assert strong_grant.json()["code"] == "audit_unavailable"

            # drop trigger, grant pdf1 to user-a, re-enable trigger, then assert shared download
            # fails closed with 503 (audit_unavailable).
            async with store.transaction() as db:
                await db.execute(sa.text("DROP TRIGGER block_audit_insert ON authorization_audit"))
            assert (
                await client.put(
                    f"/files/{pdf1}/grants",
                    json={"kind": "member", "recipient_user_id": "user-a"},
                    headers=headers("user-a2"),
                )
            ).status_code == 204
            async with store.transaction() as db:
                await db.execute(
                    sa.text(
                        "CREATE TRIGGER block_audit_insert BEFORE INSERT ON authorization_audit "
                        "FOR EACH ROW EXECUTE FUNCTION reject_audit_insert();"
                    )
                )
            shared_download = await client.get(f"/files/{pdf1}/content", headers=headers("user-a"))
            assert shared_download.status_code == 503
            assert shared_download.json()["code"] == "audit_unavailable"

            # 4. Non-recoverable errors (40P01, 40001, 57P01, PendingRollbackError,
            # connection_invalidated) MUST propagate and NOT be swallowed.
            for sqlstate in ("40P01", "40001", "57P01"):
                async with store.transaction() as db:
                    await db.execute(
                        sa.text(
                            "CREATE OR REPLACE FUNCTION reject_audit_insert() "
                            "RETURNS trigger AS $$ BEGIN "
                            f"RAISE EXCEPTION 'nonrecoverable' USING ERRCODE = '{sqlstate}'; "
                            "END; $$ LANGUAGE plpgsql;"
                        )
                    )
                with pytest.raises(sa.exc.DBAPIError):
                    async with store.transaction() as db:
                        await write_best_effort_events(
                            db,
                            {"tenant_id": "tenant-a", "user_id": "user-a"},
                            [
                                dict(
                                    action="schedule_disabled",
                                    resource_type="schedule",
                                    resource_id=plan["id"],
                                    result="disabled",
                                    reason="membership_inactive",
                                    schedule_id=plan["id"],
                                )
                            ],
                        )

            # Explicit connection_invalidated DBAPIError also propagates.
            invalidated = sa.exc.DBAPIError(
                "INSERT", None, RuntimeError("conn lost"), connection_invalidated=True
            )
            async with store.transaction() as db:
                with pytest.raises(sa.exc.DBAPIError):
                    with pytest.MonkeyPatch.context() as mp:
                        mp.setattr(
                            "app.db.authorization_audit.write_event",
                            AsyncMock(side_effect=invalidated),
                        )
                        await write_best_effort_events(
                            db,
                            {"tenant_id": "tenant-a", "user_id": "user-a"},
                            [
                                dict(
                                    action="schedule_disabled",
                                    resource_type="schedule",
                                    resource_id=plan["id"],
                                    result="disabled",
                                    reason="membership_inactive",
                                    schedule_id=plan["id"],
                                )
                            ],
                        )
        finally:
            async with store.transaction() as db:
                await db.execute(
                    sa.text("DROP TRIGGER IF EXISTS block_audit_insert ON authorization_audit")
                )
                await db.execute(sa.text("DROP FUNCTION IF EXISTS reject_audit_insert()"))


async def test_c4_start_demo_create_bucket_retries_and_ownership_checks():
    start_demo = _load_start_demo()
    settings = Settings(
        s3=S3Config(
            endpoint="http://127.0.0.1:19011",
            bucket="chatrun-r1",
            prefix="r1/",
            access_key="ak",
            secret_key="sk",
        )
    )

    def client_error(code: str, status: int) -> ClientError:
        return ClientError(
            {
                "Error": {"Code": code, "Message": code},
                "ResponseMetadata": {"HTTPStatusCode": status},
            },
            "CreateBucket",
        )

    class FakeClient:
        def __init__(self, create_side_effects, head_side_effects=None):
            self.create_effects = list(create_side_effects)
            self.head_effects = list(head_side_effects or [None])
            self.create_calls = 0
            self.head_calls = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def create_bucket(self, **_kwargs):
            self.create_calls += 1
            effect = (
                self.create_effects.pop(0)
                if len(self.create_effects) > 1
                else self.create_effects[0]
            )
            if isinstance(effect, Exception):
                raise effect
            return {}

        async def head_bucket(self, **_kwargs):
            self.head_calls += 1
            effect = (
                self.head_effects.pop(0) if len(self.head_effects) > 1 else self.head_effects[0]
            )
            if isinstance(effect, Exception):
                raise effect
            return {}

    # 1. Transient connection errors retry and then succeed.
    c1 = FakeClient(
        [
            EndpointConnectionError(endpoint_url="http://127.0.0.1:19011"),
            TimeoutError("slow"),
            None,
        ]
    )
    await start_demo.create_bucket(
        settings, total_timeout=2.0, call_timeout=0.5, retry_delay=0.01, client_factory=lambda: c1
    )
    assert c1.create_calls == 3 and c1.head_calls == 0

    # 2. Existing owned bucket verified via head_bucket -> succeeds cleanly.
    c2 = FakeClient([client_error("BucketAlreadyOwnedByYou", 409)], [None])
    await start_demo.create_bucket(
        settings, total_timeout=2.0, call_timeout=0.5, retry_delay=0.01, client_factory=lambda: c2
    )
    assert c2.create_calls == 1 and c2.head_calls == 1

    # 3. Existing bucket owned by someone else / 403 on head_bucket -> rejected cleanly.
    c3 = FakeClient(
        [client_error("BucketAlreadyOwnedByYou", 409)], [client_error("AccessDenied", 403)]
    )
    with pytest.raises(RuntimeError, match="不可访问或归属不匹配"):
        await start_demo.create_bucket(
            settings,
            total_timeout=2.0,
            call_timeout=0.5,
            retry_delay=0.01,
            client_factory=lambda: c3,
        )
    assert c3.create_calls == 1 and c3.head_calls == 1

    # Read access alone cannot establish ownership on an ambiguous conflict.
    for code in ("BucketAlreadyExists", "Conflict"):
        conflict = FakeClient([client_error(code, 409)], [None])
        with pytest.raises(RuntimeError, match=code):
            await start_demo.create_bucket(
                settings, total_timeout=2.0, client_factory=lambda client=conflict: client
            )
        assert conflict.create_calls == 1 and conflict.head_calls == 0

    # 4. Direct 403 AccessDenied on create_bucket -> fails immediately without retry.
    c4 = FakeClient([client_error("AccessDenied", 403)])
    with pytest.raises(RuntimeError, match="创建本地桶失败"):
        await start_demo.create_bucket(
            settings,
            total_timeout=2.0,
            call_timeout=0.5,
            retry_delay=0.01,
            client_factory=lambda: c4,
        )
    assert c4.create_calls == 1

    # 5. Exhausting retry budget on persistent transient errors raises RuntimeError promptly.
    c5 = FakeClient([EndpointConnectionError(endpoint_url="http://127.0.0.1:19011")])
    with pytest.raises(RuntimeError, match="未就绪"):
        await start_demo.create_bucket(
            settings,
            total_timeout=0.08,
            call_timeout=0.04,
            retry_delay=0.02,
            client_factory=lambda: c5,
        )
    assert c5.create_calls >= 2
