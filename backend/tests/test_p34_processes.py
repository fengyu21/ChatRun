import asyncio
import json
import os
from time import monotonic

import pytest
import sqlalchemy as sa
from app.db.run_lease import CANCEL_CHANNEL
from app.db.schema import files, runs, task_proposals
from conftest import chat_chunk, conversation, database_settings, headers, wait_run
from fastapi import Request
from fastapi.responses import StreamingResponse
from test_p1_documents import run_events
from test_p31_tasks import act
from test_p32_processes import (
    first_model_request,
    release_marker,
    until,
    upstream_server,
    wait_marker,
)
from test_p33_processes import REPORT, Harness33, Upstream33, execution, tool

pytestmark = pytest.mark.skipif(
    os.getenv("P34_PROCESS_ACCEPTANCE") != "1",
    reason="Set P34_PROCESS_ACCEPTANCE=1 for process tests",
)


class Upstream34(Upstream33):
    async def complete(self, request: Request):
        body = await request.json()
        prompt = [item["content"] for item in body["messages"] if item["role"] == "user"]
        if not prompt or prompt[-1] != "P32 side-effects":
            return await super().complete(request)
        results = [item for item in body["messages"] if item["role"] == "tool"]
        self.requests["side-effects"].append(body)

        async def stream():
            def frame(**parts):
                return "data: " + json.dumps(chat_chunk(**parts)) + "\n\n"

            if not results:
                calls = [
                    tool(
                        "draft",
                        "create_task",
                        title="Saved draft",
                        instruction="Recovered draft survives",
                        mode="immediate",
                    ),
                    tool("report", "create_report", title="Unpublished", markdown=REPORT),
                ]
                yield frame(
                    delta={
                        "tool_calls": [{"index": index, **call} for index, call in enumerate(calls)]
                    }
                )
                yield frame(finish="tool_calls")
            else:
                yield frame(delta={"content": "Still drafting. "})
                await self.release["side-effects"].wait()
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")


class Harness34(Harness33):
    probe_file = "p34_worker_probe.py"


@pytest.fixture
async def p34(tmp_path):
    upstream = Upstream34()
    async with upstream_server(upstream, search=upstream.search) as base:
        h = Harness34(await database_settings(tmp_path), tmp_path, base)
        try:
            await h.start_api()
            yield h, upstream
        finally:
            await h.close()


async def cancel(h, run_id, user="user-a"):
    return await h.client.post(f"/runs/{run_id}/cancel", headers=headers(user))


async def requests_reached(upstream, marker, *, count=1):
    return len(upstream.requests[marker]) >= count


async def listener_pid(h, child):
    async def find():
        async with h.store.engine.connect() as db:
            return await db.scalar(
                sa.text(
                    "SELECT pid FROM pg_stat_activity WHERE datname = current_database() "
                    "AND application_name LIKE :name AND state = 'idle' AND query LIKE 'LISTEN %'"
                ),
                {"name": f"run-cancel:worker_{child.process.pid}_%"},
            )

    return await until(find, "Worker did not register its dedicated listener")


async def assert_fast_cancel(h, run_id):
    start = monotonic()
    accepted = await cancel(h, run_id)
    assert accepted.status_code == 202, accepted.text
    finished = await wait_run(h.client, run_id)
    elapsed = monotonic() - start
    assert elapsed < 2, f"Cancellation took {elapsed:.3f}s"
    assert finished["state"] == "cancelled"
    print(f"cancel latency {elapsed:.3f}s")
    return accepted.json(), finished


async def test_queued_cancel_is_durable_and_private(p34):
    h, upstream = p34
    conv = await conversation(h.client)
    run_id = await h.send(conv, "never-start")
    for user in ("user-a2", "user-b"):
        assert (await cancel(h, run_id, user)).status_code == 404
        for suffix in ("", "/trace", "/events"):
            denied = await h.client.get(f"/runs/{run_id}{suffix}", headers=headers(user))
            assert denied.status_code == 404
    a, b = await asyncio.gather(cancel(h, run_id), cancel(h, run_id))
    assert a.status_code == b.status_code == 200
    assert a.json() == b.json() and a.json()["state"] == "cancelled"
    assert a.json()["cancel_requested_at"]
    await h.worker("healthy", "plain")
    follow = await h.send(conv, "next")
    assert (await wait_run(h.client, follow))["state"] == "succeeded"
    assert not upstream.requests["never-start"]
    events = await run_events(h.client, run_id)
    assert [event["type"] for event in events] == ["run.created", "run.finished"]


@pytest.mark.parametrize("marker", ["partial", "rate-limit"])
async def test_notification_interrupts_stream_or_backoff_before_heartbeat(p34, marker):
    h, upstream = p34
    conv = await conversation(h.client)
    child = await h.worker("healthy", "plain", P32_LEASE_SECONDS="30", P32_LEASE_HEARTBEAT="10")
    await listener_pid(h, child)
    run_id = await h.send(conv, marker)
    if marker == "partial":
        cursor = await first_model_request(h.client, run_id)
        await until(lambda: requests_reached(upstream, marker), "Model stream did not open")
        for payload in (run_id, "unrelated-run", run_id):
            async with h.store.transaction() as db:
                await db.execute(sa.select(sa.func.pg_notify(CANCEL_CHANNEL, payload)))
        assert (await h.row(runs, run_id))["cancel_requested_at"] is None
    else:

        async def backoff():
            return next(
                (row for row in await h.store.list_steps(run_id) if row["not_before"]), None
            )

        await until(backoff, "Search did not enter backoff")
        cursor = 0
    accepted, finished = await assert_fast_cancel(h, run_id)
    assert accepted["state"] == "running"
    assert accepted["cancel_requested_at"] == finished["cancel_requested_at"]
    after = await cancel(h, run_id)
    assert after.status_code == 200 and after.json() == finished
    _, trace, rows = await execution(h, run_id, state="cancelled", after=cursor)
    assert sum(e["type"] == "run.cancel_requested" for e in trace) == 1
    assert not any(e["type"] == "message.delta" for e in trace)
    assert rows[-1]["state"] == "cancelled"
    if marker == "rate-limit":
        assert rows[-1]["attempt"] == len(upstream.searches[marker]) == 1


@pytest.mark.parametrize("mode", ["ignore", "reconnect"])
async def test_notification_loss_and_reconnection_read_postgres(p34, mode):
    h, upstream = p34
    conv = await conversation(h.client)
    settings = (
        {"P32_LEASE_SECONDS": "6", "P32_LEASE_HEARTBEAT": "0.6"}
        if mode == "ignore"
        else {"P32_LEASE_SECONDS": "30", "P32_LEASE_HEARTBEAT": "10"}
    )
    child = await h.worker("healthy", mode, **settings)
    backend = await listener_pid(h, child)
    run_id = await h.send(conv, "partial")
    await until(lambda: requests_reached(upstream, "partial"), "Model stream did not open")
    if mode == "reconnect":
        async with h.store.transaction() as db:
            assert await db.scalar(sa.select(sa.func.pg_terminate_backend(backend)))
        await wait_marker(h, "p34-reconnect")
        response = await cancel(h, run_id)
        assert response.status_code == 202
        assert (await h.row(runs, run_id))["state"] == "running"
        release_marker(h, "p34-reconnect-release")
        start = monotonic()
        assert (await wait_run(h.client, run_id))["state"] == "cancelled"
        assert monotonic() - start < 2
        assert await listener_pid(h, child) != backend
    else:
        await assert_fast_cancel(h, run_id)
    assert len(upstream.requests["partial"]) == 1


async def test_expired_worker_in_backoff_is_cancelled_by_new_owner(p34):
    h, upstream = p34
    conv = await conversation(h.client)
    old = await h.worker("old", "plain")
    run_id = await h.send(conv, "rate-limit")

    async def backoff():
        return next((row for row in await h.store.list_steps(run_id) if row["not_before"]), None)

    await until(backoff, "Search did not enter backoff")
    old.pause()
    # 通知本身不能取消未登记的 Run。
    async with h.store.transaction() as db:
        await db.execute(sa.select(sa.func.pg_notify(CANCEL_CHANNEL, run_id)))
    await asyncio.sleep(2.5)
    assert (await cancel(h, run_id)).status_code == 202
    assert (await cancel(h, run_id)).status_code == 202
    await h.worker("replacement", "plain")
    _, events, rows = await execution(h, run_id, state="cancelled")
    (recovery,) = [e for e in events if e["type"] == "run.recovered"]
    (outcome,) = [e for e in events if e["type"] == "run.recovery_result"]
    assert outcome["data"] == {"recovery_seq": recovery["seq"], "outcome": "cancelled"}
    assert outcome["step_id"] == rows[-1]["id"]
    assert (await h.row(runs, run_id))["fencing_token"] == 2
    old.resume()
    another = await h.send(conv, "next")
    assert (await wait_run(h.client, another))["state"] == "succeeded"
    assert len(upstream.searches["rate-limit"]) == 1


@pytest.mark.parametrize("mode", ["commit", "rollback", "cancel-first"])
async def test_cancellation_and_publication_are_ordered_by_commit(p34, mode):
    h, _ = p34
    conv = await conversation(h.client)
    await h.worker("publisher", mode, P32_LEASE_SECONDS="30", P32_LEASE_HEARTBEAT="10")
    run_id = await h.send(conv, "report-only")
    await wait_marker(h, "p34-publish")
    async with h.store.engine.connect() as db:
        file = (await db.execute(sa.select(files).where(files.c.run_id == run_id))).mappings().one()
    url = f"/files/{file['id']}/content"
    assert (await h.client.get(url, headers=headers())).status_code == 404
    if mode == "cancel-first":
        assert (await cancel(h, run_id)).status_code == 202
        release_marker(h, "p34-publish-release")
    else:
        requesting = asyncio.create_task(cancel(h, run_id))
        try:

            async def cancel_waits_for_conversation():
                async with h.store.engine.connect() as db:
                    return await db.scalar(
                        sa.text(
                            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                            "datname = current_database() AND wait_event_type = 'Lock' "
                            "AND query LIKE 'SELECT conversations.%FOR UPDATE%')"
                        )
                    )

            await until(
                cancel_waits_for_conversation, "Cancel did not wait for the publication lock"
            )
            assert not requesting.done()
        finally:
            release_marker(h, "p34-publish-release")
        response = await requesting
        assert response.status_code == (200 if mode == "commit" else 202)
    public, events, _ = await execution(
        h, run_id, state="succeeded" if mode == "commit" else "cancelled"
    )
    report = await h.client.get(url, headers=headers())
    if mode == "commit":
        assert report.text == REPORT and not public["cancel_requested_at"]
    else:
        assert report.status_code == 404
        assert not any(event["type"] == "artifact.created" for event in events)


async def test_cancellation_preserves_draft_and_unexecuted_input_and_retries_cleanup(p34):
    h, upstream = p34
    conv = await conversation(h.client)
    await h.worker("healthy", "cleanup", P32_LEASE_SECONDS="30", P32_LEASE_HEARTBEAT="10")
    run_id = await h.send(conv, "side-effects")
    await until(
        lambda: requests_reached(upstream, "side-effects", count=2),
        "Model did not receive the report and task proposal results",
    )
    proposals = (await h.client.get("/task-proposals", headers=headers())).json()["proposals"]
    (proposal,) = proposals
    assert (await act(h.client, proposal["id"], "reject")).status_code == 200
    assert await h.send(conv, "followup", key="followup-key") == run_id
    await assert_fast_cancel(h, run_id)
    _, events, _ = await execution(h, run_id, state="cancelled")
    assert "followup_run_id" not in events[-1]["data"]
    assert await h.send(conv, "followup", key="followup-key") == run_id
    response = await h.client.get(f"/conversations/{conv}/messages", headers=headers())
    (pending,) = [row for row in response.json()["messages"] if row["content"] == "P32 followup"]
    assert pending["run_id"] == run_id and pending["input_state"] == "unexecuted"
    assert (await h.row(task_proposals, proposal["id"]))["status"] == "rejected"
    report_id = await wait_marker(h, "cleanup-failed")
    report = await h.row(files, report_id)
    assert report["state"] == "deleted" and report["run_id"] is None and report["step_id"] is None
    key = await h.object_key(report_id, "cleanup")
    assert await h.read_object(key)
    assert (await h.client.get(f"/files/{report_id}/content", headers=headers())).status_code == 404
    release_marker(h, "cleanup-release")
    start = monotonic()

    async def cleaned():
        return await h.row(files, report_id) is None

    await until(cleaned, "Worker did not retry cancellation cleanup")
    print(f"cleanup after injected failure {monotonic() - start:.3f}s")
    assert await h.read_object(key) is None
