import asyncio
from dataclasses import replace

import pytest
from app.agent.rolling_context import RollingContext
from app.contracts import RunError
from app.db.run_lease import RunCancelled, RunLease
from app.db.run_trace import run_trace
from app.db.schema import steps
from app.db.store import ResourceNotFound
from app.worker import Worker
from conftest import (
    RecordingModel,
    auth,
    conversation,
    database_settings,
    headers,
    open_store,
    queue_chat,
    running_app,
    submit,
    wait_run,
)
from test_file_upload_http import live_api
from test_schedules import FRIDAY, WEEK, Clock, create


@pytest.mark.parametrize("first", ["claim", "cancel"])
async def test_queue_cancellation_and_claim_serialize(tmp_path, monkeypatch, first):
    left, right = await open_store(tmp_path), await open_store(tmp_path)
    entered, release = asyncio.Event(), asyncio.Event()
    try:
        owner = auth()
        conv = (await left.create_conversation(owner))["id"]
        run_id = await queue_chat(left, conv, "Race", actor=owner)
        event = left._event

        async def hold(db, item, kind, data, step_id=None):
            result = await event(db, item, kind, data, step_id)
            if kind == ("run.state" if first == "claim" else "run.finished"):
                entered.set()
                await release.wait()
            return result

        monkeypatch.setattr(left, "_event", hold)
        winner = asyncio.create_task(
            left.claim_run("worker", 30) if first == "claim" else left.cancel_run(owner, run_id)
        )
        try:
            await asyncio.wait_for(entered.wait(), 5)
            if first == "claim":
                waiting = asyncio.create_task(right.cancel_run(owner, run_id))
                await asyncio.sleep(0.1)
                assert not waiting.done()
            else:
                assert await right.claim_run("worker", 30) is None
        finally:
            release.set()
        first_result = await winner
        if first == "claim":
            marked = await waiting
            assert marked["state"] == "running" and marked["cancel_requested_at"]
            lease = RunLease.from_run(first_result)
            assert await right.renew_lease(lease, 30)
            with pytest.raises(RunCancelled):
                await right.start_step(first_result, "model", 1)
            await right.fail_run(
                lease,
                RunError(
                    category="internal",
                    code="test_error",
                    message="test",
                    source="runtime",
                ),
            )
        else:
            assert first_result["state"] == "cancelled"
        events, state = await right.read_events(owner, run_id, 0)
        assert state == "cancelled"
        assert sum(e["type"] == "run.cancel_requested" for e in events) == (
            1 if first == "claim" else 0
        )
        assert sum(e["type"] == "run.finished" for e in events) == 1
        assert events[-1]["data"] == {"state": "cancelled", "error": None}
    finally:
        await left.close()
        await right.close()


async def test_cancelling_a_scheduled_run_preserves_the_next_occurrence(tmp_path):
    clock = Clock()
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=3600)
    async with live_api(settings, clock=clock, embedded_worker=False) as (api, client):
        conv = await conversation(client)
        created = await create(client, conv)
        assert created.status_code == 201, created.text
        schedule_id = created.json()["id"]
        clock.now = FRIDAY
        (first,) = await api.state.service.scan_due()
        stopped = await client.post(f"/runs/{first}/cancel", headers=headers())
        assert stopped.status_code == 200
        assert stopped.json()["state"] == "cancelled"
        assert await api.state.service.scan_due() == []

        clock.now += WEEK
        (second,) = await api.state.service.scan_due()
        assert first != second
        for run_id, state, date in ((first, "cancelled", FRIDAY), (second, "queued", clock.now)):
            response = await client.get(f"/runs/{run_id}", headers=headers())
            assert response.status_code == 200
            run = response.json()
            assert run["schedule_id"] == schedule_id
            assert run["state"] == state
            assert run["scheduled_for"] == date.isoformat().replace("+00:00", "Z")


async def test_trace_uses_owner_scope_and_reports_missing_attempt_receipts(tmp_path):
    store = await open_store(tmp_path)
    try:
        owner = auth()
        conv = (await store.create_conversation(owner))["id"]
        run_id = await queue_chat(store, conv, "Private prompt", actor=owner)
        run = await store.claim_run("private-worker", 30, run_id=run_id)
        step = await store.start_step(run, "model", 1)
        await store.succeed_run(run, step, "Private response")
        with pytest.raises(ResourceNotFound):
            await run_trace(store, auth("user-a2"), run["id"])
        trace = await run_trace(store, owner, run["id"])
        assert trace["run"]["state"] == "succeeded"
        assert trace["run"]["cancel_requested_at"] is None
        assert trace["steps"][0]["attempt_registrations"] == []
        assert trace["steps"][0]["result_recorded"]
        assert (await store.list_steps(run["id"]))[0]["output_message_id"]
        assert "Private" not in str(trace) and "private-worker" not in str(trace)
    finally:
        await store.close()


async def test_trace_projects_attempt_metadata_without_execution_payload(tmp_path):
    async with running_app(tmp_path) as (api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv, "Sensitive synthetic input")).json()["run_id"]
        assert (await wait_run(client, run_id))["state"] == "succeeded"
        async with api.state.store.transaction() as db:
            await db.execute(
                steps.update()
                .where(steps.c.run_id == run_id, steps.c.attempt == 1)
                .values(
                    retry_errors=[
                        {
                            "attempt": 1,
                            "token": "PRIVATE_FENCE",
                            "outcome_unknown": False,
                            "not_before": None,
                            "raw_parameters": "PRIVATE_PARAMETERS",
                            "error": {
                                "code": "fixture",
                                "source": "runtime",
                                "category": "tool_error",
                                "retryable": False,
                                "message": "PRIVATE_MESSAGE",
                            },
                        }
                    ]
                )
            )
        owned = await client.get(f"/runs/{run_id}/trace", headers=headers())
        assert owned.status_code == 200
        trace = owned.json()
        assert trace["steps"][0]["attempt_registrations"][0]["attempt"] == 1
        assert trace["steps"][-1]["result_recorded"]
        assert all(
            value not in owned.text
            for value in (
                "PRIVATE_",
                "Sensitive synthetic input",
                "worker_id",
                "fencing_token",
                "tool_call_id",
                "execution_limits",
                "message.delta",
            )
        )
        assert [e["seq"] for e in trace["events"]] == sorted(e["seq"] for e in trace["events"])


async def test_cancel_marker_fences_a_new_summary_without_a_notification(tmp_path, monkeypatch):
    ready, proceed = asyncio.Event(), asyncio.Event()

    async def gated_summary(self, request, _emit):
        ready.set()
        await proceed.wait()
        await self._run_summary(request)

    monkeypatch.setattr(Worker, "_cancel_notification", lambda *_: None)
    monkeypatch.setattr(RollingContext, "compress", gated_summary)
    model = RecordingModel()
    async with running_app(tmp_path, model=model) as (_api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv, "Summary is waiting")).json()["run_id"]
        try:
            await asyncio.wait_for(ready.wait(), 5)
            response = await client.post(f"/runs/{run_id}/cancel", headers=headers())
            assert response.status_code == 202
        finally:
            proceed.set()
        assert (await wait_run(client, run_id))["state"] == "cancelled"
        assert not model.requests
