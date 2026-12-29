import asyncio
import json
import os

import httpx
import pytest
import sqlalchemy as sa
from app.auth import AuthContext
from app.db import store as store_module
from app.db.execution import RunExecution
from app.db.schema import (
    authorization_audit,
    context_checkpoints,
    files,
    memberships,
    run_events,
    runs,
)
from conftest import (
    conversation,
    database_settings,
    headers,
    persisted_events,
    queue_chat,
    running_app,
    submit,
    submit_with_headers,
)
from test_context_compaction import WireModel, configured, is_summary, output, seed
from test_file_sharing import pdf_inventory
from test_file_upload_http import live_api, paper, pdf_upload
from test_step_recovery import Harness33, Upstream33
from test_worker_processes import (
    expire_stopped_lease,
    release_marker,
    until,
    upstream_server,
    wait_marker,
)


async def set_member(store, status, *, user_id="user-a", tenant_id="tenant-a"):
    async with store.transaction() as db:
        await db.execute(
            memberships.update()
            .where(memberships.c.tenant_id == tenant_id, memberships.c.user_id == user_id)
            .values(status=status)
        )


async def event_payloads(store, run_id):
    async with store.engine.connect() as db:
        return (
            await db.scalars(
                sa.select(run_events.c.payload)
                .where(run_events.c.run_id == run_id)
                .order_by(run_events.c.seq)
            )
        ).all()


@pytest.mark.parametrize("deactivate_before_check", [False, True])
async def test_claim_reads_committed_status_after_conversation_and_run_locks(
    tmp_path, monkeypatch, deactivate_before_check
):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        run_id = (await submit(client, room, "First queued")).json()["run_id"]
        other_auth = AuthContext("user-a", "tenant-b", ("tenant-b",))
        async with store.transaction() as db:
            await db.execute(
                memberships.insert().values(
                    tenant_id="tenant-b",
                    user_id="user-a",
                    status="active",
                    created_at="fixture",
                )
            )
        other_room = (await store.create_conversation(other_auth))["id"]
        next_run = await queue_chat(store, other_room, "Other tenant", actor=other_auth)
        reached, proceed = asyncio.Event(), asyncio.Event()
        original = store_module.execution_member_active

        async def status(db, row):
            if row["id"] != run_id:
                return await original(db, row)
            if not deactivate_before_check:
                authorized = await original(db, row)
            reached.set()
            await asyncio.wait_for(proceed.wait(), 5)
            return await original(db, row) if deactivate_before_check else authorized

        monkeypatch.setattr(store_module, "execution_member_active", status)
        worker = asyncio.create_task(store.claim_run("fixture", 30, run_id=run_id))
        try:
            await asyncio.wait_for(reached.wait(), 5)
            await asyncio.wait_for(set_member(store, "inactive"), 5)
        finally:
            proceed.set()
            claimed = await worker

        events = await event_payloads(store, run_id)
        if deactivate_before_check:
            assert claimed is None
            async with store.engine.connect() as db:
                row = (
                    (await db.execute(sa.select(runs).where(runs.c.id == run_id))).mappings().one()
                )
            assert row["state"] == "failed" and row["error"]["code"] == "membership_inactive"
            assert (
                row["fencing_token"] == 0
                and row["lease_until"] is None
                and row["started_at"] is None
            )
            assert [event["type"] for event in events] == ["run.created", "run.finished"]
        else:
            assert claimed["state"] == events[-1]["data"]["state"] == "running"
            assert claimed["fencing_token"] == 1 and claimed["lease_until"] is not None
        assert (await store.claim_run("next", 30))["id"] == next_run


async def test_claim_membership_read_error_keeps_the_queued_run(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        run_id = (await submit(client, room, "Queued during a database fault")).json()["run_id"]

        async def database_fault(_db, _row):
            raise sa.exc.OperationalError(None, None, OSError("fixture"))

        with monkeypatch.context() as patch:
            patch.setattr(store_module, "execution_member_active", database_fault)
            with pytest.raises(sa.exc.OperationalError):
                await store.claim_run("fixture", 30, run_id=run_id)
        assert [event["type"] for event in await event_payloads(store, run_id)] == ["run.created"]
        assert (await store.claim_run("retry", 30, run_id=run_id))["fencing_token"] == 1


class Harness43(Harness33):
    probe_file = "p43_worker_probe.py"

    def __init__(self, settings, directory, base):
        super().__init__(settings, directory, base)
        self.env["P32_LEASE_SECONDS"] = "12"


@pytest.mark.skipif(
    os.getenv("P43_PROCESS_ACCEPTANCE") != "1", reason="Requires independent workers"
)
@pytest.mark.parametrize(
    ("boundary", "takeover"),
    [
        ("between", False),
        ("between", True),
        ("final", False),
        ("final", True),
        ("report-authorized", False),
        ("model-authorized", False),
        ("report-written", True),
        ("retry", False),
        ("retry", True),
    ],
)
async def test_membership_stops_new_work_but_preserves_receipts(tmp_path, boundary, takeover):
    upstream = Upstream33()
    async with upstream_server(upstream, search=upstream.search) as base:
        h = Harness43(await database_settings(tmp_path), tmp_path, base)
        try:
            await h.start_api()
            room = await conversation(h.client)
            worker = await h.worker("a", boundary)
            marker = {"between": "chain", "retry": "rate-limit"}.get(boundary, "report-only")
            if boundary == "model-authorized":
                upload = await pdf_upload(h.client, paper("Authorized request evidence."))
                assert upload.status_code == 201
                file_id = upload.json()["id"]
                response = await submit_with_headers(
                    h.client, room, f"P32 {marker}", headers(), attachment_ids=[file_id]
                )
                assert response.status_code == 202, response.text
                run_id = response.json()["run_id"]
            else:
                run_id = await h.send(room, marker)
            hold = await wait_marker(h, "p43-held")
            assert hold["run_id"] == run_id
            before = await h.store.list_steps(run_id)
            await set_member(h.store, "inactive")
            if takeover:
                await worker.kill()
                await expire_stopped_lease(h, run_id, 1)
                await h.worker("b", "plain")
            else:
                release_marker(h, "p43-continue")

            async def terminal():
                row = await h.row(runs, run_id)
                return row if row["state"] in {"failed", "succeeded"} else None

            row = await until(terminal, "Run did not reach a terminal state", seconds=16)
            assert row["fencing_token"] == 1 + takeover
            steps = await h.store.list_steps(run_id)
            events = await event_payloads(h.store, run_id)
            assert sum(event["type"] == "run.finished" for event in events) == 1
            await set_member(h.store, "active")
            trace = await h.client.get(f"/runs/{run_id}/trace", headers=headers())
            assert trace.status_code == 200
            diagnosis = trace.json()
            assert diagnosis["run"]["state"] == row["state"]
            recoveries = [
                event for event in diagnosis["events"] if event["type"] == "run.recovered"
            ]
            assert len(recoveries) == takeover
            assert len(upstream.requests[marker]) == (2 if boundary == "final" else 1)
            if boundary == "final":
                assert row["state"] == "succeeded" and row["error"] is None
                assert events[-2]["type"] == (
                    "run.recovery_result" if takeover else "artifact.created"
                )
                (report_event,) = [event for event in events if event["type"] == "artifact.created"]
                assert (await h.row(files, report_event["data"]["file_id"]))["state"] == "ready"
                assert (
                    steps[-1]["output"] == before[-1]["output"]
                    and steps[-1]["state"] == "succeeded"
                )
            else:
                assert row["state"] == "failed" and row["error"]["code"] == "membership_inactive"
                assert diagnosis["run"]["error"]["code"] == "membership_inactive"
                assert events[-1]["data"]["error"]["code"] == "membership_inactive"
                if boundary in {"report-authorized", "report-written"}:
                    # 新版在创建下一模型 Step 前检查成员资格，已授权的报告工具可收尾。
                    model_step, report_step = steps
                    assert (model_step["kind"], model_step["state"]) == ("model", "succeeded")
                    assert (report_step["kind"], report_step["state"]) == ("tool", "succeeded")
                    receipt = json.loads(report_step["output"])["result"]
                    assert receipt["state"] == "staged"
                    assert not any(event["type"] == "artifact.created" for event in events)
                    if takeover:
                        assert any(
                            event["type"] == "run.recovery_result"
                            and event["data"]["outcome"] == "verified_effect"
                            for event in events
                        )
                else:
                    assert (
                        steps[-1]["state"] == "failed"
                        and steps[-1]["error"]["code"] == "membership_inactive"
                    )
                    if boundary == "retry":
                        assert len(upstream.searches["rate-limit"]) == 1
                        assert (
                            steps[-1]["attempt_registrations"]
                            == before[-1]["attempt_registrations"]
                        )
                        assert steps[-1]["retry_errors"] == before[-1]["retry_errors"]
                    else:
                        assert not steps[-1]["attempt_registrations"]
                if boundary == "between":
                    assert len(upstream.searches["fat"]) == 1
                    assert steps[1]["output"] == before[1]["output"]
                    assert not any(event["type"] == "artifact.created" for event in events)
                if boundary == "model-authorized":
                    assert steps[0]["state"] == "succeeded" and steps[0]["output"]
                    assert file_id in str(upstream.requests[marker][0])
                    (document,) = pdf_inventory(upstream.requests[marker][0])
                    assert document["id"] == file_id
                    (registered,) = before[0]["attempt_registrations"]
                    (sent,) = steps[0]["attempt_registrations"]
                    assert "send" not in registered and sent == {**registered, "send": sent["send"]}
                    assert not sent["send"]["redacted"] and not sent["send"]["removed_files"]
                    assert any(
                        event["type"] == "context.stats"
                        and event["seq"] == sent["send"]["stats_seq"]
                        and event["step_id"] == steps[0]["id"]
                        for event in events
                    )
                    async with h.store.engine.connect() as db:
                        (denied,) = (
                            (
                                await db.execute(
                                    sa.select(authorization_audit).where(
                                        authorization_audit.c.run_id == run_id
                                    )
                                )
                            )
                            .mappings()
                            .all()
                        )
                    assert denied["action"] == "run_denied"
                    assert denied["reason"] == "membership_inactive"
                    assert denied["step_id"] == steps[-1]["id"]
                    assert denied["event_seq"] == events[-1]["seq"]
                    replay = await persisted_events(h.store, run_id)
                    assert replay[-1] == events[-1]
                    assert diagnosis["events"][-1]["seq"] == events[-1]["seq"]
        finally:
            await h.close()


@pytest.mark.parametrize("boundary", ["before", "retry", "commit"])
async def test_summary_authorizes_each_send_and_keeps_an_authorized_result(
    tmp_path, monkeypatch, boundary
):
    first = WireModel()
    settings = configured(await database_settings(tmp_path), 24_000)
    async with live_api(settings, model=first) as (_api, client):
        room = await conversation(client)
        await seed(client, room, [3100] * 4)

    checked, resume = asyncio.Event(), asyncio.Event()
    if boundary == "before":
        authorize = RunExecution.authorize_summary

        async def held_authorization(self):
            checked.set()
            await asyncio.wait_for(resume.wait(), 5)
            await authorize(self)

        monkeypatch.setattr(RunExecution, "authorize_summary", held_authorization)

    async def responding(body):
        if not is_summary(body):
            return output("Final reply.")
        checked.set()
        await asyncio.wait_for(resume.wait(), 5)
        if boundary == "commit":
            return output("Previously authorized summary.")
        return httpx.Response(
            429, headers={"Retry-After": "0.02"}, json={"error": {"message": "fixture"}}
        )

    capture = WireModel(responding)
    async with live_api(configured(settings, 14_000), model=capture) as (api, client):
        run_id = (await submit(client, room, "P43 summarize")).json()["run_id"]
        try:
            await asyncio.wait_for(checked.wait(), 8)
            await set_member(api.state.store, "inactive")
        finally:
            resume.set()

        async def stopped():
            events = await event_payloads(api.state.store, run_id)
            return events[-1] if events and events[-1]["type"] == "run.finished" else None

        end = await until(stopped, "Summary authorization did not stop the Run")
        assert end["data"]["error"]["code"] == "membership_inactive"
        assert len(capture.requests) == int(boundary != "before")
        assert all(is_summary(request) for request in capture.requests)
        if boundary == "commit":
            async with api.state.store.engine.connect() as db:
                summary = await db.scalar(
                    sa.select(context_checkpoints.c.summary)
                    .where(context_checkpoints.c.conversation_id == room)
                    .order_by(context_checkpoints.c.generation.desc())
                    .limit(1)
                )
            assert summary == "Previously authorized summary."
