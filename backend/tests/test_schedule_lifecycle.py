import asyncio
import json
import os
from dataclasses import replace
from datetime import timedelta

import pytest
import sqlalchemy as sa
from app.agent.context import ATTACHMENT_METADATA, PDF_METADATA, SCHEDULE_ATTACHMENT_WARNING
from app.contracts import ModelResponse, ToolCall
from app.db import quota
from app.db.outputs import result_text
from app.db.schema import (
    context_checkpoints,
    deleted_schedule_keys,
    file_objects,
    idempotency_keys,
    message_files,
    messages,
    run_files,
    runs,
    schedules,
    steps,
    task_files,
    tasks,
)
from app.db.schema import (
    run_events as events_table,
)
from conftest import (
    ROOT,
    StubModel,
    auth,
    conversation,
    database_settings,
    headers,
    persisted_events,
    submit,
)
from report_fixture import selected_key
from test_context_compaction import WireModel, call, evidence, output, terminal
from test_document_reports import submit_paper
from test_file_upload_http import live_api, paper, pdf_upload
from test_schedules import FRIDAY, WEEK, Clock, create
from test_schedules import body as schedule_body

REPORT = "# PostgreSQL findings\n\nFixture report.\n"


class FixtureModel(StubModel):
    def __init__(self):
        self.questions = []

    async def complete(self, request):
        question = next(m.content for m in reversed(request.messages) if m.role == "user")
        self.questions.append(question)
        if "Export a report" in question and request.messages[-1].role != "tool":
            return ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="write-report",
                        name="create_report",
                        arguments={"title": "Findings", "markdown": REPORT},
                    )
                ]
            )
        return ModelResponse(text="Finished the fixture request.")


async def settings_for(path, **options):
    return replace(
        await database_settings(
            path, **{k: v for k, v in options.items() if k == "file_quota_bytes"}
        ),
        schedule_scan_interval=3600,
        repair_interval=3600,
        **options,
    )


async def edit(client, plan, changes, user="user-a"):
    return await client.patch(f"/schedules/{plan}", json=changes, headers=headers(user))


async def remove(client, resource, identifier, user="user-a"):
    response = await client.delete(f"/{resource}/{identifier}", headers=headers(user))
    if response.status_code == 204:
        assert response.content == b""
    return response


async def plan_list(client):
    response = await client.get("/schedules", headers=headers())
    assert response.status_code == 200
    return response.json()["schedules"]


async def run_detail(client, run_id):
    response = await client.get(f"/runs/{run_id}", headers=headers())
    assert response.status_code == 200
    return response.json()


async def artifact(client, conv, ids=()):
    run_id = await submit_paper(client, conv, "Export a report", ids)
    result = await terminal(client, run_id)
    assert result["state"] == "succeeded", result
    (record,) = result["artifacts"]
    return run_id, record["id"]


async def test_edit_keeps_due_occurrence_and_run_snapshots(tmp_path):
    clock, model = Clock(), FixtureModel()
    async with live_api(await settings_for(tmp_path), clock=clock, model=model) as (api, client):
        conv = await conversation(client)
        old = (await create(client, conv, instruction="PostgreSQL weekly updates")).json()
        plan = old["id"]
        for invalid in (
            {},
            {"instruction": "  "},
            {"weekday": 0},
            {"local_time": "9:00"},
            {"timezone": "bad-zone"},
            {"enabled": True},
            {"instruction": None},
            {"attachment_ids": []},
        ):
            assert (await edit(client, plan, invalid)).status_code == 422
        for user in ("user-a2", "user-b"):
            assert (await edit(client, plan, {"weekday": 1}, user)).status_code == 404
            assert (await remove(client, "schedules", plan, user)).status_code == 404
        clock.now = FRIDAY
        same = (await edit(client, plan, {"weekday": 5, "timezone": "Asia/Shanghai"})).json()
        assert same["next_run_at"] == old["next_run_at"]
        (first,) = await api.state.service.scan_due()
        assert (await terminal(client, first))["state"] == "succeeded"

        clock.now += timedelta(days=1)
        changes = {
            "instruction": "Security updates only",
            "weekday": 1,
            "local_time": "12:30",
            "timezone": "UTC",
        }
        edited = (await edit(client, plan, changes)).json()
        assert edited["next_run_at"] == "2026-01-05T12:30:00Z"
        assert edited["latest_run"]["id"] == first
        assert await plan_list(client) == [edited]
        original_replay = await create(client, conv, instruction="PostgreSQL weekly updates")
        assert original_replay.status_code == 200 and original_replay.json() == edited

        clock.now = FRIDAY + timedelta(days=3, hours=11, minutes=30)
        due_edit = (await edit(client, plan, {"instruction": changes["instruction"]})).json()
        assert due_edit["next_run_at"] == edited["next_run_at"]
        (second,) = await api.state.service.scan_due()
        assert (await terminal(client, second))["state"] == "succeeded"
        one, two = await run_detail(client, first), await run_detail(client, second)
        assert one["task_snapshot"] == {
            "instruction": "PostgreSQL weekly updates",
            "timezone": "Asia/Shanghai",
        }
        assert two["task_snapshot"] == {"instruction": "Security updates only", "timezone": "UTC"}
        assert one["scheduled_for"] == "2026-01-02T01:00:00Z"
        assert two["scheduled_for"] == "2026-01-05T12:30:00Z"
        assert [question.splitlines()[-1] for question in model.questions] == [
            "PostgreSQL weekly updates",
            "Security updates only",
        ]
        assert (await edit(client, plan, {"enabled": False, "weekday": 2})).json()["weekday"] == 2
        disabled = (await edit(client, plan, {"instruction": "Still disabled"})).json()
        assert not disabled["enabled"] and disabled["next_run_at"] is None
        evidence(
            "p25-edits",
            dict(before=one, after=two, edited=edited, disabled=disabled, inputs=model.questions),
        )


async def test_scan_and_management_commit_order_and_list_snapshot(tmp_path, monkeypatch):
    clock = Clock()
    async with live_api(await settings_for(tmp_path), clock=clock, model=FixtureModel()) as (
        api,
        client,
    ):
        service = api.state.service
        conv = await conversation(client)
        p = (await create(client, conv, instruction="Original instruction")).json()
        path = p["id"]
        clock.now = FRIDAY
        candidates = await service.schedules.due_candidates(clock.now, limit=8)
        assert [row.id for row in candidates] == [path]
        moved = (await edit(client, path, {"weekday": 1, "instruction": "Moved"})).json()
        assert await service.schedules.claim_due(path, clock.now) is None
        clock.now += timedelta(days=3)

        reached, release = asyncio.Event(), asyncio.Event()
        details = service.schedules._details

        async def pause_listing(db, row):
            if not reached.is_set():
                reached.set()
                await release.wait()
            return await details(db, row)

        monkeypatch.setattr(service.schedules, "_details", pause_listing)
        pending_list = asyncio.create_task(plan_list(client))
        try:
            await asyncio.wait_for(reached.wait(), 5)
            (first,) = await service.scan_due()
            assert await service.scan_due() == []
        finally:
            release.set()
        (frozen,) = await pending_list
        assert frozen["latest_run"] is None and frozen["next_run_at"] == moved["next_run_at"]
        (current,) = await plan_list(client)
        assert (
            current["latest_run"]["id"] == first and current["next_run_at"] != frozen["next_run_at"]
        )

        parallel = (
            await create(client, conv, key="delete-first", instruction="Should not run")
        ).json()
        clock.now += WEEK
        assert parallel["id"] in [
            row.id for row in await service.schedules.due_candidates(clock.now, limit=8)
        ]
        assert (await remove(client, "schedules", parallel["id"])).status_code == 204
        assert await service.schedules.claim_due(parallel["id"], clock.now) is None
        assert (await edit(client, path, {"instruction": "After trigger"})).status_code == 200
        assert (await run_detail(client, first))["task_snapshot"]["instruction"] == "Moved"
        evidence(
            "p25-schedule-interleaving", dict(before=frozen, after=current, deleted=parallel["id"])
        )


async def test_deleted_plan_keeps_queued_run_after_restart(tmp_path):
    clock = Clock()
    settings = await settings_for(tmp_path)
    model = FixtureModel()
    async with live_api(settings, clock=clock, model=model, embedded_worker=False) as (api, client):
        conv = await conversation(client)
        pdf = (await pdf_upload(client, paper("Scheduled attachment"))).json()["id"]
        args = {"instruction": "Export a report", "attachment_ids": [pdf]}
        plan = (await create(client, conv, **args)).json()
        clock.now = FRIDAY
        run_id = await api.state.service.schedules.claim_due(plan["id"], clock.now)
        queued = await run_detail(client, run_id)
        assert queued["state"] == "queued"
        assert (await remove(client, "schedules", plan["id"])).status_code == 204
        assert (await remove(client, "schedules", plan["id"])).status_code == 404
        assert await plan_list(client) == []
        replay = await create(client, conv, **args)
        assert replay.status_code == 409 and "deleted schedule" in replay.json()["detail"]
        async with api.state.store.engine.connect() as db:
            assert (
                await db.scalar(sa.select(tasks.c.id).where(tasks.c.id == plan["task_id"])) is None
            )
            assert await db.scalar(sa.select(deleted_schedule_keys.c.request_key)) == "weekly"
            active = await db.scalar(
                sa.select(runs.c.active_schedule_id).where(runs.c.id == run_id)
            )
            assert active is None
            assert (
                await db.scalar(sa.select(run_files.c.file_id).where(run_files.c.run_id == run_id))
                == pdf
            )

    async with live_api(settings, clock=clock, model=model) as (api, client):
        finished = await terminal(client, run_id)
        assert finished["state"] == "succeeded"
        assert finished["schedule_id"] == plan["id"] and finished["task_id"] == plan["task_id"]
        assert finished["task_snapshot"] == queued["task_snapshot"]
        assert model.questions[0].endswith("Export a report")
        assert await plan_list(client) == []
        trace = await persisted_events(api.state.store, run_id, after=1)
        assert trace[0]["seq"] == 2 and trace[-1]["data"]["state"] == "succeeded"
        artifact_id = finished["artifacts"][0]["id"]
        assert (await client.get(f"/files/{artifact_id}/content", headers=headers())).text == REPORT
        history = (await client.get(f"/conversations/{conv}/messages", headers=headers())).json()[
            "messages"
        ]
        assert history[-1]["task_snapshot"] == queued["task_snapshot"]
        assert (await create(client, conv, key="new-key", **args)).status_code == 201
        evidence(
            "p25-detached-run", dict(queued=queued, finished=finished, trace=trace, history=history)
        )


@pytest.mark.parametrize("running", [False, True])
async def test_active_run_blocks_conversation_delete_and_delete_first_blocks_submit(
    tmp_path, running
):
    started, release = asyncio.Event(), asyncio.Event()

    class HeldModel(StubModel):
        async def complete(self, request):
            started.set()
            await release.wait()
            return ModelResponse(text="Done")

    async with live_api(
        await settings_for(tmp_path), model=HeldModel(), embedded_worker=running
    ) as (_api, client):
        conv = await conversation(client)
        empty = await conversation(client)
        assert (await remove(client, "conversations", empty)).status_code == 204
        assert (await submit(client, empty, "Late submission")).status_code == 404
        accepted = await submit(client, conv, "Active", key="active-key")
        assert accepted.status_code == 202
        run_id = accepted.json()["run_id"]
        try:
            if running:
                await asyncio.wait_for(started.wait(), 5)
            plan = (await create(client, conv)).json()
            for other in ("user-a2", "user-b"):
                assert (await remove(client, "conversations", conv, other)).status_code == 404
            response = await remove(client, "conversations", conv)
            assert response.status_code == 409
            assert response.json()["code"] == "conversation_has_active_runs"
            assert (await plan_list(client)) == [plan]
            assert (await run_detail(client, run_id))["state"] == (
                "running" if running else "queued"
            )
        finally:
            release.set()


@pytest.mark.parametrize("action", ["edit", "delete"])
async def test_trigger_holds_its_snapshot_while_management_waits(tmp_path, monkeypatch, action):
    clock = Clock()
    async with live_api(await settings_for(tmp_path), clock=clock, model=FixtureModel()) as (
        api,
        client,
    ):
        service = api.state.service
        conv = await conversation(client)
        plan = (
            await create(client, conv, instruction="Committed trigger sees this instruction")
        ).json()
        clock.now = FRIDAY
        entered, released, managing = asyncio.Event(), asyncio.Event(), asyncio.Event()
        insert_run = service.store.insert_queued_run
        lock_owned = service.schedules._lock_owned

        async def gated_insert(*args, **kwargs):
            entered.set()
            await released.wait()
            return await insert_run(*args, **kwargs)

        async def entered_management(*args, **kwargs):
            managing.set()
            return await lock_owned(*args, **kwargs)

        monkeypatch.setattr(service.store, "insert_queued_run", gated_insert)
        monkeypatch.setattr(service.schedules, "_lock_owned", entered_management)
        triggering = asyncio.create_task(service.scan_due())
        try:
            await asyncio.wait_for(entered.wait(), 5)
            operation = (
                edit(client, plan["id"], {"instruction": "Later"})
                if action == "edit"
                else (remove(client, "schedules", plan["id"]))
            )
            management = asyncio.create_task(operation)
            await asyncio.wait_for(managing.wait(), 5)
            assert not management.done()
        finally:
            released.set()
        (run_id,) = await triggering
        assert (await management).status_code == (200 if action == "edit" else 204)
        assert (await terminal(client, run_id))["state"] == "succeeded"
        assert await service.scan_due() == []
        assert (await run_detail(client, run_id))["task_snapshot"]["instruction"] == (
            "Committed trigger sees this instruction"
        )


@pytest.mark.parametrize("first", ["submit", "delete"])
async def test_conversation_delete_and_run_submission_serialize(tmp_path, monkeypatch, first):
    async with live_api(await settings_for(tmp_path), embedded_worker=False) as (api, client):
        conv = await conversation(client)
        store = api.state.store
        held, release, second_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        conversation_lock = store._conversation
        first_hook = "insert_queued_run" if first == "submit" else "record_deleted_schedule_keys"
        run_first_operation = getattr(store, first_hook)

        async def hold_first(*args, **kwargs):
            held.set()
            await release.wait()
            return await run_first_operation(*args, **kwargs)

        async def watch_conversation_lock(*args, **kwargs):
            if held.is_set():
                second_entered.set()
            return await conversation_lock(*args, **kwargs)

        monkeypatch.setattr(store, first_hook, hold_first)
        monkeypatch.setattr(store, "_conversation", watch_conversation_lock)

        async def submission():
            return await submit(client, conv, "A racing message")

        async def deletion():
            return await remove(client, "conversations", conv)

        first_request, second_request = (
            (submission, deletion)
            if first == "submit"
            else (
                deletion,
                submission,
            )
        )
        primary = asyncio.create_task(first_request())
        try:
            await asyncio.wait_for(held.wait(), 5)
            secondary = asyncio.create_task(second_request())
            await asyncio.wait_for(second_entered.wait(), 5)
            assert not secondary.done()
        finally:
            release.set()
        one, two = await asyncio.gather(primary, secondary)
        assert (one.status_code, two.status_code) == (
            (202, 409) if first == "submit" else (204, 404)
        )


async def test_legacy_schedule_reads_its_owned_markdown_attachment(tmp_path):
    clock = Clock()
    report_id = None

    def respond(request):
        if any(message["role"] == "tool" for message in request["messages"]):
            return output("Report processed.")
        if report_id is not None:
            return call("read_document", {"file_id": report_id}, "read-scheduled-report")
        return call("create_report", {"title": "Findings", "markdown": REPORT}, "export")

    model = WireModel(respond)
    async with live_api(await settings_for(tmp_path), clock=clock, model=model) as (api, client):
        source, target = await conversation(client), await conversation(client)
        _, report_id = await artifact(client, source)
        foreign = await conversation(client, "user-a2")
        denied = await client.post(
            "/schedules",
            json=schedule_body(foreign, attachment_ids=[report_id]),
            headers=headers("user-a2", "foreign-report"),
        )
        assert denied.status_code == 404
        assert denied.json()["code"] == "attachment_unavailable"
        plan = await create(client, target, attachment_ids=[report_id])
        assert plan.status_code == 201 and plan.json()["attachment_ids"] == [report_id]
        model.requests.clear()

        clock.now = FRIDAY
        (run_id,) = await api.state.service.scan_due()
        result = await terminal(client, run_id)
        assert result["state"] == "succeeded", result.get("error")
        assert result["schedule_id"] == plan.json()["id"]
        first, final = model.requests
        (inventory,) = [
            json.loads(message["content"].split(ATTACHMENT_METADATA, 1)[1])
            for message in first["messages"]
            if ATTACHMENT_METADATA in (message["content"] or "")
        ]
        assert inventory == [
            {"id": report_id, "name": "Findings.md", "media_type": "text/markdown"}
        ]
        (tool_message,) = [message for message in final["messages"] if message["role"] == "tool"]
        assert tool_message["tool_call_id"] == "read-scheduled-report"
        assert json.loads(tool_message["content"])["result"]["text"] == REPORT
        events = await persisted_events(api.state.store, run_id)
        assert events[-1]["type"] == "run.finished" and events[-1]["data"]["state"] == "succeeded"
        model.requests.clear()
        rerun = await client.post(f"/runs/{run_id}/rerun", headers=headers(key="rerun-markdown"))
        assert rerun.status_code == 202, rerun.text
        reran = await terminal(client, rerun.json()["run_id"])
        assert reran["state"] == "succeeded", reran.get("error")
        assert reran["trigger"] == "rerun" and reran["attachment_ids"] == [report_id]
        rerun_first, rerun_final = model.requests
        (rerun_inventory,) = [
            json.loads(message["content"].split(ATTACHMENT_METADATA, 1)[1])
            for message in rerun_first["messages"]
            if ATTACHMENT_METADATA in (message["content"] or "")
        ]
        assert rerun_inventory == [
            {"id": report_id, "name": "Findings.md", "media_type": "text/markdown"}
        ]
        (rerun_tool,) = [
            message for message in rerun_final["messages"] if message["role"] == "tool"
        ]
        assert json.loads(rerun_tool["content"])["result"]["text"] == REPORT


@pytest.mark.parametrize("delete_after_trigger", [False, True])
async def test_schedule_reads_remaining_pdf_when_report_deleted(
    tmp_path, monkeypatch, delete_after_trigger
):
    clock = Clock()
    pdf = None

    def respond(request):
        if any(message["role"] == "tool" for message in request["messages"]):
            return output("Finished.")
        if pdf is None:
            return call("create_report", {"title": "Withdrawn", "markdown": REPORT}, "export")
        return call("read_document", {"file_id": pdf}, "read-remaining")

    model = WireModel(respond)
    async with live_api(await settings_for(tmp_path), clock=clock, model=model) as (api, client):
        source, target = await conversation(client), await conversation(client)
        _, report = await artifact(client, source)
        pdf = (await pdf_upload(client, paper("Remaining evidence"))).json()["id"]
        plan = await create(client, target, attachment_ids=[report, pdf])
        assert plan.status_code == 201, plan.text
        model.requests.clear()

        async def paused(*args, **kwargs):
            return None

        with monkeypatch.context() as patch:
            patch.setattr(api.state.store, "claim_run", paused)
            if not delete_after_trigger:
                assert (await remove(client, "conversations", source)).status_code == 204
            clock.now = FRIDAY
            (run_id,) = await api.state.service.scan_due()
            assert (await run_detail(client, run_id))["state"] == "queued"
            if delete_after_trigger:
                assert (await remove(client, "conversations", source)).status_code == 204
            async with api.state.store.engine.connect() as db:
                snapshot = await db.scalar(
                    sa.select(runs.c.snapshot_attachment_ids).where(runs.c.id == run_id)
                )
                assert set(snapshot) == {report, pdf}
                assert (
                    await db.scalars(
                        sa.select(run_files.c.file_id).where(run_files.c.run_id == run_id)
                    )
                ).all() == [pdf]

        result = await terminal(client, run_id)
        assert result["state"] == "succeeded", result.get("error")
        assert result["schedule_id"] == plan.json()["id"]
        first, final = model.requests
        for request in (first, final):
            assert request["messages"][0]["content"].count(SCHEDULE_ATTACHMENT_WARNING) == 1
            assert report not in str(request) and "Withdrawn.md" not in str(request)
        (inventory,) = [
            json.loads(message["content"].split(PDF_METADATA, 1)[1])
            for message in first["messages"]
            if PDF_METADATA in (message["content"] or "")
        ]
        assert [item["id"] for item in inventory] == [pdf]
        (tool,) = [message for message in final["messages"] if message["role"] == "tool"]
        assert "Remaining evidence" in json.loads(tool["content"])["result"]["pages"][0]["text"]
        (active,) = await plan_list(client)
        assert active["enabled"] and active["disabled_reason"] is None
        assert active["next_run_at"] == "2026-01-09T01:00:00Z"


async def test_delete_conversation_removes_its_report_references_and_keeps_other_history(tmp_path):
    clock = Clock()
    settings = await settings_for(tmp_path)
    async with live_api(settings, clock=clock, model=FixtureModel()) as (api, client):
        store = api.state.store
        left, right = await conversation(client), await conversation(client)
        upload = (await pdf_upload(client, paper("Shared input"))).json()["id"]
        _, other_report = await artifact(client, right, [upload])
        plan = (
            await create(
                client, left, instruction="Export a report", attachment_ids=[upload, other_report]
            )
        ).json()
        clock.now = FRIDAY
        (run_id,) = await api.state.service.scan_due()
        result = await terminal(client, run_id)
        assert result["schedule_id"] == plan["id"]
        assert result["state"] == "succeeded", result.get("error")
        report = result["artifacts"][0]["id"]
        old_trace = await persisted_events(api.state.store, run_id)
        assert old_trace[-1]["type"] == "run.finished"
        left_report = await selected_key(store, report)
        assert store.workspace.objects.data[left_report].decode() == REPORT
        a_chat = await submit(client, left, "Continue", key="left-key")
        assert (await terminal(client, a_chat.json()["run_id"]))["state"] == "succeeded"
        b_chat = await submit_paper(client, right, "Reference this report", [report])
        assert (await terminal(client, b_chat))["state"] == "succeeded"
        await create(client, right, key="other-plan", attachment_ids=[report])
        async with store.transaction() as db:
            earliest = await db.scalar(
                sa.select(sa.func.min(messages.c.position)).where(
                    messages.c.conversation_id == left,
                )
            )
            await db.execute(
                context_checkpoints.insert().values(
                    id="checkpoint-left",
                    tenant_id="tenant-a",
                    user_id="user-a",
                    conversation_id=left,
                    policy="rolling-v1",
                    summary="Fixture",
                    covered_through=earliest,
                    reference_through=earliest,
                    file_ids=[],
                )
            )
        assert (await remove(client, "conversations", left)).status_code == 204
        assert (await remove(client, "conversations", left)).status_code == 404
        for resource in (
            f"/conversations/{left}/messages",
            f"/conversations/{left}/stream?stream_version=3",
            f"/runs/{run_id}",
            f"/runs/{run_id}/trace",
            f"/files/{report}/content",
        ):
            assert (await client.get(resource, headers=headers())).status_code == 404
        assert (await client.get(f"/files/{upload}/content", headers=headers())).status_code == 200
        assert (
            await client.get(f"/files/{other_report}/content", headers=headers())
        ).text == REPORT
        assert {
            row["id"] for row in (await client.get("/files", headers=headers())).json()["files"]
        } == {
            upload,
            other_report,
        }
        (remaining,) = await plan_list(client)
        assert remaining["conversation_id"] == right and remaining["attachment_ids"] == [report]
        assert remaining["enabled"] and remaining["disabled_reason"] is None
        right_messages = (
            await client.get(f"/conversations/{right}/messages", headers=headers())
        ).json()["messages"]
        assert len(right_messages) == 4
        assert right_messages[-2]["content"] == "Reference this report"
        assert "attachment_ids" not in right_messages[-2]
        await store.workspace.cleanup.collect_deleted()
        assert left_report not in store.workspace.objects.data
        async with store.engine.connect() as db:
            for table in (runs, messages, context_checkpoints, tasks, schedules):
                assert (
                    await db.scalar(
                        sa.select(sa.func.count())
                        .select_from(table)
                        .where(
                            table.c.conversation_id == left,
                        )
                    )
                    == 0
                )
            for table in (steps, events_table, idempotency_keys):
                assert (
                    await db.scalar(
                        sa.select(sa.func.count())
                        .select_from(table)
                        .where(
                            table.c.run_id.in_([run_id, a_chat.json()["run_id"]]),
                        )
                    )
                    == 0
                )
            for refs in (message_files, run_files, task_files):
                assert (
                    await db.scalar(
                        sa.select(sa.func.count())
                        .select_from(refs)
                        .where(
                            sa.or_(refs.c.conversation_id == left, refs.c.file_id == report),
                        )
                    )
                    == 0
                )
            assert (
                await db.scalar(
                    sa.select(sa.func.count())
                    .select_from(file_objects)
                    .where(file_objects.c.state == "cleanup")
                )
                == 0
            )
        evidence(
            "p25-conversation-deletion",
            dict(
                deleted=left,
                old_run=run_id,
                retained=right,
                messages=right_messages,
                plans=[remaining],
            ),
        )

    async with live_api(settings, clock=clock, model=FixtureModel()) as (_api, client):
        assert (await client.get(f"/conversations/{left}", headers=headers())).status_code == 404
        assert (await client.get(f"/runs/{run_id}", headers=headers())).status_code == 404
        assert (await client.get(f"/runs/{run_id}/trace", headers=headers())).status_code == 404
        assert (
            await client.get(f"/files/{other_report}/content", headers=headers())
        ).text == REPORT


async def test_report_cleanup_is_transactional_and_recovered_after_restart(tmp_path, monkeypatch):
    settings = await settings_for(tmp_path, file_quota_bytes=len(REPORT.encode()))
    async with live_api(settings, model=FixtureModel()) as (api, client):
        store = api.state.store
        conv, target = await conversation(client), await conversation(client)
        old_run, report = await artifact(client, conv)
        key = await selected_key(store, report)
        data = store.workspace.objects.data

        async def fail_at_commit(_db, _where):
            raise RuntimeError("simulate deletion failure after removing metadata")

        with monkeypatch.context() as fault:
            fault.setattr(store, "record_deleted_schedule_keys", fail_at_commit)
            assert (await remove(client, "conversations", conv)).status_code == 500
        assert (await client.get(f"/files/{report}/content", headers=headers())).text == REPORT
        assert data[key] == REPORT.encode()
        assert (await run_detail(client, old_run))["state"] == "succeeded"
        async with store.engine.connect() as db:
            assert (
                await db.scalar(
                    sa.select(sa.func.count())
                    .select_from(file_objects)
                    .where(file_objects.c.state == "cleanup")
                )
                == 0
            )

        # Stop background cleanup deterministically so logical deletion and worker recovery
        # are separated without monkeypatching the HTTP handler path.
        api.state.worker.cleaner.cancel()
        await asyncio.gather(api.state.worker.cleaner, return_exceptions=True)
        assert (await remove(client, "conversations", conv)).status_code == 204
        assert (await client.get(f"/files/{report}/content", headers=headers())).status_code == 404
        assert data[key] == REPORT.encode()
        async with store.engine.connect() as db:
            assert await db.scalar(
                sa.select(file_objects.c.size_bytes).where(file_objects.c.state == "cleanup")
            ) == len(REPORT.encode())
            assert await quota.balance(db, auth()) == (len(REPORT.encode()),) * 2
        blocked = await submit_paper(client, target, "Export a report")
        result = await terminal(client, blocked)
        assert result["state"] == "succeeded" and not result.get("artifacts")
        assert not any(
            e["type"] == "artifact.created"
            for e in await persisted_events(api.state.store, blocked)
        )
        async with store.engine.connect() as db:
            output = await db.scalar(
                sa.select(result_text())
                .select_from(steps)
                .where(steps.c.run_id == blocked, steps.c.tool_name == "create_report")
            )
            assert "file_quota_exceeded" in output
            assert await quota.balance(db, auth()) == (len(REPORT.encode()),) * 2

    async with live_api(settings, model=FixtureModel()) as (api, client):
        async with asyncio.timeout(5):
            while True:
                async with api.state.store.engine.connect() as db:
                    jobs = await db.scalar(
                        sa.select(sa.func.count())
                        .select_from(file_objects)
                        .where(file_objects.c.state == "cleanup")
                    )
                if jobs == 0:
                    break
                await asyncio.sleep(0.025)
        assert key not in data
        async with api.state.store.engine.connect() as db:
            assert await quota.balance(db, auth()) == (0, 0)
        _, new_report = await artifact(client, target)
        assert (await client.get(f"/files/{new_report}/content", headers=headers())).text == REPORT
        evidence(
            "p25-cleanup-recovery",
            dict(deleted=report, replacement=new_report, bytes=len(REPORT.encode())),
        )


async def test_schedule_history_survives_restart_and_schedule_removal(tmp_path):
    settings, clock = await settings_for(tmp_path), Clock()
    async with live_api(settings, clock=clock, model=FixtureModel()) as (api, client):
        conv = await conversation(client)
        old = (await create(client, conv, instruction="P2 stored instruction")).json()
        clock.now = FRIDAY
        (run_id,) = await api.state.service.scan_due()
        original = await terminal(client, run_id)
        trace = await persisted_events(api.state.store, run_id)
        async with api.state.store.engine.connect() as db:
            assert (
                await db.scalar(sa.select(runs.c.active_schedule_id).where(runs.c.id == run_id))
                == old["id"]
            )
    async with live_api(settings, clock=clock, model=FixtureModel()) as (api, client):
        assert await run_detail(client, run_id) == original
        assert await persisted_events(api.state.store, run_id) == trace
        assert (await remove(client, "schedules", old["id"])).status_code == 204
        assert await run_detail(client, run_id) == original


@pytest.mark.skipif(os.getenv("P25_BROWSER_ACCEPTANCE") != "1", reason="Requires headless Chromium")
async def test_browser_edit_delete_and_refresh(tmp_path):
    settings, clock = await settings_for(tmp_path), Clock()
    original = "Original Friday update"
    async with live_api(settings, clock=clock, model=FixtureModel(), local_frontend=True) as (
        api,
        client,
    ):
        deleted, retained = await conversation(client), await conversation(client)
        assert (
            await create(
                client, deleted, instruction=original, timezone="Etc/UTC", local_time="01:00"
            )
        ).status_code == 201
        clock.now = FRIDAY
        (run_id,) = await api.state.service.scan_due()
        assert (await terminal(client, run_id))["state"] == "succeeded"
        process = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/conversation-lifecycle.mjs"),
            str(client.base_url.copy_with(path="/")),
            str(tmp_path),
            deleted,
            retained,
            original,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(90):
                stdout, stderr = await process.communicate()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode == 0, stderr.decode("utf-8", errors="replace")
        result = json.loads(stdout)
        assert (
            result["refreshed"] and result["retained"] == retained and result["deleted"] == deleted
        )
        assert (await client.get(f"/conversations/{deleted}", headers=headers())).status_code == 404
        assert (
            await client.get(f"/conversations/{retained}", headers=headers())
        ).status_code == 200
        evidence("p25-browser", result)
