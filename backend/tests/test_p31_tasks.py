import asyncio
import json
import os

import pytest
import sqlalchemy as sa
from app.db.context_history import ROLLING_VERSION
from app.db.schema import (
    context_checkpoints,
    conversations,
    memberships,
    messages,
    run_files,
    runs,
    schedules,
    task_proposals,
    tasks,
)
from app.db.store import new_id, timestamp
from app.task_proposals import TaskProposalService
from app.tasks import fingerprint
from conftest import (
    ROOT,
    RecordingModel,
    auth,
    chat_chunk,
    conversation,
    headers,
    sse_response,
    submit,
    wait_run,
)
from test_p1_documents import run_events, submit_paper
from test_p1_files import live_api, paper, pdf_upload
from test_p1_schedules import FRIDAY, START, WEEK, Clock
from test_p2_context import WireModel, configured, events_of, is_summary, output, seed
from test_p25_lifecycle import settings_for

SOURCE = "Propose an independent comparison"
UNRELATED = "SOURCE_HISTORY_SENTINEL"
INSTRUCTION = "Compare Alpha.pdf and Beta.pdf for experimental conditions. Export a report."
REPORT = "# Experimental conditions\n\nAlpha and Beta used different sample sizes.\n"


def proposal_body(**changes):
    return {
        "title": "Compare the experiments",
        "instruction": INSTRUCTION,
        "mode": "immediate",
    } | changes


class TaskModel(RecordingModel):
    def __init__(self, attachments=()):
        super().__init__()
        self.parameters = proposal_body(attachment_ids=list(attachments))

    def respond(self, request):
        body = json.loads(request.content)
        self.requests.append(body)
        if is_summary(body):
            return output("Earlier discussion covered independent examples.")
        messages = body["messages"]
        latest = next(item["content"] for item in reversed(messages) if item["role"] == "user")
        tool = next((item for item in reversed(messages) if item["role"] == "tool"), None)
        if tool and latest == SOURCE:
            outcome = json.loads(tool["content"])["result"]
            if "error" in outcome:
                return output("These attachments do not support task creation.")
            assert outcome["status"] == "pending"
            return sse_response(
                [
                    chat_chunk({"content": "Task draft is pending review."}),
                    chat_chunk(finish="stop"),
                ]
            )
        if latest == SOURCE:
            assert any(tool["function"]["name"] == "create_task" for tool in body["tools"])
            name, arguments = "create_task", self.parameters
        elif "Export a report" in latest and tool is None:
            name, arguments = "create_report", {"title": "Conditions", "markdown": REPORT}
        else:
            response = (
                "Comparison finished." if "Export a report" in latest else f"Handled: {latest}"
            )
            return sse_response([chat_chunk({"content": response}), chat_chunk(finish="stop")])
        delta = {
            "tool_calls": [
                {
                    "index": 0,
                    "id": f"fixture-{name}",
                    "type": "function",
                    "function": {"name": name, "arguments": json.dumps(arguments)},
                }
            ]
        }
        return sse_response([chat_chunk(delta), chat_chunk(finish="tool_calls")])


async def counts(api):
    async with api.state.store.engine.connect() as db:
        return tuple(
            [
                await db.scalar(sa.select(sa.func.count()).select_from(table))
                for table in (
                    conversations,
                    tasks,
                    schedules,
                    runs,
                    task_proposals,
                )
            ]
        )


async def legacy_form_draft(store, key, **params):
    """A pending row saved by the retired manual draft endpoint."""
    owner = auth()
    body = proposal_body(attachment_ids=[], **params)
    async with store.transaction() as db:
        draft_id = new_id("proposal")
        await db.execute(
            task_proposals.insert().values(
                id=draft_id,
                tenant_id=owner.tenant_id,
                user_id=owner.user_id,
                parameters=body,
                request_fingerprint=fingerprint(body),
                request_key=key,
                revision=1,
                status="pending",
                created_at=timestamp(),
            )
        )
    return draft_id


async def act(client, proposal_id, action="confirm", revision=1, user="user-a"):
    return await client.post(
        f"/task-proposals/{proposal_id}/{action}",
        json={"revision": revision},
        headers=headers(user),
    )


async def by_source(client, source):
    response = await client.get(
        "/task-proposals", params={"conversation_id": source}, headers=headers()
    )
    assert response.status_code == 200, response.text
    return response.json()["proposals"]


async def propose(client, source, refs=()):
    run_id = await submit_paper(client, source, SOURCE, refs)
    assert (await wait_run(client, run_id))["state"] == "succeeded"
    (draft,) = await by_source(client, source)
    return run_id, draft


async def test_model_proposal_replay_context_and_report(tmp_path, monkeypatch):
    propose_tool = TaskProposalService.propose_from_tool

    async def repeated(self, body, context):
        created = await propose_tool(self, body, context)
        assert await propose_tool(self, body, context) == created
        return created

    monkeypatch.setattr(TaskProposalService, "propose_from_tool", repeated)
    model = TaskModel()
    async with live_api(await settings_for(tmp_path), model=model) as (api, client):
        source = await conversation(client)
        ordinary = await submit(client, source, UNRELATED)
        assert (await wait_run(client, ordinary.json()["run_id"]))["state"] == "succeeded"
        assert await counts(api) == (1, 0, 0, 1, 0)

        refs = []
        for name in ("Alpha.pdf", "Beta.pdf", "Outside.pdf"):
            upload = await pdf_upload(client, paper(name), name=name, key=name)
            assert upload.status_code == 201, upload.text
            refs.append(upload.json()["id"])
        first_two, other = refs[:2], refs[2]
        model.parameters["attachment_ids"] = first_two
        run_id, draft = await propose(client, source, first_two)
        proposal_id = draft["id"]
        assert draft["status"] == "pending"
        assert {item["name"] for item in draft["attachments"]} == {"Alpha.pdf", "Beta.pdf"}
        assert await counts(api) == (1, 0, 0, 2, 1)
        (event,) = [
            event for event in await run_events(client, run_id) if event["type"] == "task.proposed"
        ]
        assert event["data"] == {"proposal_id": proposal_id}
        replay = await run_events(client, run_id, after=event["seq"] - 1)
        assert replay[0] == event
        assert replay == await run_events(client, run_id, after=event["seq"] - 1)

        path = f"/task-proposals/{proposal_id}"
        for user in ("user-a2", "user-b"):
            assert (await client.get(path, headers=headers(user))).status_code == 404
            assert (await act(client, proposal_id, user=user)).status_code == 404
        outsider = await client.patch(
            path,
            json={
                "revision": 1,
                "parameters": proposal_body(attachment_ids=[other]),
            },
            headers=headers(),
        )
        assert outsider.status_code == 409 and outsider.json()["code"] == "task_file_unavailable"
        edited = await client.patch(
            path,
            json={
                "revision": 1,
                "parameters": proposal_body(
                    attachment_ids=first_two, instruction=INSTRUCTION + " Use a table."
                ),
            },
            headers=headers(),
        )
        assert edited.status_code == 200 and edited.json()["revision"] == 2
        assert (await act(client, proposal_id)).json()["code"] == "task_proposal_revision"

        claim = api.state.store.claim_run

        async def paused(*_args):
            return None

        monkeypatch.setattr(api.state.store, "claim_run", paused)
        async with client.stream(
            "POST", f"{path}/confirm", json={"revision": 2}, headers=headers()
        ) as response:
            assert response.status_code == 200
        assert await counts(api) == (2, 1, 0, 3, 1)
        confirmed, duplicate = await asyncio.gather(
            *(act(client, proposal_id, revision=2) for _ in range(2))
        )
        assert confirmed.json() == duplicate.json()
        result = confirmed.json()
        target, execution = result["conversation_id"], result["run_id"]
        assert (await client.get(f"/runs/{execution}", headers=headers())).json()[
            "state"
        ] == "queued"
        monkeypatch.setattr(api.state.store, "claim_run", claim)
        completed = await wait_run(client, execution)
        assert completed["state"] == "succeeded" and completed["trigger"] == "task"
        upload = await client.get(
            f"/files/{completed['artifacts'][0]['id']}/content", headers=headers()
        )
        assert upload.text == REPORT
        (first_request,) = [
            request
            for request in model.requests
            if any(
                message["content"] == INSTRUCTION + " Use a table."
                for message in request["messages"]
                if message["role"] == "user"
            )
            and not any(message["role"] == "tool" for message in request["messages"])
        ]
        wire = json.dumps(first_request["messages"])
        assert UNRELATED not in wire and source not in wire and other not in wire
        assert all(file_id in wire for file_id in first_two)
        users = [m["content"] for m in first_request["messages"] if m["role"] == "user"]
        assert users[-1] == INSTRUCTION + " Use a table." and SOURCE not in users
        assert (await by_source(client, source))[0]["target_available"] is True
        assert (await client.get(f"/conversations/{target}/task-runs", headers=headers())).json()[
            "runs"
        ][0]["id"] == execution

        assert (
            await client.patch(
                f"/tasks/{result['task_id']}",
                json={"attachment_ids": [], "instruction": "Compare something else next time"},
                headers=headers(),
            )
        ).status_code == 200
        replay = await client.post(
            f"/runs/{execution}/rerun", headers=headers(key="old-attachments")
        )
        assert replay.status_code == 202 and replay.json()["run_id"] != execution
        retried = await wait_run(client, replay.json()["run_id"])
        assert retried["state"] == "succeeded" and set(retried["attachment_ids"]) == set(first_two)

        question = "Follow up on the comparison"
        followup = await submit(client, target, question)
        assert (await wait_run(client, followup.json()["run_id"]))["state"] == "succeeded"
        (followup_request,) = [
            item["messages"]
            for item in model.requests
            if item["messages"][-1]["content"] == question
        ]
        followup_wire = json.dumps(followup_request)
        assert all(file_id in followup_wire for file_id in first_two)
        assert "Comparison finished." in followup_wire and UNRELATED not in followup_wire
        assert INSTRUCTION + " Use a table." in followup_wire
        assert "Compare something else next time" not in followup_wire

        async with api.state.store.transaction() as db:
            covered = await db.scalar(
                sa.select(messages.c.position).where(
                    messages.c.run_id == retried["id"],
                    messages.c.role == "assistant",
                )
            )
            await db.execute(
                context_checkpoints.insert().values(
                    id="compacted-task-fixture",
                    tenant_id="tenant-a",
                    user_id="user-a",
                    conversation_id=target,
                    policy=ROLLING_VERSION,
                    summary="A comparison finished.",
                    covered_through=covered,
                    reference_through=covered,
                    file_ids=sorted(first_two),
                )
            )
        after = await submit(
            client, target, "What was the comparison instruction after compaction?"
        )
        after_id = after.json()["run_id"]
        assert (await wait_run(client, after_id))["state"] == "succeeded"
        (stats,) = events_of(await run_events(client, after_id), "context.stats")
        assert stats["checkpoint_id"] == "compacted-task-fixture"
        assert INSTRUCTION + " Use a table." in json.dumps(model.requests[-1]["messages"])

        assert (
            await client.delete(f"/conversations/{target}", headers=headers())
        ).status_code == 204
        unavailable = (await client.get(path, headers=headers())).json()
        assert unavailable["status"] == "confirmed" and unavailable["target_available"] is False
        assert (await act(client, proposal_id, revision=2)).json()["run_id"] == execution
        assert await counts(api) == (1, 0, 0, 2, 1)


@pytest.mark.parametrize(
    "history_sizes", [(300,) * 3, (1_000,) * 4], ids=["waterline", "hard-limit"]
)
async def test_create_task_is_budgeted_before_compaction_in_small_window(tmp_path, history_sizes):
    settings = await settings_for(tmp_path)
    async with live_api(configured(settings, 18_000), model=WireModel()) as (_api, client):
        conversation_id = await conversation(client)
        await seed(client, conversation_id, history_sizes)

    model = TaskModel()
    async with live_api(configured(settings, 8_000, memory_enabled=True), model=model) as (
        _api,
        client,
    ):
        run_id, proposal = await propose(client, conversation_id)
        assert proposal["status"] == "pending"
        events = await run_events(client, run_id)
        first, *_ = events_of(events, "context.stats")
        assert first["candidate_input_tokens"] >= first["waterline_tokens"] == 6_400
        if len(history_sizes) == 3:
            assert first["candidate_input_tokens"] == first["estimated_input_tokens"]
            assert first["compression_reason"] == "no_compressible_history"
        else:
            assert first["candidate_input_tokens"] > first["input_limit_tokens"]
            assert first["checkpoint_committed"] and first["compression_reason"] == "committed"
        assert first["estimated_input_tokens"] <= first["input_limit_tokens"]
        first_business = next(body for body in model.requests if not is_summary(body))
        assert "create_task" in {tool["function"]["name"] for tool in first_business["tools"]}


async def test_task_proposals_reject_markdown_and_allow_removing_old_invalid_attachment(tmp_path):
    model = TaskModel()
    async with live_api(await settings_for(tmp_path), model=model) as (api, client):
        source = await conversation(client)
        exported = await submit(client, source, "Export a report for the attachment test")
        report_run = await wait_run(client, exported.json()["run_id"])
        assert report_run["state"] == "succeeded"
        (report,) = report_run["artifacts"]
        assert report["media_type"] == "text/markdown"
        invalid = proposal_body(attachment_ids=[report["id"]])
        retired = await client.post("/task-proposals", json=invalid, headers=headers(key="old"))
        assert retired.status_code == 405
        assert await counts(api) == (1, 0, 0, 1, 0)

        model.parameters = invalid
        proposed = await submit_paper(client, source, SOURCE, invalid["attachment_ids"])
        handled = await wait_run(client, proposed)
        assert handled["state"] == "succeeded"
        tool_step = (await api.state.store.list_steps(proposed))[1]
        assert json.loads(tool_step["output"])["result"]["error"]["code"] == "task_attachment_type"
        assert await by_source(client, source) == []

        draft_id = await legacy_form_draft(api.state.store, "old-draft")
        path = f"/task-proposals/{draft_id}"
        denied = await client.patch(
            path, json={"revision": 1, "parameters": invalid}, headers=headers()
        )
        assert denied.status_code == 422 and denied.json()["code"] == "task_attachment_type"
        async with api.state.store.transaction() as db:
            await db.execute(
                task_proposals.update()
                .where(task_proposals.c.id == draft_id)
                .values(parameters=invalid)
            )
        old = (await client.get(path, headers=headers())).json()
        assert old["attachments"] == [
            {"id": report["id"], "name": report["name"], "available": False}
        ]
        denied = await act(client, draft_id)
        assert denied.status_code == 422 and denied.json()["code"] == "task_attachment_type"
        assert await counts(api) == (1, 0, 0, 2, 1)

        edited = await client.patch(
            path, json={"revision": 1, "parameters": proposal_body()}, headers=headers()
        )
        assert edited.status_code == 200
        confirmed = (await act(client, draft_id, revision=edited.json()["revision"])).json()
        assert (await wait_run(client, confirmed["run_id"]))["state"] == "succeeded"
        denied = await client.patch(
            f"/tasks/{confirmed['task_id']}",
            json={"attachment_ids": [report["id"]]},
            headers=headers(),
        )
        assert denied.status_code == 422 and denied.json()["code"] == "task_attachment_type"


async def test_weekly_manual_versions_and_reruns(tmp_path):
    clock, model = Clock(), TaskModel()
    async with live_api(await settings_for(tmp_path), clock=clock, model=model) as (api, client):
        weekly = {"weekday": 5, "local_time": "09:00", "timezone": "Asia/Shanghai"}
        params = {"mode": "weekly", "weekly": weekly, "instruction": "Original weekly instruction"}
        model.parameters = proposal_body(**params)
        _, draft = await propose(client, await conversation(client))
        assert draft["next_run_at"] == "2026-01-02T01:00:00Z"
        service = api.state.service
        clock.now = FRIDAY
        assert await service.scan_due() == []
        clock.now = START
        confirmed = (await act(client, draft["id"])).json()
        after_confirmation = len(model.requests)
        target, task_id, schedule_id = (
            confirmed[key] for key in ("conversation_id", "task_id", "schedule_id")
        )
        assert "run_id" not in confirmed and await counts(api) == (2, 1, 1, 1, 1)
        conversation_info = (await client.get(f"/conversations/{target}", headers=headers())).json()
        assert conversation_info["tasks"][0]["schedule"]["id"] == schedule_id
        prior = await submit(client, target, "Original target history")
        assert (await wait_run(client, prior.json()["run_id"]))["state"] == "succeeded"
        clock.now = FRIDAY
        (first,) = await service.scan_due()
        assert await service.scan_due() == []
        assert (await wait_run(client, first))["task_snapshot"]["instruction"] == params[
            "instruction"
        ]

        later = await submit(client, target, "LATER_HISTORY_SENTINEL")
        await wait_run(client, later.json()["run_id"])
        task_path = f"/tasks/{task_id}"
        assert (
            await client.patch(
                task_path, json={"instruction": "Edited task definition"}, headers=headers()
            )
        ).status_code == 200
        manual = await client.post(f"{task_path}/runs", headers=headers(key="operation"))
        duplicate = await client.post(f"{task_path}/runs", headers=headers(key="operation"))
        assert manual.status_code == duplicate.status_code == 202
        assert manual.json()["run_id"] == duplicate.json()["run_id"]
        manual_run = await wait_run(client, manual.json()["run_id"])
        assert (
            manual_run["trigger"] == "task"
            and manual_run["task_snapshot"]["instruction"] == "Edited task definition"
        )
        assert (await client.get(task_path, headers=headers())).json()["schedule"][
            "next_run_at"
        ] == "2026-01-09T01:00:00Z"

        clock.now += WEEK
        (second,) = await service.scan_due()
        assert await service.scan_due() == []
        assert (await wait_run(client, second))["task_snapshot"][
            "instruction"
        ] == "Edited task definition"
        rerun = await client.post(f"/runs/{first}/rerun", headers=headers(key="operation"))
        assert rerun.status_code == 202, rerun.text
        repeated = await client.post(f"/runs/{first}/rerun", headers=headers(key="operation"))
        assert repeated.json()["run_id"] == rerun.json()["run_id"]
        mismatch = await client.post(f"/runs/{second}/rerun", headers=headers(key="operation"))
        assert mismatch.status_code == 409 and mismatch.json()["code"] == "idempotency_conflict"
        result = await wait_run(client, rerun.json()["run_id"])
        assert result["rerun_of_run_id"] == first and result["trigger"] == "rerun"
        assert result["task_snapshot"]["instruction"] == params["instruction"]
        original, repeated = [
            r["messages"]
            for r in model.requests[after_confirmation:]
            if params["instruction"] in r["messages"][-1]["content"]
        ]
        assert original == repeated
        assert "Original target history" in json.dumps(
            repeated
        ) and "LATER_HISTORY_SENTINEL" not in json.dumps(repeated)
        history = (await client.get(task_path, headers=headers())).json()["runs"]
        assert {r["id"] for r in history} == {first, second, manual_run["id"], result["id"]}
        assert {r["conversation_id"] for r in history} == {target}
        assert (
            await client.delete(f"/conversations/{target}", headers=headers())
        ).status_code == 204


async def test_revoked_inputs_confirm_race_and_source_cleanup(tmp_path):
    model = TaskModel()
    async with live_api(await settings_for(tmp_path), model=model) as (api, client):
        source = await conversation(client)
        upload = await pdf_upload(client, paper("Attachment"))
        file_id = upload.json()["id"]
        model.parameters["attachment_ids"] = [file_id]
        source_run, drafted = await propose(client, source, [file_id])
        draft_id = drafted["id"]
        async with api.state.store.transaction() as db:
            await db.execute(run_files.delete().where(run_files.c.run_id == source_run))
            await db.execute(
                memberships.update()
                .where(memberships.c.user_id == "user-a")
                .values(status="inactive")
            )
        assert (await act(client, draft_id)).status_code == 401
        async with api.state.store.transaction() as db:
            await db.execute(
                memberships.update()
                .where(memberships.c.user_id == "user-a")
                .values(status="active")
            )
        denied = await act(client, draft_id)
        assert denied.status_code == 409 and denied.json()["code"] == "task_file_unavailable"
        assert (await by_source(client, source))[0]["status"] == "pending"
        assert await counts(api) == (1, 0, 0, 1, 1)

        model.parameters["attachment_ids"] = []
        second_run = await submit_paper(client, source, SOURCE, [])
        await wait_run(client, second_run)
        third_run = await submit_paper(client, source, SOURCE, [])
        await wait_run(client, third_run)
        proposals = {draft["source_run_id"]: draft for draft in await by_source(client, source)}
        contested = proposals[second_run]["id"]
        confirm, reject = await asyncio.gather(
            act(client, contested), act(client, contested, "reject")
        )
        assert {confirm.status_code, reject.status_code} == {200, 409}
        if confirm.status_code == 200:
            await wait_run(client, confirm.json()["run_id"])
            assert await counts(api) == (2, 1, 0, 4, 3)
        else:
            assert await counts(api) == (1, 0, 0, 3, 3)
        accepted = (await act(client, proposals[third_run]["id"])).json()
        await wait_run(client, accepted["run_id"])
        assert (
            await client.delete(f"/conversations/{source}", headers=headers())
        ).status_code == 204
        assert (
            await client.get(f"/task-proposals/{draft_id}", headers=headers())
        ).status_code == 404
        for resource in (
            f"tasks/{accepted['task_id']}",
            f"conversations/{accepted['conversation_id']}",
            f"runs/{accepted['run_id']}",
        ):
            assert (await client.get(f"/{resource}", headers=headers())).status_code == 200
        persisted = (
            await client.get(f"/task-proposals/{proposals[third_run]['id']}", headers=headers())
        ).json()
        assert persisted["source_run_id"] is None and persisted["target_available"] is True


async def test_confirmation_rolls_back_and_rejection_creates_no_execution(tmp_path, monkeypatch):
    async with live_api(await settings_for(tmp_path), model=TaskModel()) as (api, client):
        rejected_id = await legacy_form_draft(api.state.store, "reject")
        first = await act(client, rejected_id, "reject")
        assert first.status_code == 200 and first.json()["status"] == "rejected"
        assert (await act(client, rejected_id, "reject")).json() == first.json()
        assert (await act(client, rejected_id)).status_code == 409
        assert await counts(api) == (0, 0, 0, 0, 1)

        draft_id = await legacy_form_draft(api.state.store, "rollback")
        service = api.state.service.task_proposals
        confirm = service._confirm

        async def interrupt(*args):
            await confirm(*args)
            raise RuntimeError("Fixture failure before the confirmation transaction commits")

        with monkeypatch.context() as isolated:
            isolated.setattr(service, "_confirm", interrupt)
            assert (await act(client, draft_id)).status_code == 500
        assert await counts(api) == (0, 0, 0, 0, 2)
        pending = await client.get(f"/task-proposals/{draft_id}", headers=headers())
        assert pending.json()["status"] == "pending"
        a, b = await asyncio.gather(*(act(client, draft_id) for _ in range(2)))
        assert a.status_code == b.status_code == 200 and a.json() == b.json()
        assert (await wait_run(client, a.json()["run_id"]))["state"] == "succeeded"
        assert await counts(api) == (1, 1, 0, 1, 2)


@pytest.mark.skipif(os.getenv("P31_BROWSER_ACCEPTANCE") != "1", reason="Requires headless Chromium")
async def test_browser_proposal_restore_and_task_history(tmp_path):
    class BrowserModel(TaskModel):
        async def stream(self, request):
            if not request.tool_results and any(
                message.content and message.content.startswith(INSTRUCTION)
                for message in request.messages
                if message.role == "user"
            ):
                await asyncio.sleep(1)
            async for update in super().stream(request):
                yield update

    async with live_api(
        await settings_for(tmp_path), model=BrowserModel(), local_frontend=True
    ) as (_api, client):
        uploaded = await pdf_upload(client, paper("Browser fixture"), name="Browser fixture.pdf")
        assert uploaded.status_code == 201
        process = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/p31-browser-check.mjs"),
            str(client.base_url.copy_with(path="/")),
            str(tmp_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(85):
                stdout, stderr = await process.communicate()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode == 0, stderr.decode("utf-8", errors="replace")
        result = json.loads(stdout)
        assert result["reopened"] and result["foreignHidden"] and result["reran"]
        assert (
            await client.get(f"/tasks/{result['taskId']}", headers=headers())
        ).status_code == 200
