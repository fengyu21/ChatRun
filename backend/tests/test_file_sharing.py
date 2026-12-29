import asyncio
import hashlib
import json
import os
from collections import defaultdict
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import sqlalchemy as sa
from app.agent.context import (
    PDF_METADATA,
    REVOKED_DOCUMENT,
    SCHEDULE_ATTACHMENT_WARNING,
    RunContext,
)
from app.agent.model_wire import wire_input_size
from app.auth import AuthContext
from app.contracts import ContextMessage, ModelRequest, ToolCall, ToolResult
from app.db.context_history import ROLLING_VERSION, HistoryBlock
from app.db.schema import (
    context_checkpoints,
    file_read_grants,
    files,
    memberships,
    messages,
    run_files,
    runs,
    schedules,
    task_files,
)
from conftest import (
    ROOT,
    TEST_ORIGIN,
    chat_chunk,
    conversation,
    database_settings,
    headers,
    persisted_events,
    submit_with_headers,
    wait_run,
)
from fastapi import Request
from fastapi.responses import JSONResponse, StreamingResponse
from test_auth_sessions import login, register, write_scope
from test_context_compaction import WireModel, is_summary, migrate
from test_file_upload_http import live_api, paper, pdf_upload
from test_schedules import body as schedule_body
from test_step_recovery import tool
from test_tasks import TaskModel
from test_worker_processes import (
    ProcessHarness,
    Upstream,
    release_marker,
    until,
    upstream_server,
    wait_marker,
)

RAW = "P42 hidden raw document paragraph."
OTHER = "P42 other still readable document."
SUMMARY = "P42 saved summary quotes prior material."
HISTORICAL_REPLY = "P42 established historical assistant text."
FINAL = "P42 model finished."


class SharingUpstream(Upstream):
    def __init__(self):
        super().__init__()
        self.requests = defaultdict(list)
        self.selected = None
        self.other = None
        self.retry_at = asyncio.Event()

    async def complete(self, request: Request):
        body = await request.json()
        prompt = next(
            (
                row["content"]
                for row in reversed(body["messages"])
                if row["role"] == "user" and PDF_METADATA not in (row["content"] or "")
            ),
            "",
        )
        marker = "offline" if prompt.startswith("[Scheduled task") else prompt.removeprefix("P42 ")
        self.requests[marker].append(body)
        # Earlier turns can use the same tool call IDs. Only the current
        # exchange determines the fixture's next action.
        outputs = current_tool_outputs(body)
        calls = []
        if not outputs and marker in {"normal", "retry", "takeover", "browser", "unattached"}:
            selected = self.selected or pdf_inventory(body)[0]["id"]
            calls = [tool("first", "read_document", file_id=selected)]
            if marker == "normal":
                calls.append(tool("second", "read_document", file_id=selected))
            if self.other and marker != "unattached":
                calls.append(tool("other", "read_document", file_id=self.other))
        if marker == "retry" and outputs and len(self.requests[marker]) == 2:
            self.retry_at.set()
            await self.release["retry"].wait()
            return JSONResponse(
                {"error": {"message": "fixture"}}, 429, headers={"Retry-After": "1"}
            )
        if marker == "browser" and len(outputs) == 1:
            calls = [
                tool(
                    "report",
                    "create_report",
                    title="TeamEvidence",
                    markdown="# Shared PDF evidence",
                )
            ]
        if marker.startswith("draft-") and not outputs:
            calls = [
                tool(
                    "draft",
                    "create_task",
                    title="Review the shared paper",
                    instruction="Summarize the evidence.",
                    mode="immediate",
                    attachment_ids=[self.selected],
                )
            ]

        async def stream():
            def frame(**chunk):
                return "data: " + json.dumps(chat_chunk(**chunk)) + "\n\n"

            if calls:
                yield frame(
                    delta={"tool_calls": [{"index": i, **call} for i, call in enumerate(calls)]}
                )
                yield frame(finish="tool_calls")
            else:
                answer = HISTORICAL_REPLY if marker == "history" else FINAL
                yield frame(delta={"content": answer})
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")


def current_tool_outputs(body):
    start = max(i for i, row in enumerate(body["messages"]) if row["role"] == "user")
    return tool_outputs({"messages": body["messages"][start + 1 :]})


def tool_outputs(body):
    rows = [row for row in body["messages"] if row["role"] == "tool"]
    return {row["tool_call_id"]: json.loads(row["content"])["result"] for row in rows}


def pdf_inventory(body):
    return next(
        (
            json.loads(row["content"].split(PDF_METADATA, 1)[1])
            for row in body["messages"]
            if PDF_METADATA in (row["content"] or "")
        ),
        [],
    )


class SharingHarness(ProcessHarness):
    probe_file = "p42_worker_probe.py"

    def __init__(self, settings, directory, upstream_url):
        super().__init__(settings, directory, upstream_url)
        self.env.update(
            P2_CONTEXT_POLICY="rolling",
            P1_SERVICE_CONTEXT_TOKENS="24000",
            P1_MODEL_CONTEXT_TOKENS="24000",
            P1_MODEL_INPUT_TOKENS="24000",
            P0_MODEL_MAX_TOKENS="400",
            P1_CONTEXT_MARGIN_TOKENS="128",
            P33_STEP_ATTEMPTS="3",
            P33_RETRY_WAIT="10",
        )


@asynccontextmanager
async def live_sharing(tmp_path, *, frontend=False):
    upstream = SharingUpstream()
    async with upstream_server(upstream) as upstream_url:
        h = SharingHarness(await database_settings(tmp_path), tmp_path, upstream_url)
        origin = str(h.client.base_url).rstrip("/")
        h.env["P41_PUBLIC_ORIGINS"] = f"{TEST_ORIGIN},{origin}"
        base = origin + ("/api" if frontend else "")
        try:
            await h.start_api(local_frontend=frontend, fixture_logins=False)
            yield h, upstream, base
        finally:
            upstream.release["retry"].set()
            await h.close()


async def sign_up(stack, base, *names):
    actors = []
    for name in names:
        client = await stack.enter_async_context(httpx.AsyncClient(base_url=base, trust_env=False))
        await register(client, name)
        actors.append((client, await login(client, name)))
    return actors


async def switch(actor, team):
    client, view = actor
    response = await client.post(
        "/auth/tenant", headers=write_scope(view), json={"tenant_id": team}
    )
    assert response.status_code == 200, response.text
    return client, response.json()


async def form_team(alice, *members):
    response = await alice[0].post(
        "/teams", headers=write_scope(alice[1]), json={"name": "PDF Team"}
    )
    assert response.status_code == 201, response.text
    team = response.json()["id"]
    alice = await switch(alice, team)
    joined = [alice]
    for client, view in members:
        assert (
            await alice[0].post(
                "/teams/current/invitations",
                headers=write_scope(alice[1]),
                json={"username": view["username"]},
            )
        ).status_code == 200
        (invitation,) = (await client.get("/team-invitations")).json()["invitations"]
        assert (
            await client.post(
                f"/team-invitations/{invitation['id']}/accept", headers=write_scope(view)
            )
        ).status_code == 200
        joined.append(await switch((client, view), team))
    return joined


async def upload(actor, name, text):
    data = paper(text)
    response = await actor[0].post(
        "/files",
        files={"file": (name, data, "application/pdf")},
        headers=write_scope(actor[1])
        | {
            "X-File-Size": str(len(data)),
            "X-File-SHA256": hashlib.sha256(data).hexdigest(),
            "Idempotency-Key": name,
        },
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def share(owner, file_id, member=None):
    body = (
        {"kind": "tenant"}
        if member is None
        else {"kind": "member", "recipient_user_id": member[1]["user_id"]}
    )
    return await owner[0].put(f"/files/{file_id}/grants", headers=write_scope(owner[1]), json=body)


async def restore(owner, file_id):
    return await owner[0].delete(f"/files/{file_id}/grants", headers=write_scope(owner[1]))


async def new_chat(actor):
    response = await actor[0].post("/conversations", headers=write_scope(actor[1]), json={})
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def send_chat(actor, conversation_id, marker, *file_ids):
    return await submit_with_headers(
        actor[0], conversation_id, f"P42 {marker}", write_scope(actor[1]), attachment_ids=file_ids
    )


async def queue_chat(actor, conversation_id, marker, *file_ids):
    response = await send_chat(actor, conversation_id, marker, *file_ids)
    assert response.status_code == 202, response.text
    return response.json()["run_id"]


async def terminal(actor, run_id):
    async with asyncio.timeout(12):
        while True:
            response = await actor[0].get(f"/runs/{run_id}")
            assert response.status_code == 200, response.text
            result = response.json()
            if result["state"] in {"succeeded", "failed", "cancelled"}:
                return result
            await asyncio.sleep(0.04)


@pytest.mark.skipif(
    os.getenv("P42_PROCESS_ACCEPTANCE") != "1", reason="Requires independent worker processes"
)
@pytest.mark.parametrize("mode", ["normal", "retry", "takeover"])
async def test_revoked_tool_output_is_removed_only_on_the_wire(tmp_path, mode):
    async with live_sharing(tmp_path) as (h, upstream, base), AsyncExitStack() as stack:
        a, b = await form_team(*(await sign_up(stack, base, "share-alice", "share-bob")))
        upstream.selected = target = await upload(a, "restricted.pdf", RAW)
        upstream.other = other = await upload(b, "available.pdf", OTHER)
        assert (await share(a, target, b)).status_code == 204
        chat = await new_chat(b)
        worker = await h.worker("a", {"normal": "document", "takeover": "checkpoint"}.get(mode))
        prime = await queue_chat(b, chat, "prime")
        assert (await terminal(b, prime))["state"] == "succeeded"
        async with h.store.transaction() as db:
            covered = await db.scalar(
                sa.select(sa.func.max(messages.c.position)).where(messages.c.run_id == prime)
            )
            await db.execute(
                context_checkpoints.insert().values(
                    id="p42-old-summary",
                    tenant_id=b[1]["tenant_id"],
                    user_id=b[1]["user_id"],
                    conversation_id=chat,
                    policy=ROLLING_VERSION,
                    covered_through=covered,
                    reference_through=covered,
                    file_ids=[target],
                    summary=SUMMARY,
                )
            )
        previous = await queue_chat(b, chat, "history")
        assert (await terminal(b, previous))["state"] == "succeeded"
        run_id = await queue_chat(b, chat, mode, target, other)
        if mode == "retry":
            await asyncio.wait_for(upstream.retry_at.wait(), 12)
        else:
            await wait_marker(h, "p42-held")
        assert (await restore(a, target)).status_code == 204
        if mode == "normal":
            release_marker(h, "p42-resume")
        elif mode == "retry":
            upstream.release["retry"].set()
        else:
            await worker.kill()
            # Only the killed worker needs a short lease. Avoid a second expiry on cold start.
            await h.worker("b", P32_LEASE_SECONDS="12")
        result = await terminal(b, run_id)
        assert result["state"] == "succeeded", result
        denial = await send_chat(b, chat, "explicit", target)
        assert denial.status_code == 404 and denial.json()["code"] == "attachment_unavailable"
        packets = upstream.requests[mode]
        assert len(packets) == (3 if mode == "retry" else 2)
        outgoing = packets[-1]
        assert [file["id"] for file in pdf_inventory(outgoing)] == [other]
        sent = tool_outputs(outgoing)
        assert list(sent) == (
            ["first", "second", "other"] if mode == "normal" else ["first", "other"]
        )
        assert sent["first"] == {"file_id": target, "warning": REVOKED_DOCUMENT}
        assert sent["other"]["pages"][0]["text"] == OTHER
        if mode == "normal":
            assert sent["second"]["warnings"] == ["file_not_available_to_this_run"]
        assert (
            RAW not in str(outgoing)
            and SUMMARY in str(outgoing)
            and HISTORICAL_REPLY in str(outgoing)
        )
        if mode == "retry":
            assert tool_outputs(packets[-2])["first"]["pages"][0]["text"] == RAW
        if mode == "takeover":
            assert (await h.row(runs, run_id))["fencing_token"] == 2
        steps = await h.store.list_steps(run_id)
        first = next(step for step in steps if step["tool_call_id"] == "first")
        assert json.loads(first["output"])["result"]["pages"][0]["text"] == RAW
        b_auth = AuthContext(b[1]["user_id"], b[1]["tenant_id"], (b[1]["tenant_id"],))
        stats = [
            event["data"]
            for event in await persisted_events(h.store, run_id, actor=b_auth)
            if event["type"] == "context.stats"
        ]
        sent_input = {key: outgoing[key] for key in ("messages", "tools") if key in outgoing}
        serialized = json.dumps(sent_input, ensure_ascii=False, separators=(",", ":"))
        assert stats[-1]["utf8_bytes_estimate"] == len(serialized.encode()) + 8 * len(
            outgoing["messages"]
        )
        # The upstream fixture sends no usage, so the script estimate stays uncalibrated.
        assert stats[-1]["calibration_scale"] == 1.0
        assert stats[-1]["estimated_input_tokens"] == wire_input_size(sent_input).estimated_tokens
        if mode == "retry":
            assert stats[-2]["estimated_input_tokens"] > stats[-1]["estimated_input_tokens"]


@pytest.mark.skipif(os.getenv("P42_BROWSER_ACCEPTANCE") != "1", reason="Requires Chromium")
async def test_browser_selects_shared_pdf_and_owner_restores_private(tmp_path):
    async with (
        live_sharing(tmp_path, frontend=True) as (h, upstream, base),
        AsyncExitStack() as stack,
    ):
        a, b = await form_team(*(await sign_up(stack, base, "browser-share-a", "browser-share-b")))
        await h.worker("browser-worker")
        source = tmp_path / "shared-evidence.pdf"
        source.write_bytes(paper(RAW))
        browser = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/conversation-sharing.mjs"),
            base.removesuffix("/api") + "/",
            str(tmp_path),
            a[1]["tenant_id"],
            str(source),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(80):
                stdout, stderr = await browser.communicate()
        finally:
            if browser.returncode is None:
                browser.kill()
                await browser.wait()
        assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
        report = await h.row(files, json.loads(stdout)["report"])
        assert report["user_id"] == b[1]["user_id"]
        _, read, _ = upstream.requests["browser"]
        packet = tool_outputs(read)["first"]
        assert packet["pages"][0]["text"] == RAW
        file_id = packet["file_id"]
        row = await h.row(files, file_id)
        assert row["user_id"] == a[1]["user_id"]
        async with h.store.engine.connect() as db:
            assert not await db.scalar(
                sa.select(file_read_grants.c.id).where(file_read_grants.c.file_id == file_id)
            )
            assert (
                await db.scalar(
                    sa.select(run_files.c.user_id).where(run_files.c.file_id == file_id)
                )
                == b[1]["user_id"]
            )


@pytest.mark.skipif(
    os.getenv("P42_PROCESS_ACCEPTANCE") != "1", reason="Requires independent worker processes"
)
async def test_grant_sources_resources_and_offline_tasks(tmp_path):
    async with live_sharing(tmp_path) as (h, upstream, base), AsyncExitStack() as stack:
        a, b, c, d = await sign_up(stack, base, "grant-a", "grant-b", "grant-c", "grant-d")
        a, b, c = await form_team(a, b, c)
        upstream.selected = file_id = await upload(a, "grants.pdf", RAW)
        item = f"/files/{file_id}"
        grants_path = f"{item}/grants"
        content = f"{item}/content"

        async def check_read(actor, source):
            client, _ = actor
            listed = {
                row["id"]: row["access"] for row in (await client.get("/files")).json()["files"]
            }
            detail, data = await client.get(item), await client.get(content)
            if source is None:
                assert file_id not in listed
                assert detail.status_code == data.status_code == 404
            else:
                assert listed[file_id] == detail.json()["access"] == source
                assert data.content == paper(RAW)

        await check_read(a, "owner")
        for actor in (b, c, d):
            await check_read(actor, None)
        assert (await share(a, file_id, d)).status_code == 404
        replies = await asyncio.gather(share(a, file_id, b), share(a, file_id, b))
        assert all(response.status_code == 204 for response in replies)
        await check_read(b, "member")
        assert (await b[0].get(grants_path)).status_code == 404
        assert (await restore(b, file_id)).status_code == 404
        await check_read(c, None)
        await check_read(d, None)
        assert (await share(a, file_id)).status_code == 204
        await check_read(c, "tenant")
        await check_read(d, None)
        listing = (await a[0].get(grants_path)).json()["grants"]
        assert len(listing) == 2
        member = next(grant for grant in listing if grant["kind"] == "member")
        for _ in range(2):
            assert (
                await a[0].delete(f"{grants_path}/{member['id']}", headers=write_scope(a[1]))
            ).status_code == 204
        await check_read(b, "tenant")

        a_chat, b_chat = await new_chat(a), await new_chat(b)
        worker = await h.worker("grant-worker")
        a_run = await queue_chat(a, a_chat, "owner-prime", file_id)
        no_ref = await queue_chat(b, b_chat, "unattached")
        assert (
            (await terminal(a, a_run))["state"]
            == (await terminal(b, no_ref))["state"]
            == "succeeded"
        )
        sent, denied = upstream.requests["unattached"]
        assert not pdf_inventory(sent)
        assert tool_outputs(denied)["first"]["warnings"] == ["file_not_available_to_this_run"]
        unattached = await queue_chat(b, b_chat, "draft-without-file")
        denied_draft = await terminal(b, unattached)
        assert denied_draft["state"] == "failed"
        assert denied_draft["error"]["code"] == "task_file_unavailable"
        assert (await b[0].get("/task-proposals")).json()["proposals"] == []
        b_run = await queue_chat(b, b_chat, "browser", file_id)
        answer = await terminal(b, b_run)
        (report,) = answer["artifacts"]
        inherited = await queue_chat(b, b_chat, "inherited")
        assert (await terminal(b, inherited))["state"] == "succeeded"
        assert [item["id"] for item in pdf_inventory(upstream.requests["inherited"][0])] == [
            file_id
        ]
        for actor in (a, c, d):
            for path in (
                f"/conversations/{b_chat}",
                f"/conversations/{b_chat}/messages",
                f"/conversations/{b_chat}/stream?stream_version=3",
                f"/runs/{b_run}",
                f"/runs/{b_run}/trace",
                f"/files/{report['id']}/content",
            ):
                assert (await actor[0].get(path)).status_code == 404
            assert (
                await actor[0].post(f"/runs/{b_run}/cancel", headers=write_scope(actor[1]))
            ).status_code == 404
        assert (
            await a[0].delete(f"/conversations/{a_chat}", headers=write_scope(a[1]))
        ).status_code == 204
        assert (await b[0].get(f"/files/{report['id']}/content")).status_code == 200
        await check_read(a, "owner")
        disposable = await new_chat(b)
        disposable_run = await queue_chat(b, disposable, "disposable", file_id)
        assert (await terminal(b, disposable_run))["state"] == "succeeded"
        assert (
            await b[0].delete(f"/conversations/{disposable}", headers=write_scope(b[1]))
        ).status_code == 204
        await check_read(a, "owner")

        async def draft(marker):
            proposal_run = await queue_chat(b, b_chat, marker, file_id)
            assert (await terminal(b, proposal_run))["state"] == "succeeded"
            proposal_id = tool_outputs(upstream.requests[marker][-1])["draft"]["proposal_id"]
            path = f"/task-proposals/{proposal_id}"
            assert (await a[0].get(path)).status_code == 404
            detail = (await b[0].get(path)).json()
            assert detail["attachments"] == [
                {"id": file_id, "name": "grants.pdf", "available": True}
            ]
            return path

        confirmed_path = await draft("draft-confirm")
        confirmed = await b[0].post(
            confirmed_path + "/confirm", headers=write_scope(b[1]), json={"revision": 1}
        )
        assert confirmed.status_code == 200, confirmed.text
        assert (await terminal(b, confirmed.json()["run_id"]))["state"] == "succeeded"
        pending_path = await draft("draft-revoke")

        schedule = await b[0].post(
            "/schedules",
            json=schedule_body(b_chat, attachment_ids=[file_id]),
            headers=write_scope(b[1]) | {"Idempotency-Key": "shared-task"},
        )
        assert schedule.status_code == 201, schedule.text
        schedule_id, task_id = (schedule.json()[name] for name in ("id", "task_id"))
        assert (await a[0].get(f"/tasks/{task_id}")).status_code == 404
        async with h.store.transaction() as db:
            assert (
                await db.scalar(
                    sa.select(task_files.c.file_id).where(task_files.c.task_id == task_id)
                )
                == file_id
            )

        async def make_due(hours_ago):
            # The scanner computes scheduled_for from the weekly rule. Use distinct
            # occurrences so a repeated scan cannot hit runs_unique_trigger.
            due = datetime.now(UTC) - timedelta(hours=hours_ago)
            async with h.store.transaction() as db:
                await db.execute(
                    schedules.update()
                    .where(schedules.c.id == schedule_id)
                    .values(
                        weekday=due.isoweekday(),
                        local_time=due.strftime("%H:%M"),
                        timezone="UTC",
                        next_run_at=due,
                    )
                )

        async def scheduled(previous=None):
            async with h.store.engine.connect() as db:
                run_id = await db.scalar(
                    sa.select(runs.c.id).where(
                        runs.c.schedule_id == schedule_id,
                        runs.c.trigger == "schedule",
                        runs.c.id != previous,
                    )
                )
            if run_id:
                run = await h.row(runs, run_id)
                if run["state"] == "succeeded":
                    return run_id
                assert run["state"] in {"queued", "running"}, run
            return None

        assert (await b[0].post("/auth/logout", headers=write_scope(b[1]))).status_code == 204
        await make_due(2)
        schedule_run = await until(scheduled, "offline task did not finish")
        (scheduled_request,) = upstream.requests["offline"]
        assert [item["id"] for item in pdf_inventory(scheduled_request)] == [file_id]
        await worker.kill()
        b = await switch((b[0], await login(b[0], b[1]["username"])), a[1]["tenant_id"])
        queued = await b[0].post(
            f"/tasks/{task_id}/runs", headers=write_scope(b[1]) | {"Idempotency-Key": "manual"}
        )
        assert queued.status_code == 202, queued.text
        assert (await restore(a, file_id)).status_code == 204
        assert (await restore(a, file_id)).status_code == 204
        revoked_proposal = (await b[0].get(pending_path)).json()
        assert revoked_proposal["attachments"] == [
            {"id": file_id, "name": None, "available": False}
        ]
        rejected = await b[0].post(
            pending_path + "/confirm", headers=write_scope(b[1]), json={"revision": 1}
        )
        assert rejected.status_code == 409 and rejected.json()["code"] == "task_file_unavailable"
        await make_due(1)
        after_revoke = await h.worker("after-revoke")
        failure = await terminal(b, queued.json()["run_id"])
        assert (
            failure["state"] == "failed"
            and failure["error"]["code"] == "context_file_access_revoked"
        )

        next_run = await until(lambda: scheduled(schedule_run), "revoked plan did not run")
        row = await h.row(schedules, schedule_id)
        assert row["enabled"] and row["disabled_reason"] is None
        assert row["next_run_at"] > datetime.now(UTC)
        first, incomplete = upstream.requests["offline"]
        assert SCHEDULE_ATTACHMENT_WARNING not in first["messages"][0]["content"]
        assert SCHEDULE_ATTACHMENT_WARNING in incomplete["messages"][0]["content"]
        assert not pdf_inventory(incomplete)
        assert RAW not in str(incomplete)
        async with h.store.engine.connect() as db:
            triggered = await db.scalars(
                sa.select(runs.c.id).where(
                    runs.c.schedule_id == schedule_id,
                    runs.c.trigger == "schedule",
                )
            )
            assert set(triggered) == {schedule_run, next_run}
            assert not await db.scalar(
                sa.select(run_files.c.file_id).where(run_files.c.run_id == next_run)
            )
        assert (await b[0].get(f"/files/{report['id']}/content")).status_code == 200
        await check_read(b, None)
        await check_read(c, None)
        await check_read(a, "owner")
        after = await queue_chat(b, b_chat, "after-revoke")
        assert (await terminal(b, after))["state"] == "succeeded"
        assert not pdf_inventory(upstream.requests["after-revoke"][0])
        assert (await share(a, file_id, b)).status_code == 204
        async with h.store.transaction() as db:
            await db.execute(
                memberships.update()
                .where(
                    memberships.c.tenant_id == b[1]["tenant_id"],
                    memberships.c.user_id == b[1]["user_id"],
                )
                .values(status="inactive")
            )
            assert await db.scalar(
                sa.select(file_read_grants.c.id).where(file_read_grants.c.file_id == file_id)
            )
        assert (await b[0].get(content)).status_code == 401
        await after_revoke.kill()
        with pytest.raises(
            sa.exc.DBAPIError,
            match="Cannot discard structured history or active executions in R2.2",
        ):
            async with h.store.transaction() as db:
                await db.run_sync(migrate, "0014_teams")
        await h.store.check_schema()
        assert (await restore(a, file_id)).status_code == 204


async def test_restart_keeps_private_pdf_report_and_existing_references(tmp_path):
    settings = await database_settings(tmp_path)
    async with live_api(settings, model=TaskModel()) as (api, client):
        chat = await conversation(client)
        source = await pdf_upload(client, paper(RAW), name="legacy-private.pdf")
        file_id = source.json()["id"]
        response = await submit_with_headers(
            client, chat, "Export a report", headers(), attachment_ids=[file_id]
        )
        run = await wait_run(client, response.json()["run_id"])
        (report,) = run["artifacts"]
        schedule = await client.post(
            "/schedules",
            headers=headers(key="legacy-schedule"),
            json=schedule_body(chat, attachment_ids=[file_id]),
        )
        assert schedule.status_code == 201, schedule.text
        before = (await client.get(f"/conversations/{chat}/messages", headers=headers())).json()
        report_path = f"/files/{report['id']}/content"
        artifact = (await client.get(report_path, headers=headers())).content

    async with live_api(settings, model=TaskModel()) as (api, client):
        assert (
            await client.get(f"/conversations/{chat}/messages", headers=headers())
        ).json() == before
        assert (await client.get(report_path, headers=headers())).content == artifact
        assert (await client.get(f"/files/{file_id}/content", headers=headers())).content == paper(
            RAW
        )
        assert (
            await client.get(f"/files/{file_id}/content", headers=headers("user-a2"))
        ).status_code == 404
        assert (await client.get(f"/files/{file_id}/grants", headers=headers())).json() == {
            "grants": []
        }
        async with api.state.store.engine.connect() as db:
            assert (
                await db.scalar(
                    sa.select(run_files.c.file_id).where(run_files.c.run_id == run["id"])
                )
                == file_id
            )
            assert (
                await db.scalar(
                    sa.select(task_files.c.file_id).where(
                        task_files.c.task_id == schedule.json()["task_id"]
                    )
                )
                == file_id
            )


async def test_summary_send_checks_revoked_tool_results_without_editing_previous_summary(tmp_path):
    model = WireModel()
    async with live_api(await database_settings(tmp_path), model=model) as (api, client):
        chat = await conversation(client)
        file_id = (await pdf_upload(client, paper(RAW))).json()["id"]
        response = await submit_with_headers(
            client, chat, "Prime the summary fixture", headers(), attachment_ids=[file_id]
        )
        run_id = response.json()["run_id"]
        await wait_run(client, run_id)
        store = api.state.store
        async with store.transaction() as db:
            run = (await db.execute(sa.select(runs).where(runs.c.id == run_id))).mappings().one()
            await db.execute(files.update().where(files.c.id == file_id).values(state="uploading"))
        agent = api.state.worker.agent
        context = await RunContext.load(store, model, agent.tools, agent.settings, run)
        parsed = ContextMessage(
            role="tool",
            tool_result=ToolResult(
                tool_call_id="summary-read",
                name="read_document",
                result={"file_id": file_id, "name": "source.pdf", "pages": [{"text": RAW}]},
            ),
        )
        context.current.append(parsed)
        context.history.summary_fixed = ModelRequest(
            system_instruction=context.base_instruction, messages=[]
        )
        exchange = HistoryBlock(
            [
                dict(
                    position=2,
                    role="assistant",
                    content=HISTORICAL_REPLY,
                    tool_calls=[
                        ToolCall(
                            id="summary-read", name="read_document", arguments={"file_id": file_id}
                        ),
                    ],
                ),
                dict(position=3, **parsed.model_dump()),
            ],
            {file_id},
            True,
        )
        request = context.history._summary_input(
            [exchange],
            [],
            dict(summary=SUMMARY, covered_through=1, uncovered_ranges=[], file_ids=[file_id]),
            512,
        )
        await context.history._run_summary(request)
        sent = model.requests[-1]
        assert is_summary(sent)
        assert SUMMARY in str(sent) and HISTORICAL_REPLY in str(sent) and RAW not in str(sent)
        assert tool_outputs(sent)["summary-read"] == {
            "file_id": file_id,
            "warning": REVOKED_DOCUMENT,
        }
        assert request.tool_results[0].result["pages"][0]["text"] == RAW
        assert context.current[-1].tool_result.result["warning"] == REVOKED_DOCUMENT
