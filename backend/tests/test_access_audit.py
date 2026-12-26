import asyncio
import json
import os
import sys
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import sqlalchemy as sa
from app.audit import purge_events, query_events
from app.auth import AuthContext
from app.db.authorization_audit import write_event
from app.db.schema import (
    authorization_audit,
    file_read_grants,
    login_credentials,
    login_sessions,
    memberships,
    run_events,
    runs,
    schedules,
)
from app.workspace.sharing import FileSharing, GrantRequest
from conftest import ROOT, auth, headers, persisted_events, running_app
from test_auth_sessions import write_scope
from test_file_sharing import (
    RAW,
    form_team,
    live_sharing,
    new_chat,
    pdf_inventory,
    queue_chat,
    restore,
    share,
    sign_up,
    terminal,
    tool_outputs,
    upload,
)
from test_file_upload_http import paper, pdf_upload
from test_schedules import body as schedule_body
from test_worker_processes import release_marker, until, wait_marker

process_acceptance = pytest.mark.skipif(
    os.getenv("P44_PROCESS_ACCEPTANCE") != "1", reason="Requires independent API and worker"
)


async def read(store, **filters):
    async with store.transaction() as db:
        await db.execute(sa.text("SET TRANSACTION READ ONLY"))
        return await query_events(db, **filters)


def only(events, action):
    return [event for event in events if event["action"] == action]


async def cli_query(store, *args):
    async with store.engine.connect() as db:
        schema = await db.scalar(sa.select(sa.func.current_schema()))
    command = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "app.audit",
        "--schema",
        schema,
        "query",
        *args,
        env=os.environ
        | {
            "PYTHONPATH": str(ROOT / "backend"),
            "PYTHONIOENCODING": "utf-8",
            "AUDIT_DATABASE_URL": store.engine.url.render_as_string(hide_password=False),
        },
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(20):
            stdout, stderr = await command.communicate()
    finally:
        if command.returncode is None:
            command.kill()
            await command.wait()
    assert command.returncode == 0, stderr.decode("utf-8", errors="replace")
    return [json.loads(line) for line in stdout.decode("utf-8").splitlines()]


@process_acceptance
async def test_authorized_model_send_rechecks_file_grants_and_audits_revocation(tmp_path):
    async with live_sharing(tmp_path) as (h, upstream, base), AsyncExitStack() as stack:
        owner, reader = await form_team(*(await sign_up(stack, base, "send-owner", "send-reader")))
        upstream.selected = target = await upload(owner, "revoked.pdf", RAW)
        upstream.other = kept = await upload(reader, "owned.pdf", "Still readable evidence.")
        assert (await share(owner, target, reader)).status_code == 204
        room = await new_chat(reader)
        await h.worker("send-worker", "model-authorized")
        run_id = await queue_chat(reader, room, "normal", target, kept)
        held = await wait_marker(h, "p42-held")
        assert (await restore(owner, target)).status_code == 204

        async def membership(status):
            async with h.store.transaction() as db:
                await db.execute(
                    memberships.update()
                    .where(
                        memberships.c.tenant_id == reader[1]["tenant_id"],
                        memberships.c.user_id == reader[1]["user_id"],
                    )
                    .values(status=status)
                )

        await membership("inactive")
        release_marker(h, "p42-resume")

        async def succeeded():
            return (await h.row(runs, run_id))["state"] == "succeeded"

        await until(succeeded, "Previously authorized model call did not finish")
        await membership("active")
        first, final = upstream.requests["normal"]
        assert {document["id"] for document in pdf_inventory(first)} == {target, kept}
        assert [document["id"] for document in pdf_inventory(final)] == [kept]
        result = tool_outputs(final)
        assert (
            result["first"]
            == result["second"]
            == {
                "file_id": target,
                "warning": "文件读取权限已撤回",
            }
        )
        assert result["other"]["pages"][0]["text"] == "Still readable evidence."
        assert RAW not in str(final)

        trace = await reader[0].get(f"/runs/{run_id}/trace")
        assert trace.status_code == 200
        reader_auth = AuthContext(
            reader[1]["user_id"], reader[1]["tenant_id"], (reader[1]["tenant_id"],)
        )
        events = {
            event["seq"]: event
            for event in await persisted_events(h.store, run_id, actor=reader_auth)
        }
        assert list(events.values())[-1]["data"]["state"] == "succeeded"
        audit = await read(h.store, run_id=run_id)
        allowed = only(audit, "document_read")
        redactions = only(audit, "context_redacted")
        assert len(allowed) == len(redactions) == 2
        assert {record["change_id"] for record in redactions} == {
            record["step_id"] for record in allowed
        }
        for record in redactions:
            assert record["resource_id"] == target and record["attempt"] == 1
            assert record["reason"] == "file_access_revoked"
            event = events[record["event_seq"]]
            assert event["type"] == "context.stats" and event["step_id"] == held["step_id"]
        assert not only(audit, "run_denied")


@process_acceptance
async def test_shared_reads_record_both_sources_revocation_and_linked_effects(tmp_path):
    async with live_sharing(tmp_path) as (h, upstream, base), AsyncExitStack() as stack:
        a, b, c, d = await sign_up(stack, base, "audit-a", "audit-b", "audit-c", "audit-d")
        a, b, c = await form_team(a, b, c)
        tenant = a[1]["tenant_id"]
        file_id = upstream.selected = await upload(a, "audited.pdf", RAW)
        path = f"/files/{file_id}/content"
        assert (await b[0].get(path)).status_code == 404
        assert (await share(a, file_id, b)).status_code == 204
        assert (await share(a, file_id, b)).status_code == 204
        assert (await b[0].get(path)).status_code == 200
        assert (await c[0].get(path)).status_code == 404
        assert (await share(a, file_id)).status_code == 204
        assert (await b[0].get(path)).status_code == 200
        assert (await c[0].get(path)).status_code == 200
        foreign = await d[0].get(path)
        assert foreign.status_code == 404 and foreign.json() == {"detail": "Resource not found"}

        grants = only(await read(h.store, tenant_id=tenant, file_id=file_id), "grant")
        direct, all_members = (
            next(e for e in grants if e["reason"] == kind)["change_id"]
            for kind in ("member", "tenant")
        )
        assert len(grants) == 2 and all(event["request_id"] for event in grants)
        invitations = only(await read(h.store, tenant_id=tenant), "invite_accept")
        assert len(invitations) == 2
        b_invitation = next(
            event for event in invitations if event["target_user_id"] == b[1]["user_id"]
        )
        replay = await b[0].post(
            f"/team-invitations/{b_invitation['change_id']}/accept", headers=write_scope(b[1])
        )
        assert replay.status_code == 200
        assert only(await read(h.store, tenant_id=tenant), "invite_accept") == invitations

        async def revoke(identifier):
            return await a[0].delete(
                f"/files/{file_id}/grants/{identifier}", headers=write_scope(a[1])
            )

        assert (await revoke(direct)).status_code == 204
        assert (await revoke(direct)).status_code == 204
        assert (await b[0].get(path)).status_code == 200
        room = await new_chat(b)
        plan_response = await b[0].post(
            "/schedules",
            json=schedule_body(room, attachment_ids=[file_id]),
            headers=write_scope(b[1]) | {"Idempotency-Key": "p44-schedule"},
        )
        assert plan_response.status_code == 201, plan_response.text
        schedule_id = plan_response.json()["id"]
        h.env["P32_LEASE_SECONDS"] = "12"
        worker = await h.worker("read-worker", "document")
        run_id = await queue_chat(b, room, "normal", file_id)
        assert (await wait_marker(h, "p42-held"))["file_id"] == file_id
        assert (await revoke(all_members)).status_code == 204
        release_marker(h, "p42-resume")
        assert (await terminal(b, run_id))["state"] == "succeeded"
        assert (await b[0].get(path)).status_code == 404
        actual = tool_outputs(upstream.requests["normal"][-1])
        assert "文件读取权限已撤回" in str(actual["first"])
        assert RAW not in str(actual)
        assert "file_not_available_to_this_run" in actual["second"]["warnings"]

        events = await read(h.store, run_id=run_id)
        allowed, denied = only(events, "document_read")
        assert allowed["result"] == "allowed" and allowed["tenant_grant_id"] == all_members
        assert allowed["member_grant_id"] is None and allowed["attempt"] == 1
        assert denied["result"] == "denied" and denied["reason"] == "file_access_denied"
        (returned,) = only(events, "document_unreadable")
        assert returned["decision_id"] == denied["id"] and returned["step_id"] == denied["step_id"]
        (redacted,) = only(events, "context_redacted")
        assert redacted["change_id"] == allowed["step_id"] and redacted["resource_id"] == file_id
        async with h.store.engine.connect() as db:
            trace = {
                row.seq: row.payload
                for row in await db.execute(
                    sa.select(run_events.c.seq, run_events.c.payload).where(
                        run_events.c.run_id == run_id
                    )
                )
            }
        assert trace[returned["event_seq"]]["type"] == "step.finished"
        assert trace[redacted["event_seq"]]["step_id"] == redacted["step_id"]
        assert trace[redacted["event_seq"]]["type"] == "context.stats"
        cli_rows = await cli_query(h.store, "--run", run_id)
        assert [row["id"] for row in cli_rows] == [row["id"] for row in events]
        steps = await h.store.list_steps(run_id)
        assert RAW in next(step["output"] for step in steps if step["id"] == allowed["step_id"])
        assert RAW not in str(events)
        for actor in (a, c, d):
            for suffix in ("", "/trace"):
                assert (await actor[0].get(f"/runs/{run_id}{suffix}")).status_code == 404
        assert (await b[0].get("/authorization-audit")).status_code == 404

        async with h.store.transaction() as db:
            await db.execute(
                schedules.update()
                .where(schedules.c.id == schedule_id)
                .values(next_run_at=datetime.now(UTC) - timedelta(minutes=1))
            )

        async def scheduled_audit():
            return await read(h.store, schedule_id=schedule_id)

        (schedule,) = await until(scheduled_audit, "Missing attachment was not audited")
        assert schedule["action"] == "context_redacted" and schedule["result"] == "replaced"
        assert schedule["reason"] == "schedule_attachment_unavailable"
        assert schedule["resource_id"] == file_id and schedule["resource_type"] == "file"
        assert schedule["attempt"] == 1
        scheduled = await terminal(b, schedule["run_id"])
        assert scheduled["state"] == "succeeded" and scheduled["schedule_id"] == schedule_id
        assert (await h.row(schedules, schedule_id))["enabled"]
        assert (await cli_query(h.store, "--schedule", schedule_id))[0]["id"] == schedule["id"]
        async with h.store.engine.connect() as db:
            event = await db.scalar(
                sa.select(run_events.c.payload).where(
                    run_events.c.run_id == schedule["run_id"],
                    run_events.c.seq == schedule["event_seq"],
                )
            )
        assert event["type"] == "context.stats" and event["step_id"] == schedule["step_id"]

        timeline = await read(h.store, tenant_id=tenant, file_id=file_id)
        assert {event["change_id"] for event in only(timeline, "revoke")} == {direct, all_members}
        assert len(only(timeline, "revoke")) == 2
        bob_downloads = [
            event
            for event in only(timeline, "download")
            if event["user_id"] == b[1]["user_id"] and event["result"] == "allowed"
        ]
        assert [
            (event["member_grant_id"], event["tenant_grant_id"]) for event in bob_downloads
        ] == [
            (direct, None),
            (direct, all_members),
            (None, all_members),
        ]
        (external,) = await read(h.store, tenant_id=d[1]["tenant_id"], file_id=file_id)
        assert external["result"] == "denied" and external["owner_user_id"] is None
        assert "Cookie" not in str(timeline) and RAW not in str(timeline)
        print(
            json.dumps(
                [
                    {
                        key: entry[key]
                        for key in (
                            "action",
                            "result",
                            "reason",
                            "change_id",
                            "member_grant_id",
                            "tenant_grant_id",
                            "run_id",
                            "step_id",
                            "schedule_id",
                            "event_seq",
                            "decision_id",
                        )
                    }
                    for entry in timeline
                ],
                ensure_ascii=False,
            )
        )

        await worker.kill()
        blocked = await queue_chat(b, room, "membership-blocked")
        async with h.store.transaction() as db:
            await db.execute(
                memberships.update()
                .where(
                    memberships.c.tenant_id == tenant,
                    memberships.c.user_id == b[1]["user_id"],
                )
                .values(status="inactive")
            )
        await h.worker("next-worker")

        async def blocked_audit():
            return await read(h.store, run_id=blocked)

        (terminal_audit,) = await until(blocked_audit, "Run failure was not audited")
        failed = await h.row(runs, blocked)
        assert failed["fencing_token"] == 0 and failed["state"] == "failed"
        assert terminal_audit["reason"] == "membership_inactive"
        async with h.store.engine.connect() as db:
            event = await db.scalar(
                sa.select(run_events.c.payload).where(
                    run_events.c.run_id == blocked,
                    run_events.c.seq == terminal_audit["event_seq"],
                )
            )
        assert (
            event["type"] == "run.finished"
            and event["data"]["error"]["code"] == "membership_inactive"
        )


async def install_fault(store):
    async with store.transaction() as db:
        await db.execute(sa.text("CREATE TABLE fixture_audit_fault (action text, result text)"))
        await db.execute(
            sa.text("""
            CREATE FUNCTION fixture_check_audit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (SELECT 1 FROM fixture_audit_fault
                           WHERE action = NEW.action AND result = NEW.result) THEN
                    RAISE EXCEPTION 'fixture audit write failure';
                END IF;
                RETURN NEW;
            END;
            $$;
        """)
        )
        await db.execute(
            sa.text("""
            CREATE TRIGGER fixture_audit_failure BEFORE INSERT ON authorization_audit
            FOR EACH ROW EXECUTE FUNCTION fixture_check_audit()
        """)
        )


async def fault(store, *cases):
    async with store.transaction() as db:
        await db.execute(sa.text("DELETE FROM fixture_audit_fault"))
        for action, result in cases:
            await db.execute(
                sa.text("INSERT INTO fixture_audit_fault VALUES (:action, :result)"),
                {"action": action, "result": result},
            )


@process_acceptance
async def test_audit_faults_roll_back_changes_and_never_deliver_unlogged_content(tmp_path):
    async with live_sharing(tmp_path) as (h, upstream, base), AsyncExitStack() as stack:
        a, b = await form_team(*(await sign_up(stack, base, "fault-a", "fault-b")))
        file_id = upstream.selected = await upload(a, "fault.pdf", RAW)
        path = f"/files/{file_id}/content"
        grant_path = f"/files/{file_id}/grants"
        await install_fault(h.store)
        await fault(h.store, ("grant", "changed"))
        assert (await share(a, file_id, b)).status_code == 503
        assert (await a[0].get(grant_path)).json() == {"grants": []}
        await fault(h.store)
        assert (await share(a, file_id, b)).status_code == 204
        await fault(h.store, ("revoke", "changed"))
        assert (await a[0].delete(grant_path, headers=write_scope(a[1]))).status_code == 503
        assert len((await a[0].get(grant_path)).json()["grants"]) == 1

        await fault(h.store, ("download", "allowed"), ("document_read", "allowed"))
        denied_delivery = await b[0].get(path)
        assert (
            denied_delivery.status_code == 503
            and denied_delivery.json()["code"] == "audit_unavailable"
        )
        assert RAW not in denied_delivery.text
        room = await new_chat(b)
        h.env["P32_LEASE_SECONDS"] = "12"
        worker = await h.worker("access-worker")
        allowed_run = await queue_chat(b, room, "browser", file_id)
        assert (await terminal(b, allowed_run))["state"] == "succeeded"
        (doc_step,) = [
            s for s in await h.store.list_steps(allowed_run) if s["tool_name"] == "read_document"
        ]
        assert doc_step["attempt"] >= 2
        assert doc_step["retry_errors"][0]["error"]["retryable"]
        assert json.loads(doc_step["output"])["result"]["error"]["code"] == "audit_unavailable"
        assert RAW not in str(upstream.requests["browser"])

        await fault(
            h.store,
            ("download", "denied"),
            ("document_read", "denied"),
            ("document_unreadable", "returned"),
        )
        assert (await a[0].delete(grant_path, headers=write_scope(a[1]))).status_code == 204
        refused = await b[0].get(path)
        assert refused.status_code == 404 and refused.json() == {"detail": "Resource not found"}
        run_id = await queue_chat(b, await new_chat(b), "unattached")
        assert (await terminal(b, run_id))["state"] == "succeeded"
        refusal = tool_outputs(upstream.requests["unattached"][-1])["first"]
        assert refusal["warnings"] == ["file_not_available_to_this_run"] and refusal["pages"] == []
        assert not await read(h.store, run_id=run_id)
        assert "Authorization audit write failed action=download result=denied" in h.children[
            0
        ].log.read_text(encoding="utf-8")
        logs = worker.log.read_text(encoding="utf-8")
        assert "Authorization audit write failed action=document_read result=denied" in logs
        assert "Authorization audit write failed action=document_unreadable result=returned" in logs
        assert RAW not in logs


async def test_retention_keeps_exact_boundary_and_business_records(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        pdf = await pdf_upload(client, paper(RAW))
        assert pdf.status_code == 201
        file_id = pdf.json()["id"]
        await FileSharing(store).grant(
            auth(), file_id, GrantRequest(kind="member", recipient_user_id="user-a2")
        )
        base = datetime(2026, 1, 15, tzinfo=UTC)
        actor = {"tenant_id": "tenant-a", "user_id": "user-a"}
        async with store.transaction() as db:
            for offset in (timedelta(microseconds=-1), timedelta(0), timedelta(microseconds=1)):
                await write_event(
                    db,
                    actor,
                    action="member_activate",
                    resource_type="membership",
                    resource_id="user-a",
                    result="changed",
                    reason="fixture",
                    target_user_id="user-a",
                    request_id=uuid4().hex,
                    created_at=base - timedelta(days=30) + offset,
                )
            assert await purge_events(db, 30, now=base) == 1
            assert await purge_events(db, 30, now=base) == 0
            assert await db.scalar(sa.select(sa.func.count()).select_from(memberships)) > 0
            assert await db.scalar(sa.select(sa.func.count()).select_from(file_read_grants)) == 1
        assert (
            len(await read(store, tenant_id="tenant-a", start=base - timedelta(days=30), end=base))
            == 2
        )
        assert (
            await client.get(f"/files/{file_id}/content", headers=headers("user-a2"))
        ).status_code == 200


async def test_operator_database_role_has_only_read_access_to_audit(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, _client):
        store = api.state.store
        role = "audit_reader_" + uuid4().hex[:12]
        async with store.transaction() as db:
            schema = await db.scalar(sa.select(sa.func.current_schema()))
            # PostgreSQL 角色及 schema 名由测试生成，使用驱动的标识符引用。
            quote = db.dialect.identifier_preparer.quote
            qualified = f"{quote(schema)}.authorization_audit"
            await db.execute(sa.text(f"CREATE ROLE {quote(role)} NOLOGIN"))
            await db.execute(sa.text(f"GRANT USAGE ON SCHEMA {quote(schema)} TO {quote(role)}"))
            try:
                async with db.begin_nested():
                    await db.execute(sa.text(f"SET LOCAL ROLE {quote(role)}"))
                    with pytest.raises(sa.exc.DBAPIError, match="permission denied"):
                        async with db.begin_nested():
                            await query_events(db, tenant_id="tenant-a")
                    await db.execute(sa.text("RESET ROLE"))
                await db.execute(sa.text(f"GRANT SELECT ON {qualified} TO {quote(role)}"))
                await db.execute(sa.text(f"SET LOCAL ROLE {quote(role)}"))
                assert await query_events(db, tenant_id="tenant-a") == []
                for table in (login_credentials, login_sessions, memberships):
                    with pytest.raises(sa.exc.DBAPIError, match="permission denied"):
                        async with db.begin_nested():
                            await db.execute(sa.select(table).limit(1))
                for table in (authorization_audit, memberships):
                    with pytest.raises(sa.exc.DBAPIError, match="permission denied"):
                        async with db.begin_nested():
                            await db.execute(table.delete().where(sa.false()))
            finally:
                await db.execute(sa.text("RESET ROLE"))
                await db.execute(sa.text(f"DROP OWNED BY {quote(role)}"))
                await db.execute(sa.text(f"DROP ROLE {quote(role)}"))
