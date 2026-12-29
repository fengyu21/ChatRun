import asyncio
import os
from dataclasses import replace

import pytest
import sqlalchemy as sa
from app.agent.context import RunContext
from app.contracts import ModelDelta, ModelResponse, failure
from app.db import quota
from app.db.execution import RunExecution
from app.db.schema import (
    file_objects,
    files,
    message_files,
    messages,
    run_events,
    run_files,
    runs,
    steps,
)
from app.worker import running_worker
from conftest import (
    ROOT,
    StubModel,
    conversation,
    database_settings,
    headers,
    running_app,
    wait_run,
)
from test_auth_sessions import login, register, write_scope
from test_file_upload_http import live_api, paper, pdf_upload
from test_schedules import FRIDAY, WEEK, Clock, create
from test_worker_processes import (
    ProcessHarness,
    Upstream,
    expire_stopped_lease,
    until,
    upstream_server,
    wait_marker,
)


async def send(client, cid, text, key, *, attachments=(), user="user-a"):
    return await client.post(
        f"/conversations/{cid}/messages",
        headers=headers(user, key),
        json=dict(message=text, attachment_ids=list(attachments)),
    )


async def receipt(client, cid, text, key):
    response = await send(client, cid, text, key)
    assert response.status_code == 202, response.text
    return response.json()["message_id"]


async def transcript(client, cid):
    response = await client.get(f"/conversations/{cid}/messages", headers=headers())
    assert response.status_code == 200
    return response.json()["messages"]


async def remove_uploaded_pdf(store, file_id: str) -> None:
    """Simulate the loss of a previously submitted PDF before the next input freeze."""
    async with store.engine.connect() as db:
        key = await db.scalar(
            sa.select(file_objects.c.storage_key).where(
                file_objects.c.file_id == file_id, file_objects.c.state == "active"
            )
        )
    assert key is not None
    await store.workspace.objects.delete(key)
    async with store.transaction() as db:
        await db.execute(message_files.delete().where(message_files.c.file_id == file_id))
        await db.execute(file_objects.delete().where(file_objects.c.file_id == file_id))
        await quota.release_deleted(db, files, files.c.id == file_id)


async def inspect_message(store, mid):
    async with store.engine.connect() as db:
        return (await db.execute(sa.select(messages).where(messages.c.id == mid))).mappings().one()


@pytest.mark.parametrize("switch_before_recheck", [False, True])
async def test_tenant_switch_at_submission_recheck(tmp_path, monkeypatch, switch_before_recheck):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (
        api,
        client,
    ):
        await register(client, "switch-submit")
        view = await login(client, "switch-submit")
        scope = write_scope(view)
        team = await client.post("/teams", json={"name": "Second tenant"}, headers=scope)
        assert team.status_code == 201, team.text
        room = await client.post("/conversations", json={}, headers=scope)
        assert room.status_code == 201
        cid = room.json()["id"]
        store = api.state.store
        recheck = store.revalidate_chat_actor
        entered, release = asyncio.Event(), asyncio.Event()

        async def hold(db, auth):
            if not switch_before_recheck:
                await recheck(db, auth)
            entered.set()
            await release.wait()
            if switch_before_recheck:
                await recheck(db, auth)

        monkeypatch.setattr(store, "revalidate_chat_actor", hold)
        pending = asyncio.create_task(
            client.post(
                f"/conversations/{cid}/messages",
                json={"message": "Old tenant request"},
                headers=scope | {"Idempotency-Key": "while-switching"},
            )
        )
        try:
            await asyncio.wait_for(entered.wait(), 5)
            shifted = await asyncio.wait_for(
                client.post(
                    "/auth/tenant",
                    json={"tenant_id": team.json()["id"]},
                    headers=scope,
                ),
                5,
            )
            assert shifted.status_code == 200, shifted.text
        finally:
            release.set()
        response = await pending
        if switch_before_recheck:
            assert response.status_code == 403 and response.json()["code"] == "identity_changed"
        else:
            assert response.status_code == 202 and "set-cookie" not in response.headers
            message = await inspect_message(store, response.json()["message_id"])
            assert (message["tenant_id"], message["conversation_id"]) == (view["tenant_id"], cid)
        async with store.engine.connect() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(runs)) == int(
                not switch_before_recheck
            )


async def test_e1_concurrent_submissions_and_stable_scoped_receipts(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        cid, other = await conversation(client), await conversation(client)
        a, b = await asyncio.gather(
            receipt(client, cid, "same", "a"), receipt(client, cid, "same", "b")
        )
        assert a != b
        assert await receipt(client, cid, "same", "a") == a
        assert (await send(client, cid, "different", "a")).status_code == 409
        assert (await send(client, other, "same", "a")).status_code == 409
        retired = await client.post(
            "/runs", json={"conversation_id": cid, "message": "old"}, headers=headers(key="old")
        )
        assert retired.status_code == 410
        rows = await transcript(client, cid)
        assert {row["id"] for row in rows} == {a, b}
        assert {row["input_state"] for row in rows} == {"pending"}
        assert len({row["run_id"] for row in rows}) == 1
        assert "idempotency_key" not in rows[0] and "request_fingerprint" not in rows[0]

        race = await asyncio.gather(
            send(client, cid, "race", "cross"), send(client, other, "race", "cross")
        )
        assert sorted(res.status_code for res in race) == [202, 409]
        off_scope = other if race[0].status_code == 202 else cid
        resolved = await client.post(
            f"/conversations/{off_scope}/messages/resolve",
            headers=headers(),
            json={"keys": ["cross"]},
        )
        assert resolved.json() == {"receipts": [{"key": "cross", "state": "missing"}]}
        async with api.state.store.engine.connect() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(runs)) == (
                1 if race[0].status_code == 202 else 2
            )


async def test_e2_queued_stop_keeps_both_inputs_unexecuted_and_deletable(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        ids = [await receipt(client, cid, text, text) for text in ("M1", "M2")]
        original = (await inspect_message(api.state.store, ids[0]))["run_id"]
        response = await client.post(f"/runs/{original}/cancel", headers=headers())
        assert response.status_code == 200 and response.json()["state"] == "cancelled"
        rows = await transcript(client, cid)
        assert [(row["id"], row["input_state"]) for row in rows] == [
            (mid, "unexecuted") for mid in ids
        ]
        status = (await client.get(f"/conversations/{cid}/status", headers=headers())).json()
        assert status["active_runs"] == []
        for mid in ids:
            row = await inspect_message(api.state.store, mid)
            assert row["history_seq"] is row["consumed_step_id"] is None
        assert (await client.delete(f"/conversations/{cid}", headers=headers())).status_code == 204


@pytest.mark.parametrize("fail_first", [None, "upstream", "interrupted"])
async def test_e3_model_receipt_transfer_preserves_inputs_and_history(tmp_path, fail_first):
    entered, release = asyncio.Event(), asyncio.Event()
    wire = []

    class Model(StubModel):
        async def complete(self, request):
            wire.append([m.content for m in request.messages if m.role in ("user", "assistant")])
            if len(wire) == 1:
                entered.set()
                await release.wait()
                if fail_first == "upstream":
                    raise failure("upstream_permanent", "fixture_upstream", "Fixture", "model")
                if fail_first == "interrupted":
                    raise failure("internal", "worker_interrupted", "Fixture", "runtime")
                return ModelResponse(text="A1")
            return ModelResponse(text="A2")

    async with running_app(tmp_path, model=Model()) as (api, client):
        store = api.state.store
        cid = await conversation(client)
        first = await receipt(client, cid, "M1", "first")
        try:
            await asyncio.wait_for(entered.wait(), 5)
            before = await inspect_message(store, first)
            assert before["consumed_step_id"] and before["history_seq"]
            second = await receipt(client, cid, "M2", "second")
            pending = await inspect_message(store, second)
            assert pending["run_id"] == before["run_id"] and pending["consumed_step_id"] is None
        finally:
            release.set()
        end = await wait_run(client, before["run_id"])
        assert end["state"] == ("failed" if fail_first else "succeeded"), end
        after = await inspect_message(store, second)
        if fail_first == "interrupted":
            assert after["run_id"] == before["run_id"] and after["history_seq"] is None
            assert (await transcript(client, cid))[-1]["input_state"] == "unexecuted"
            assert wire == [["M1"]]
            return
        assert after["position"] == pending["position"] and after["run_id"] != before["run_id"]
        assert (await wait_run(client, after["run_id"]))["state"] == "succeeded"
        assert await receipt(client, cid, "M2", "second") == second
        assert wire == [["M1"], ["M1", "M2"] if fail_first else ["M1", "A1", "M2"]]
        async with store.engine.connect() as db:
            frozen = await db.scalar(
                sa.select(steps.c.input_message_ids).where(steps.c.id == before["consumed_step_id"])
            )
        assert frozen == [first]
        assert (await client.delete(f"/conversations/{cid}", headers=headers())).status_code == 204


async def test_post_acceptance_inputs_transfer_once(tmp_path, monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()
    wire = []
    original = RunContext._build_request

    async def hold(self, step_id):
        result = await original(self, step_id)
        entered.set()
        await release.wait()
        return result

    class Model(StubModel):
        async def complete(self, request):
            wire.append([message.content for message in request.messages if message.role == "user"])
            return ModelResponse(text="A1")

    monkeypatch.setattr(RunContext, "_build_request", hold)
    async with running_app(tmp_path, model=Model()) as (api, client):
        room = await conversation(client)
        first = await receipt(client, room, "M1", "first")
        try:
            await asyncio.wait_for(entered.wait(), 5)
            later = [await receipt(client, room, text, text) for text in ("M2", "M3")]
        finally:
            release.set()
        row = await inspect_message(api.state.store, first)
        assert (await wait_run(client, row["run_id"]))["state"] == "succeeded"
        successor = (await inspect_message(api.state.store, later[0]))["run_id"]
        assert successor != row["run_id"]
        assert (await wait_run(client, successor))["state"] == "succeeded"
        assert wire == [["M1"], ["M1", "M2", "M3"]]
        row = await inspect_message(api.state.store, first)
        async with api.state.store.engine.connect() as db:
            snapshot = await db.scalar(
                sa.select(steps.c.input_message_ids).where(steps.c.id == row["consumed_step_id"])
            )
        assert snapshot == [first]
        page = await client.get(f"/conversations/{room}/messages?limit=2", headers=headers())
        assert [item["content"] for item in page.json()["messages"]] == ["M1", "A1"]
        cursor = page.json()["next_after"]
        page2 = await client.get(
            f"/conversations/{room}/messages?limit=2&after={cursor}", headers=headers()
        )
        assert [item["id"] for item in page2.json()["messages"]] == later
        assert [item["content"] for item in await transcript(client, room)] == [
            "M1",
            "A1",
            "M2",
            "M3",
            "A1",
        ]


async def test_stopping_running_run_keeps_visible_prefix_in_next_history(tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()
    wire = []

    class Model:
        async def stream(self, request):
            wire.append([m.content for m in request.messages if m.role in ("user", "assistant")])
            if len(wire) == 1:
                yield ModelDelta(text="A1")
                entered.set()
                await release.wait()
                yield ModelResponse(text="A1")
            else:
                yield ModelDelta(text="A2")
                yield ModelResponse(text="A2")

    async with running_app(tmp_path, model=Model()) as (api, client):
        store = api.state.store
        cid = await conversation(client)
        first = await receipt(client, cid, "M1", "first")
        try:
            await asyncio.wait_for(entered.wait(), 5)
            original = (await inspect_message(store, first))["run_id"]
            cancelled = await client.post(f"/runs/{original}/cancel", headers=headers())
            assert cancelled.status_code in (200, 202)
            next_message = await receipt(client, cid, "M2", "second")
        finally:
            release.set()
        following = (await inspect_message(store, next_message))["run_id"]
        assert following != original
        assert (await wait_run(client, original))["state"] == "cancelled"
        assert (await wait_run(client, following))["state"] == "succeeded"
        assert wire == [["M1"], ["M1", "[Interrupted assistant response]\nA1", "M2"]]
        entries = await transcript(client, cid)
        assert [row["content"] for row in entries] == ["M1", "A1", "M2", "A2"]
        assert entries[1]["interrupted"]


@pytest.mark.parametrize("deleted", [False, True])
async def test_attachment_visible_to_composer_before_freeze_and_consumed_once(
    tmp_path, monkeypatch, deleted
):
    entered, release = asyncio.Event(), asyncio.Event()
    original = RunExecution.accept_model
    wire = []

    async def before_freeze(self, *args, **kwargs):
        entered.set()
        await release.wait()
        return await original(self, *args, **kwargs)

    class Model(StubModel):
        async def complete(self, request):
            wire.append(request)
            return ModelResponse(text="A1")

    monkeypatch.setattr(RunExecution, "accept_model", before_freeze)
    async with running_app(tmp_path, model=Model()) as (api, client):
        room = await conversation(client)
        uploaded = await pdf_upload(client, paper("Synthetic evidence"))
        assert uploaded.status_code == 201
        fid = uploaded.json()["id"]
        accepted = await send(client, room, "M1", "document", attachments=[fid])
        assert accepted.status_code == 202
        mid = accepted.json()["message_id"]
        try:
            await asyncio.wait_for(entered.wait(), 5)
            pending = await inspect_message(api.state.store, mid)
            view = await client.get(f"/files?conversation_id={room}", headers=headers())
            assert [file["id"] for file in view.json()["files"]] == [fid]
            async with api.state.store.engine.connect() as db:
                assert not await db.scalar(sa.select(run_files.c.file_id))
            assert pending["consumed_step_id"] is None and not wire
            if deleted:
                await remove_uploaded_pdf(api.state.store, fid)
        finally:
            release.set()
        assert (await wait_run(client, pending["run_id"]))["state"] == "succeeded"
        assert [m.content for m in wire[0].messages if m.role == "user"] == ["M1"]
        references = [m.content for m in wire[0].messages if m.role == "reference"]
        assert any(fid in text for text in references) is not deleted
        assert ("A submitted attachment is unavailable." in references) is deleted
        async with api.state.store.engine.connect() as db:
            assert await db.scalar(sa.select(run_files.c.file_id)) == (None if deleted else fid)
        assert (await inspect_message(api.state.store, mid))["consumed_step_id"]


async def test_commit_conflict_replays_submission_but_freeze_ack_loss_reuses_checkpoint(
    tmp_path, monkeypatch
):
    calls = 0

    class Model(StubModel):
        async def complete(self, request):
            nonlocal calls
            calls += 1
            return ModelResponse(text="A1")

    async with running_app(tmp_path, model=Model()) as (api, client):
        store = api.state.store
        room = await conversation(client)
        async with store.transaction() as db:
            await db.execute(sa.text("CREATE SEQUENCE fixture_commit_retry"))
            await db.execute(
                sa.text("""
                CREATE FUNCTION fixture_fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.role = 'user' AND nextval('fixture_commit_retry') = 1 THEN
                        RAISE EXCEPTION 'fixture transaction rollback' USING ERRCODE = '40001';
                    END IF;
                    RETURN NEW;
                END $$
            """)
            )
            await db.execute(
                sa.text("""
                CREATE CONSTRAINT TRIGGER fixture_fail_commit AFTER INSERT ON messages
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_fail_commit()
            """)
            )
        original = store.run_retryable_transaction

        async def lost_ack(name, operation):
            result = await original(name, operation)
            if name == "checkpoint_model":
                raise OSError("Fixture lost the freeze commit receipt")
            return result

        monkeypatch.setattr(store, "run_retryable_transaction", lost_ack)
        mid = await receipt(client, room, "M1", "send")
        run_id = (await inspect_message(store, mid))["run_id"]
        assert (await wait_run(client, run_id))["state"] == "succeeded"
        assert await receipt(client, room, "M1", "send") == mid
        async with store.engine.connect() as db:
            assert await db.scalar(sa.text("SELECT last_value FROM fixture_commit_retry")) == 2
            assert await db.scalar(sa.select(sa.func.count()).select_from(runs)) == 1
            assert (
                await db.scalar(
                    sa.select(sa.func.count())
                    .select_from(run_events)
                    .where(
                        run_events.c.payload["type"].astext == "inputs.applied",
                    )
                )
                == 1
            )
        assert calls == 1


async def test_schedule_freezes_on_claim_and_distinguishes_null_cutoff_from_zero(tmp_path):
    clock = Clock()
    wire = []

    class Model(StubModel):
        async def complete(self, request):
            wire.append([m.content for m in request.messages if m.role in ("user", "assistant")])
            return ModelResponse(text="Fixture answer")

    settings = replace(await database_settings(tmp_path), schedule_scan_interval=3600)
    async with live_api(settings, clock=clock, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        assert (await create(client, room, instruction="Review fixture")).status_code == 201
        clock.now = FRIDAY
        (untouched,) = await api.state.service.scan_due()
        assert (
            await client.post(f"/runs/{untouched}/cancel", headers=headers())
        ).status_code == 200
        denied = await client.post(f"/runs/{untouched}/rerun", headers=headers(key="unclaimed"))
        assert denied.status_code == 409 and denied.json()["code"] == "task_rerun_unavailable"
        clock.now += WEEK
        (scheduled,) = await api.state.service.scan_due()
        mid = await receipt(client, room, "New chat during queueing", "chat")
        chat = (await inspect_message(store, mid))["run_id"]
        async with running_worker(store, settings, model=Model()):
            assert (await wait_run(client, chat))["state"] == "succeeded"
            assert (await wait_run(client, scheduled))["state"] == "succeeded"
        async with store.engine.connect() as db:
            assert (
                await db.scalar(sa.select(runs.c.history_cutoff).where(runs.c.id == untouched))
                is None
            )
            cutoff = await db.scalar(sa.select(runs.c.history_cutoff).where(runs.c.id == scheduled))
            assert cutoff > 0
        assert wire[1][:-1] == ["New chat during queueing", "Fixture answer"]
        assert wire[1][-1].endswith("Review fixture")

        empty_room = await conversation(client)
        assert (
            await create(client, empty_room, key="empty", instruction="Empty history")
        ).status_code == 201
        # 仅触发第二个会话的首次执行，避免重复排期参与对照。
        plan = (await client.get("/schedules", headers=headers())).json()["schedules"]
        empty_plan = next(item for item in plan if item["conversation_id"] == empty_room)
        clock.now += WEEK
        empty = await api.state.service.schedules.claim_due(empty_plan["id"], clock.now)
        async with running_worker(store, settings, model=Model()):
            assert (await wait_run(client, empty))["state"] == "succeeded"
            later_mid = await receipt(client, empty_room, "Later chat", "later")
            later = (await inspect_message(store, later_mid))["run_id"]
            assert (await wait_run(client, later))["state"] == "succeeded"
            rerun = await client.post(f"/runs/{empty}/rerun", headers=headers(key="frozen-zero"))
            assert rerun.status_code == 202, rerun.text
            rerun_id = rerun.json()["run_id"]
            assert (await wait_run(client, rerun_id))["state"] == "succeeded"
        async with store.engine.connect() as db:
            boundaries = list(
                await db.scalars(
                    sa.select(runs.c.history_cutoff).where(
                        runs.c.id.in_((empty, rerun_id)),
                    )
                )
            )
        assert boundaries == [0, 0] and len(wire[-1]) == 1


@pytest.mark.skipif(
    os.getenv("P02_PROCESS_ACCEPTANCE") != "1", reason="Requires independent workers"
)
@pytest.mark.parametrize(
    "boundary", ["before", "after", "before-t1", "after-t1", "before-summary", "after-summary"]
)
async def test_independent_worker_recovers_before_and_after_freeze(tmp_path, boundary):
    upstream = Upstream()
    settings = await database_settings(tmp_path)
    async with upstream_server(upstream) as base:
        harness = ProcessHarness(settings, tmp_path, base)
        harness.probe_file = "r02_worker_probe.py"
        harness.env["P32_LEASE_SECONDS"] = "12"
        try:
            await harness.start_api()
            room = await conversation(harness.client)
            summary = boundary.endswith("-summary")
            if summary:
                from test_context_replacement import seed_history

                await seed_history(harness.client, room, harness.store, settings)
                harness.env.update(P1_MODEL_CONTEXT_TOKENS="8000", P0_MODEL_MAX_TOKENS="256")
            a = await harness.worker("a", boundary)
            mid = await receipt(harness.client, room, "P32 freeze-probe", "freeze")
            hold = await wait_marker(harness, "freeze-held")
            before = await harness.row(messages, mid)
            assert before["consumed_step_id"] == hold["step_id"]
            if boundary == "before-t1":
                assert before["history_seq"] is None
                late = None
            else:
                step = await harness.row(steps, hold["step_id"])
                assert step["inputs_accepted"] and step["input_message_ids"] == [mid]
                assert (step["execution"] is not None) == (boundary == "after")
                assert step["base_version"] == int(boundary == "after-summary")
                late = await receipt(harness.client, room, "P32 after-freeze", "late")
                assert (await harness.row(messages, late))["run_id"] == before["run_id"]
            assert upstream.calls["freeze-probe"] == 0
            await a.kill()
            await expire_stopped_lease(harness, before["run_id"], 1)
            await harness.worker("b", "resume" if summary else None)
            result = await wait_run(harness.client, before["run_id"])
            assert result["state"] == "succeeded", result
            after = await harness.row(messages, mid)
            assert after["consumed_step_id"] and after["history_seq"]
            if late:
                assert after["consumed_step_id"] == hold["step_id"]
                assert before["history_seq"] == after["history_seq"]
                assert (await harness.row(messages, late))["run_id"] != before["run_id"]
            if summary:
                assert (harness.directory / "summary-resume.json").exists() == (
                    boundary == "before-summary"
                )
            assert upstream.calls["freeze-probe"] == 1
        finally:
            await harness.close()


@pytest.mark.skipif(os.getenv("P02_BROWSER_ACCEPTANCE") != "1", reason="Requires Chromium")
@pytest.mark.parametrize("revoke_before_submit", [False, True])
async def test_browser_resolves_lost_receipt_and_restores_invalid_attachments(
    tmp_path, revoke_before_submit
):
    class Model(StubModel):
        async def complete(self, request):
            return ModelResponse(text="Fixture browser answer.")

    settings = await database_settings(tmp_path)
    async with live_api(settings, local_frontend=True, embedded_worker=False) as (api, client):
        room = await conversation(client)
        attachments = []
        for name in ("available", "removed", "replacement"):
            document = await pdf_upload(client, paper(name), key=name, name=f"{name}.pdf")
            assert document.status_code == 201
            attachments.append(document.json()["id"])
        queued = await send(
            client, room, "Recover this message", "recover", attachments=attachments[:2]
        )
        assert queued.status_code == 202
        original = await inspect_message(api.state.store, queued.json()["message_id"])
        assert (
            await client.post(f"/runs/{original['run_id']}/cancel", headers=headers())
        ).status_code == 200
        await remove_uploaded_pdf(api.state.store, attachments[1])

        browser = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/chat-stream.mjs"),
            str(client.base_url.copy_with(path="/")),
            str(tmp_path),
            room,
            attachments[0],
            attachments[2] if revoke_before_submit else "",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        done = asyncio.Event()

        async def start_worker_after_browser_checks():
            if revoke_before_submit:

                async def revocation_requested():
                    return (tmp_path / "revoke-next").exists() or done.is_set()

                await until(revocation_requested, "Browser did not request revocation", seconds=45)
                if done.is_set():
                    return
                await remove_uploaded_pdf(api.state.store, attachments[0])
                (tmp_path / "revoked").touch()

            async def ready():
                return (tmp_path / "browser-ready").exists() or done.is_set()

            await until(ready, "Browser did not release the Worker", seconds=65)
            if done.is_set():
                return
            async with running_worker(api.state.store, settings, model=Model()):
                await done.wait()

        worker = asyncio.create_task(start_worker_after_browser_checks())
        try:
            async with asyncio.timeout(70):
                _, stderr = await browser.communicate()
        finally:
            done.set()
            if browser.returncode is None:
                browser.kill()
                await browser.wait()
            await worker
        assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
        rows = await transcript(client, room)
        assert rows[0]["input_state"] == "unexecuted"
        assert len(rows) == 5 and len({row["run_id"] for row in rows[1:]}) == 1
        assert rows[-2]["content"] == "Existing draft\n\nRecover this message"
        assert rows[-1]["content"] == "Fixture browser answer."
