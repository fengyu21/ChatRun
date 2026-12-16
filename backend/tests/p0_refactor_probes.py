"""Opt-in P0 review probes. Run this file explicitly to check the target behavior."""

import asyncio

import sqlalchemy as sa
from app.agent.tools import ToolExecutionContext
from app.contracts import ModelResponse
from app.db.run_lease import RunLease
from app.db.schema import execution_parts, files, messages, runs
from conftest import StubModel, conversation, headers, parse_sse, running_app, submit, wait_run
from test_p2_context import WireModel, output


async def queued_runs(api, cid):
    async with api.state.store.engine.connect() as db:
        return (
            await db.scalars(
                sa.select(runs.c.id).where(
                    runs.c.conversation_id == cid,
                    runs.c.state == "queued",
                    runs.c.trigger == "message",
                    runs.c.cancel_requested_at.is_(None),
                )
            )
        ).all()


async def transcript(client, cid):
    response = await client.get(f"/conversations/{cid}/messages", headers=headers())
    assert response.status_code == 200
    return response.json()["messages"]


async def terminal_event(client, run_id):
    response = await client.get(f"/runs/{run_id}/events", headers=headers())
    assert response.status_code == 200
    events = parse_sse(response.text)
    (finished,) = [event for event in events if event["type"] == "run.finished"]
    assert finished == events[-1]
    return finished["data"]


async def two_first_submissions(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        responses = await asyncio.gather(
            submit(client, cid, "M1", key="k1"), submit(client, cid, "M2", key="k2")
        )
        assert [response.status_code for response in responses] == [202, 202]
        receipts = [response.json()["run_id"] for response in responses]
        rows = await transcript(client, cid)
        assert {row["content"] for row in rows} == {"M1", "M2"}
        assert len(rows) == 2 and all(row["role"] == "user" for row in rows)
        return receipts, await queued_runs(api, cid)


async def cancel_queued_with_supplement(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        cid = await conversation(client)
        first = await submit(client, cid, "M1", key="k1")
        assert first.status_code == 202
        rid = first.json()["run_id"]
        pending = await submit(client, cid, "M2", key="k2")
        assert pending.status_code == 202 and pending.json()["run_id"] == rid
        assert first.json()["message_id"] != pending.json()["message_id"]
        response = await client.post(f"/runs/{rid}/cancel", headers=headers())
        assert response.status_code == 200 and response.json()["state"] == "cancelled"
        finished = await terminal_event(client, rid)
        assert finished["state"] == "cancelled"
        return finished, await queued_runs(api, cid), await transcript(client, cid)


async def late_input_handoff(tmp_path):
    entered, resume = asyncio.Event(), asyncio.Event()

    async def respond(body):
        if any(row["role"] == "user" and row["content"] == "M2" for row in body["messages"]):
            return output("A2")
        entered.set()
        await resume.wait()
        return output("A1")

    model = WireModel(respond)
    async with running_app(tmp_path, model=model) as (api, client):
        cid = await conversation(client)
        first = await submit(client, cid, "M1", key="k1")
        assert first.status_code == 202
        first_id = first.json()["run_id"]
        try:
            await asyncio.wait_for(entered.wait(), 5)
            second = await submit(client, cid, "M2", key="k2")
            assert second.status_code == 202 and second.json()["run_id"] == first_id
        finally:
            resume.set()
        assert (await wait_run(client, first_id))["state"] == "succeeded"
        second_id = (await terminal_event(client, first_id))["followup_run_id"]
        assert second_id != first_id
        assert (await wait_run(client, second_id))["state"] == "succeeded"
        assert (await terminal_event(client, second_id))["state"] == "succeeded"
        assert [row["content"] for row in await transcript(client, cid)] == ["M1", "A1", "M2", "A2"]
        async with api.state.store.engine.connect() as db:
            positions = dict(
                (
                    await db.execute(
                        sa.select(messages.c.content, messages.c.position).where(
                            messages.c.conversation_id == cid
                        )
                    )
                )
                .tuples()
                .all()
            )
        first_request, second_request = [
            [
                row["content"]
                for row in body["messages"]
                if row["role"] in ("user", "assistant")
                and not row["content"].startswith("Runtime state for this Run.")
            ]
            for body in model.requests
        ]
        assert first_request == ["M1"]
        return second_request, positions


async def concurrent_report_reservations(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False, file_quota_bytes=100) as (api, client):
        store = api.state.store
        workspace = store.workspace
        contexts = []
        for worker in ("one", "two"):
            cid = await conversation(client)
            response = await submit(client, cid, worker, key=worker)
            assert response.status_code == 202
            run_id = response.json()["run_id"]
            run = await store.claim_run(worker, 30, run_id=run_id)
            assert run["id"] == run_id
            step = await store.start_step(run, "tool", 1, tool_name="create_report")
            contexts.append(
                ToolExecutionContext(
                    run_id,
                    step,
                    "call",
                    run["tenant_id"],
                    run["user_id"],
                    lease=RunLease.from_run(run),
                )
            )

        reserve = workspace._reserve_quota
        both_checked = asyncio.Event()
        checks = []

        async def pause_after_check(db, owner, size):
            await reserve(db, owner, size)
            checks.append(size)
            if len(checks) == 2:
                both_checked.set()
            # Bound the wait so the first writer can commit after the P1 fix serializes checks.
            try:
                await asyncio.wait_for(both_checked.wait(), 3)
            except TimeoutError:
                pass

        monkeypatch.setattr(workspace, "_reserve_quota", pause_after_check)
        async with asyncio.timeout(12):
            results = await asyncio.gather(
                *(workspace.stage_report(ctx, "probe.md", b"x" * 60) for ctx in contexts),
                return_exceptions=True,
            )
        async with store.engine.connect() as db:
            sizes = (
                await db.scalars(
                    sa.select(files.c.size_bytes).where(
                        files.c.tenant_id == contexts[0].tenant_id,
                        files.c.user_id == contexts[0].user_id,
                    )
                )
            ).all()
        outcomes = [
            "staged" if isinstance(row, dict) else getattr(row, "code", row) for row in results
        ]
        return checks, sizes, outcomes


async def test_e1_two_tabs_share_one_appendable_run(tmp_path):
    receipts, queued = await two_first_submissions(tmp_path)
    assert len(queued) == 1 and receipts == queued * 2


async def test_e2_cancelled_queue_leaves_no_followup(tmp_path):
    finished, queued, _ = await cancel_queued_with_supplement(tmp_path)
    assert queued == [] and "followup_run_id" not in finished


async def test_e3_preceding_answer_enters_next_request(tmp_path):
    wire, _ = await late_input_handoff(tmp_path)
    assert wire == ["M1", "A1", "M2"]


async def test_e4_repeated_history_in_frozen_inputs(tmp_path):
    class Model(StubModel):
        async def complete(self, request):
            return ModelResponse(text="audit-answer-" + request.messages[-1].content)

    async with running_app(tmp_path, model=Model()) as (api, client):
        cid = await conversation(client)
        for i in range(4):
            response = await submit(client, cid, f"M{i}", key=f"k{i}")
            assert response.status_code == 202
            assert (await wait_run(client, response.json()["run_id"]))["state"] == "succeeded"
        async with api.state.store.engine.connect() as db:
            copies = await db.scalar(
                sa.select(sa.func.count())
                .select_from(execution_parts)
                .where(execution_parts.c.body.contains("audit-answer-M0"))
            )
        print(f"E4: first reply copies after four turns = {copies}")
        assert copies == 3


async def test_e6_two_reports_cannot_exceed_one_owners_quota(tmp_path, monkeypatch):
    checks, sizes, outcomes = await concurrent_report_reservations(tmp_path, monkeypatch)
    print(f"E6: quota=100, checked={checks}, stored={sum(sizes)}, outcomes={outcomes}")
    assert sum(sizes) == 60 and sizes == [60]
    assert outcomes.count("staged") == outcomes.count("file_quota_exceeded") == 1
