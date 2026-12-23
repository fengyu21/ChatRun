import asyncio
from datetime import timedelta

import pytest
import sqlalchemy as sa
from app.db.execution import interrupted as interruption
from app.db.run_lease import LeaseLost, RunLease
from app.db.schema import conversations, file_objects, files, runs, steps
from app.schedules import ScheduleRequest, ScheduleStore
from app.workspace.storage import Workspace
from conftest import MemoryObjects, auth, database_settings, open_store
from conftest import queue_chat as queued
from report_fixture import finish_report, selected_key, start_report
from test_p1_schedules import FRIDAY, Clock


async def test_claim_serializes_conversation_and_rechecks_priority(tmp_path, monkeypatch):
    first, second = await open_store(tmp_path), await open_store(tmp_path)
    try:
        left = (await first.create_conversation(auth()))["id"]
        right = (await first.create_conversation(auth()))["id"]
        clock = Clock()
        scheduler = ScheduleStore(first, clock)
        plan, _ = await scheduler.create(
            auth(),
            ScheduleRequest(
                conversation_id=left,
                instruction="S",
                weekday=5,
                local_time="09:00",
                timezone="Asia/Shanghai",
            ),
            "schedule-priority",
        )
        schedule = await scheduler.claim_due(plan["id"], FRIDAY)
        u1 = await queued(first, left, "U1")
        u2 = await queued(first, left, "U2")
        other = await queued(first, right, "independent")
        # 持有一个会话锁的连接不会挡住另一会话。
        async with first.transaction() as db:
            await db.execute(
                sa.select(conversations.c.id).where(conversations.c.id == left).with_for_update()
            )
            assert (await second.claim_run("B", 30))["id"] == other

        write = first._event

        async def interrupt(*args):
            await write(*args)
            raise OSError("fixture rolls back claim")

        with monkeypatch.context() as patch:
            patch.setattr(first, "_event", interrupt)
            with pytest.raises(OSError, match="rolls back"):
                await first.claim_run("A", 30)
        assert (await first.get_run(auth(), u1))["state"] == "queued"
        events, _ = await first.read_events(auth(), u1, 0)
        assert [event["type"] for event in events] == ["run.created"]
        claims = await asyncio.gather(first.claim_run("A", 30), second.claim_run("B", 30))
        (held,) = [run for run in claims if run]
        assert held["id"] == u1 and held["fencing_token"] == 1
        assert (await first.get_run(auth(), schedule))["state"] == "queued"
        assert u2 == u1
    finally:
        await first.close()
        await second.close()


async def test_waiting_heartbeat_uses_clock_after_row_lock_and_fences_same_worker(tmp_path):
    first, second = await open_store(tmp_path), await open_store(tmp_path)
    try:
        conversation_id = (await first.create_conversation(auth()))["id"]
        run_id = await queued(first, conversation_id, "lease")
        run = await first.claim_run("same-worker", 30)
        old = RunLease.from_run(run)
        # 同名实例仍受代号约束，即使当前 Run 仍有有效执行权。
        async with first.transaction() as db:
            await db.execute(
                runs.update()
                .where(runs.c.id == run_id)
                .values(
                    fencing_token=runs.c.fencing_token + 1,
                    execution_limits=sa.null(),
                )
            )
        current = RunLease(run_id, old.worker_id, old.token + 1)
        assert not await second.renew_lease(old, 30)
        assert await second.renew_lease(current, 30)
        async with first.transaction() as db:
            await db.execute(
                runs.update()
                .where(runs.c.id == run_id)
                .values(lease_until=sa.text("clock_timestamp() + interval '500 milliseconds'"))
            )
        async with first.transaction() as db:
            await first._locked_run(db, run_id)
            renewal = asyncio.create_task(second.renew_lease(current, 30))
            await asyncio.sleep(0.65)
            assert not renewal.done()
            assert await first.reap_expired("reaper", 30) is None
        assert not await renewal
        assert (await second.reap_expired("same-worker", 30)).run_id == run_id
        assert not await first.renew_lease(old, 30)
        with pytest.raises(LeaseLost):
            async with first.transaction() as db:
                await first.require_lease(db, old)
        async with first.engine.connect() as db:
            row = (await db.execute(sa.select(runs).where(runs.c.id == run_id))).mappings().one()
        assert row["fencing_token"] == 3 and row["worker_id"] is row["lease_until"] is None
        assert row["error"]["code"] == "worker_lease_expired"
        events, _ = await first.read_events(auth(), run_id, 0)
        assert events[-1]["data"]["error"]["code"] == "worker_interrupted"
    finally:
        await first.close()
        await second.close()


async def test_reap_skips_locked_run_and_conversation_before_recovering_next(tmp_path, monkeypatch):
    owner, reaper = await open_store(tmp_path), await open_store(tmp_path)
    try:
        left, middle, right = [(await owner.create_conversation(auth()))["id"] for _ in range(3)]
        first, second, third = [await queued(owner, conv, conv) for conv in (left, middle, right)]
        for run_id in (first, second, third):
            assert await owner.claim_run("old-worker", 30, run_id=run_id)
        async with owner.transaction() as db:
            tick = await db.scalar(sa.select(sa.func.clock_timestamp()))
            for run_id, age in ((first, 3), (second, 2), (third, 1)):
                await db.execute(
                    runs.update()
                    .where(runs.c.id == run_id)
                    .values(lease_until=tick - timedelta(seconds=age), execution_limits=sa.null())
                )

        fail = reaper._fail_locked

        async def check_skipped_lock(db, row, error):
            assert row["id"] == third
            async with owner.transaction() as inspector:
                assert (
                    await inspector.scalar(
                        sa.select(conversations.c.id)
                        .where(conversations.c.id == left)
                        .with_for_update(nowait=True)
                    )
                    == left
                )
            return await fail(db, row, error)

        async with owner.transaction() as blocker:
            await owner._locked_run(blocker, first)
            await blocker.scalar(
                sa.select(conversations.c.id).where(conversations.c.id == middle).with_for_update()
            )
            with monkeypatch.context() as patch:
                patch.setattr(reaper, "_fail_locked", check_skipped_lock)
                assert (await reaper.reap_expired("reaper", 30)).run_id == third
            for run_id in (first, second):
                assert (await reaper.get_run(auth(), run_id))["state"] == "running"
            events, state = await reaper.read_events(auth(), third, 0)
            assert state == "failed"
            assert [event["type"] for event in events] == [
                "run.created",
                "run.state",
                "run.recovered",
                "run.recovery_result",
                "run.finished",
            ]
            assert await reaper.reap_expired("reaper", 30) is None
        assert (await reaper.reap_expired("reaper", 30)).run_id == first
        assert (await reaper.reap_expired("reaper", 30)).run_id == second
        assert await reaper.reap_expired("reaper", 30) is None
    finally:
        await owner.close()
        await reaper.close()


async def test_cancelled_report_write_holds_no_locks(tmp_path, monkeypatch):
    store = await open_store(tmp_path)
    objects = MemoryObjects()
    workspace = store.workspace = Workspace(store, await database_settings(tmp_path), objects)
    entered = asyncio.Event()

    async def gated_put(*args):
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(objects, "put", gated_put)
    try:
        conversation_id = (await store.create_conversation(auth()))["id"]
        await queued(store, conversation_id, "report")
        run = await store.claim_run("writer", 30)
        ctx = await start_report(store, run, "fixture", "fixture")
        writing = asyncio.create_task(workspace.reports.stage_report(ctx, "fixture.md", b"fixture"))
        try:
            await asyncio.wait_for(entered.wait(), 5)
            async with store.transaction() as db:
                for table in (runs, steps, files, file_objects):
                    assert list(
                        await db.scalars(sa.select(table.c.id).with_for_update(nowait=True))
                    )
                assert await db.scalar(sa.select(file_objects.c.state)) == "writing"
        finally:
            writing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await writing
        await store.fail_run(ctx.lease, interruption().error)
        await workspace.cleanup.collect_deleted()
        async with store.engine.connect() as db:
            assert not await db.scalar(sa.select(files.c.id))
            assert not await db.scalar(sa.select(file_objects.c.id))
    finally:
        await store.close()


@pytest.mark.parametrize("interrupted", [False, True])
async def test_recovery_keeps_final_report_and_never_publishes_an_expired_draft(
    tmp_path, interrupted
):
    store = await open_store(tmp_path)
    store.workspace = Workspace(store, await database_settings(tmp_path), MemoryObjects())
    try:
        owner = auth()
        conversation_id = (await store.create_conversation(owner))["id"]
        completed = await queued(store, conversation_id, "completed")
        completed_run = await store.claim_run("worker", 30, run_id=completed)
        ctx = await start_report(store, completed_run, "retained", "Retained report")
        ready = await store.workspace.reports.stage_report(ctx, "retained.md", b"Retained report")
        await finish_report(store, ctx, ready)
        final = await store.start_step(completed_run, "model", 2)
        await store.succeed_run(completed_run, final, "Retained reply")
        original, _ = await store.read_events(owner, completed, 0)

        pending = await queued(store, conversation_id, "pending")
        assert await queued(store, conversation_id, "another input") == pending
        other = (await store.create_conversation(owner))["id"]
        waiting = await queued(store, other, "independent")
        if interrupted:
            expired = await store.claim_run("expiring", 30, run_id=pending)
            ctx = await start_report(store, expired, "unpublished", "Still a draft")
            draft = await store.workspace.reports.stage_report(
                ctx, "unpublished.md", b"Still a draft"
            )
            draft_key = await selected_key(store, draft["id"])
            async with store.transaction() as db:
                await db.execute(
                    runs.update()
                    .where(runs.c.id == pending)
                    .values(
                        execution_deadline=sa.func.clock_timestamp(),
                        lease_until=sa.func.clock_timestamp(),
                    )
                )
            recovery = await store.reap_expired("replacement", 30)
            assert recovery.run_id == pending and recovery.run is None
            history, state = await store.read_events(owner, pending, 0)
            assert state == "failed"
            assert history[-1]["type"] == "run.finished"
            assert history[-1]["data"]["error"]["code"] == "execution_timeout"
            assert "followup_run_id" not in history[-1]["data"]
            assert not any(event["type"] == "artifact.created" for event in history)
            async with store.engine.connect() as db:
                assert (
                    await db.scalar(sa.select(files.c.state).where(files.c.id == draft["id"]))
                    == "deleted"
                )
            await store.workspace.cleanup.collect_deleted()
            assert draft_key not in store.workspace.objects.data
        else:
            assert (await store.get_run(owner, pending))["state"] == "queued"
        assert (await store.get_run(owner, waiting))["state"] == "queued"
        assert (await store.read_events(owner, completed, 0))[0] == original
        (saved_reply,) = [
            row
            for row in await store.list_messages(owner, conversation_id)
            if row["role"] == "assistant"
        ]
        assert saved_reply["content"] == "Retained reply"
        assert (
            store.workspace.objects.data[await selected_key(store, ready["id"])]
            == b"Retained report"
        )
    finally:
        await store.close()
