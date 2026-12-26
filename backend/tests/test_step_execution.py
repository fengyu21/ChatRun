from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import pytest
import sqlalchemy as sa
from app.agent.retry import retry_after
from app.config import Settings
from app.contracts import RunError
from app.db.run_lease import LeaseLost, RunLease
from app.db.schema import execution_parts, runs
from conftest import (
    auth,
    conversation,
    headers,
    open_store,
    queue_chat,
    running_app,
    submit,
    wait_run,
)


def test_retry_after_supports_seconds_and_absolute_http_dates():
    deadline = datetime(2030, 1, 2, tzinfo=UTC) + timedelta(seconds=3)
    assert retry_after(format_datetime(deadline, usegmt=True)) == deadline
    assert retry_after("12") == 12
    assert retry_after("-12") is None
    assert retry_after("not a date") is None


@pytest.mark.parametrize(
    "options",
    [
        {"step_attempts": 0},
        {"step_attempts": 1.5},
        {"retry_wait": -1},
        {"retry_base": 2, "retry_cap": 1},
    ],
)
def test_step_retry_configuration_is_validated(options):
    with pytest.raises(ValueError):
        Settings(**options)


async def test_worker_handover_preserves_completed_history_and_fences_previous_owner(tmp_path):
    store = await open_store(tmp_path)
    try:
        actor = auth()
        conv = (await store.create_conversation(actor))["id"]
        completed = await queue_chat(store, conv, "Completed")
        run = await store.claim_run("first", 30, run_id=completed)
        start = await store.start_step(run, "model", 1)
        await store.succeed_run(run, start, "Historical answer")
        events, state = await store.read_events(actor, completed, 0)
        saved = await store.list_messages(actor, conv)

        abandoned = await queue_chat(store, conv, "Abandoned")
        old = await store.claim_run("abandoned-owner", 30, run_id=abandoned)
        step = await store.start_step(old, "model", 1)
        async with store.transaction() as db:
            await db.execute(
                runs.update()
                .where(runs.c.id == abandoned)
                .values(lease_until=sa.func.clock_timestamp())
            )
        recovery = await store.reap_expired("replacement", 30)
        assert recovery.run_id == abandoned and recovery.run["fencing_token"] == 2
        with pytest.raises(LeaseLost):
            await store.succeed_run(old, step, "Old attempt")
        error = RunError(
            category="internal", code="worker_interrupted", message="Interrupted", source="runtime"
        )
        await store.fail_run(RunLease.from_run(recovery.run), error)
        assert (await store.get_run(actor, abandoned))["error"]["code"] == "worker_interrupted"
        assert (await store.list_steps(abandoned))[0]["state"] == "failed"
        assert await store.read_events(actor, completed, 0) == (events, state)
        assert (await store.list_messages(actor, conv))[: len(saved)] == saved
    finally:
        await store.close()


async def test_conversation_delete_removes_private_execution_fragments(tmp_path):
    async with running_app(tmp_path) as (api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv, "Private checkpoint text")).json()["run_id"]
        assert (await wait_run(client, run_id))["state"] == "succeeded"
        store = api.state.store
        async with store.engine.connect() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(execution_parts)) > 0
        assert (await client.delete(f"/conversations/{conv}", headers=headers())).status_code == 204
        async with store.engine.connect() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(execution_parts)) == 0
            assert await db.scalar(sa.select(sa.func.count()).select_from(runs)) == 0
