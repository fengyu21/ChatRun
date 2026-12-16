"""Acceptance checks for the single supported chat write path."""

import asyncio

import pytest
import sqlalchemy as sa
from app.contracts import ModelResponse
from app.db.schema import messages, runs
from app.db.store import Store, timestamp
from conftest import (
    StubModel,
    auth,
    conversation,
    database_settings,
    headers,
    running_app,
    wait_run,
)
from test_r02_chat_history import inspect_message, receipt, send, transcript


async def test_chat_retirement_preserves_modern_receipts_and_run_diagnostics(tmp_path):
    wire = []

    class Model(StubModel):
        async def complete(self, request):
            wire.append([m.content for m in request.messages if m.role == "user"])
            return ModelResponse(text="Formal answer")

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        room = await conversation(client)
        store = api.state.store
        stale = await client.post(
            "/runs",
            json={"conversation_id": room, "message": "same", "target_run_id": "old"},
            headers=headers(key="old"),
        )
        assert stale.status_code == 410
        malformed = await client.post(
            f"/conversations/{room}/messages",
            json={"message": "same", "target_run_id": "old"},
            headers=headers(key="old"),
        )
        assert malformed.status_code == 422
        assert await transcript(client, room) == []
        assert "post" not in api.openapi()["paths"].get("/runs", {})

        first, second = [await receipt(client, room, "same", key) for key in ("first", "second")]
        assert first != second
        assert await receipt(client, room, "same", "first") == first
        assert (await send(client, room, "different", "first")).status_code == 409
        rows = [await inspect_message(store, mid) for mid in (first, second)]
        assert rows[0]["run_id"] == rows[1]["run_id"]
        assert all(row["consumed_step_id"] is None for row in rows)
        rid = rows[0]["run_id"]

    async with running_app(tmp_path, model=Model()) as (api, client):
        assert (await wait_run(client, rid))["state"] == "succeeded"
        assert wire == [["same", "same"]]
        history = await transcript(client, room)
        assert [row["id"] for row in history if row["role"] == "user"] == [first, second]
        current = [await inspect_message(api.state.store, mid) for mid in (first, second)]
        assert current[0]["consumed_step_id"] == current[1]["consumed_step_id"] is not None
        trace = await client.get(f"/runs/{rid}/trace", headers=headers())
        assert trace.status_code == 200
        denied = await client.get(f"/runs/{rid}", headers=headers("user-b"))
        assert denied.status_code == 404


async def test_concurrent_empty_schema_startup_installs_one_guard(tmp_path):
    settings = await database_settings(tmp_path)
    first = Store(settings.database_url, settings.database_schema)
    second = Store(settings.database_url, settings.database_schema)
    try:
        await asyncio.gather(first.check_schema(), second.check_schema())
        async with first.engine.connect() as db:
            assert await db.scalar(sa.text("SELECT to_regclass('runs_one_appendable_chat')"))
            assert (
                await db.scalar(
                    sa.text(
                        "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'runs'::regclass "
                        "AND tgname = 'require_chat_input_version'"
                    )
                )
                == 1
            )
    finally:
        await first.close()
        await second.close()


async def test_guard_setup_refuses_a_nonempty_legacy_schema_without_mutating_it(tmp_path):
    settings = await database_settings(tmp_path)
    store = Store(settings.database_url, settings.database_schema)
    try:
        room = (await store.create_conversation(auth()))["id"]
        owner = {"tenant_id": "tenant-a", "user_id": "user-a", "conversation_id": room}
        now = timestamp()
        async with store.transaction() as db:
            await db.execute(
                runs.insert().values(
                    id="old-run",
                    **owner,
                    trigger="message",
                    state="queued",
                    created_at=now,
                    input_message_id="old-message",
                    request_fingerprint="old",
                )
            )
            await db.execute(
                messages.insert().values(
                    id="old-message",
                    **owner,
                    run_id="old-run",
                    role="user",
                    content="Old input",
                    created_at=now,
                )
            )
        with pytest.raises(RuntimeError, match="nonempty schema without the v2 guard"):
            await store.check_schema()
        async with store.engine.connect() as db:
            assert await db.scalar(sa.select(messages.c.content)) == "Old input"
            assert await db.scalar(sa.select(runs.c.input_version)) == 1
            assert (
                await db.scalar(sa.text("SELECT to_regclass('runs_one_appendable_chat')")) is None
            )
    finally:
        await store.close()


@pytest.mark.parametrize(
    "damage",
    [
        "DROP TRIGGER require_chat_input_version ON runs",
        "ALTER TABLE runs DISABLE TRIGGER require_chat_input_version",
        "DROP INDEX runs_one_appendable_chat",
    ],
)
async def test_partial_chat_guards_fail_closed(tmp_path, damage):
    settings = await database_settings(tmp_path)
    store = Store(settings.database_url, settings.database_schema)
    try:
        await store.check_schema()
        async with store.transaction() as db:
            await db.execute(sa.text(damage))
        with pytest.raises(RuntimeError, match="Incomplete v2 chat guards"):
            await store.check_schema()
    finally:
        await store.close()
