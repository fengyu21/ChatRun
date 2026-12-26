"""Architecture guards and decoupled pure-DB unit tests for backend/app/db."""

import ast
import asyncio
import hashlib
from pathlib import Path

import pytest
import sqlalchemy as sa
from app.db import quota
from app.db.file_access import MARKDOWN_TYPE
from app.db.schema import file_objects, files
from app.db.store import (
    AttachmentUnavailable,
    ConversationHasActiveRuns,
    IdempotencyConflict,
    ResourceNotFound,
    Store,
    encode,
    ensure_chat_history,
    iso_utc,
    new_id,
    public_error,
    run_origin,
    sql_constraint,
    timestamp,
)
from conftest import auth, open_store
from conftest import queue_chat as queued
from report_fixture import finish_report, start_report

DB_DIR = Path(__file__).resolve().parents[1] / "app" / "db"
FORBIDDEN_PREFIXES = (
    "app.streaming.redis_streams",
    "app.streaming.run_publisher",
    "app.streaming.stream_protocol",
    "app.workspace",
    "app.api",
    "app.worker",
    "app.service",
)


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def test_db_layer_has_zero_upper_layer_imports():
    violations: list[str] = []
    files_scanned = sorted(DB_DIR.glob("*.py"))
    assert files_scanned, f"Expected Python files under {DB_DIR}"
    for path in files_scanned:
        for module in sorted(_imported_modules(path)):
            if any(
                module == prefix or module.startswith(f"{prefix}.")
                for prefix in FORBIDDEN_PREFIXES
            ):
                violations.append(f"{path.name}: imports {module}")
    assert violations == [], f"Reverse dependencies detected in app/db: {violations}"


def test_store_facade_preserves_reexports_and_compatibility_surface():
    for symbol in (
        Store,
        IdempotencyConflict,
        ConversationHasActiveRuns,
        AttachmentUnavailable,
        ResourceNotFound,
        ensure_chat_history,
        sql_constraint,
        timestamp,
        iso_utc,
        new_id,
        encode,
        public_error,
        run_origin,
    ):
        assert symbol is not None
    for attr in (
        "active_membership",
        "_active_membership",
        "require_resource",
        "_resource",
        "require_conversation",
        "_conversation",
        "_scope",
        "register_transaction_hook",
        "set_report_preflight",
        "set_report_publisher",
    ):
        assert hasattr(Store, attr), f"Store missing expected attribute {attr}"


@pytest.mark.parametrize("with_streams", [False, True])
async def test_invalidated_transaction_preserves_original_error(tmp_path, with_streams):
    from unittest.mock import Mock

    from app.streaming.stream_hooks import attach_stream_hook

    store = await open_store(tmp_path)
    streams = Mock()
    if with_streams:
        store.streams = streams
        attach_stream_hook(store)
    try:
        with pytest.raises(TimeoutError):
            async with store.transaction() as db:
                if with_streams:
                    (observer,) = db.info["tx_event_observers"]
                    observer.on_event(
                        {"conversation_id": "c", "fencing_token": 1},
                        {"run_id": "r", "type": "run.created"},
                    )
                async with asyncio.timeout(0.2):
                    await db.execute(sa.text("SELECT pg_sleep(5)"))

        with pytest.raises(asyncio.CancelledError):
            async with store.transaction() as db:
                await db.invalidate()
                raise asyncio.CancelledError()

        with pytest.raises(ConnectionError, match="lost connection"):
            async with store.transaction() as db:
                await db.invalidate()
                raise ConnectionError("lost connection")

        streams.committed.assert_not_called()
        async with store.transaction() as db:
            assert await db.scalar(sa.text("SELECT 1")) == 1
    finally:
        await store.close()


async def test_standalone_store_runs_hooks_and_report_publish_without_redis_or_workspace(tmp_path):
    store = await open_store(tmp_path)
    try:
        assert store.streams is None
        assert store.workspace is None

        committed_batches: list[list[tuple[str, str]]] = []
        preflight_calls: list[list[str]] = []

        class RecordingSession:
            def __init__(self):
                self.events: list[tuple[str, str]] = []

            def on_event(self, run, event):
                self.events.append((run["id"], event["type"]))

            async def after_commit(self):
                if self.events:
                    committed_batches.append(list(self.events))

        class RecordingHook:
            def begin(self, _db):
                return RecordingSession()

        async def custom_preflight(manifest):
            preflight_calls.append([item.file_id for item in manifest])

        store.register_transaction_hook(RecordingHook())
        store.set_report_preflight(custom_preflight)

        owner = auth()
        room = (await store.create_conversation(owner))["id"]
        run_id = await queued(store, room, "generate decoupled report")
        run = await store.claim_run("pure-db-worker", 30, run_id=run_id)
        assert run is not None

        # Verify rolled-back transactions never fire after_commit().
        before_rollback = len(committed_batches)
        with pytest.raises(RuntimeError, match="rollback check"):
            async with store.transaction() as db:
                await store._event(db, run_id, "step.started", {"kind": "probe"}, "step_rolled")
                raise RuntimeError("rollback check")
        assert len(committed_batches) == before_rollback

        # Stage a report purely in SQL without touching Workspace or S3.
        body = b"# Pure DB Report\n"
        digest = hashlib.sha256(body).hexdigest()
        ctx = await start_report(store, run, "Pure DB Report", body.decode("utf-8"))
        file_id = new_id("file")
        row = dict(
            id=file_id,
            tenant_id=owner.tenant_id,
            user_id=owner.user_id,
            name="Pure DB Report.md",
            size_bytes=len(body),
            created_at=timestamp(),
            kind="artifact",
            media_type=MARKDOWN_TYPE,
            state="staged",
            run_id=run_id,
            step_id=ctx.step_id,
            artifact_sha256=digest,
        )
        async with store.transaction() as db:
            await db.execute(files.insert().values(**row))
            await quota.reserve(db, owner, len(body))
            await db.execute(
                file_objects.insert().values(
                    id=new_id("object"),
                    file_id=file_id,
                    state="active",
                    storage_key=f"pure-db/{file_id}",
                    size_bytes=len(body),
                    sha256=digest,
                )
            )
        await finish_report(store, ctx, row)
        final_step = await store.start_step(run, "model", 2)

        await store.succeed_run(run, final_step, "Done without Redis or Workspace.")

        assert store.streams is None
        assert store.workspace is None
        assert preflight_calls == [[file_id]]

        async with store.engine.connect() as db:
            state = await db.scalar(sa.select(files.c.state).where(files.c.id == file_id))
        assert state == "ready"

        final_batch = committed_batches[-1]
        assert (run_id, "artifact.created") in final_batch
        assert (run_id, "run.finished") in final_batch
    finally:
        await store.close()
