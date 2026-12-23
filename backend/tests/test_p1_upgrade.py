import hashlib

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from app.api import create_app
from app.db.store import Store, encode, ensure_chat_history
from conftest import (
    ROOT,
    auth,
    database_settings,
)


async def test_pre_v2_database_is_rejected_without_changing_migrated_rows(tmp_path):
    settings = await database_settings(tmp_path)
    store = Store(settings.database_url, settings.database_schema)
    try:
        owner = await store.create_conversation(auth())
        conv = owner["id"]

        def downgrade(connection):
            config = Config(str(ROOT / "alembic.ini"))
            config.attributes["connection"] = connection
            command.downgrade(config, "0001_p01")

        def upgrade(connection):
            config = Config(str(ROOT / "alembic.ini"))
            config.attributes["connection"] = connection
            command.upgrade(config, "0024_workspace_objects")

        async with store.transaction() as db:
            await db.run_sync(downgrade)
        async with store.transaction() as db:
            for trigger in ("message", "schedule"):
                content = f"legacy {trigger}"
                fingerprint = hashlib.sha256(
                    encode(dict(conversation_id=conv, message=content, trigger=trigger)).encode()
                ).hexdigest()
                values = dict(
                    conv=conv,
                    run=f"old-{trigger}",
                    msg=f"old-input-{trigger}",
                    trigger=trigger,
                    content=content,
                    fingerprint=fingerprint,
                )
                await db.execute(
                    sa.text("""
                    INSERT INTO runs (id, tenant_id, user_id, conversation_id,
                        input_message_id, trigger, state, request_fingerprint, created_at)
                    VALUES (:run, 'tenant-a', 'user-a', :conv, :msg, :trigger, 'queued',
                        :fingerprint, '2026-01-01T00:00:00Z')
                """),
                    values,
                )
                await db.execute(
                    sa.text("""
                    INSERT INTO messages (id, tenant_id, user_id, conversation_id,
                        run_id, role, content, created_at)
                    VALUES (:msg, 'tenant-a', 'user-a', :conv, :run, 'user',
                        :content, '2026-01-01T00:00:00Z')
                """),
                    values,
                )
                if trigger == "message":
                    await db.execute(
                        sa.text("""
                        INSERT INTO idempotency_keys
                            (tenant_id, user_id, key, request_fingerprint, run_id)
                        VALUES ('tenant-a', 'user-a', 'legacy-key', :fingerprint, :run)
                    """),
                        values,
                    )
        async with store.transaction() as db:
            await db.run_sync(upgrade)
            with pytest.raises(RuntimeError, match="nonempty schema without the v2 guard"):
                await ensure_chat_history(db)
        from conftest import migrate

        with pytest.raises(sa.exc.DBAPIError, match="fresh database"):
            async with store.transaction() as db:
                await db.run_sync(migrate)
    finally:
        await store.close()

    api = create_app(settings)
    with pytest.raises(RuntimeError, match="version mismatch"):
        async with api.router.lifespan_context(api):
            pytest.fail("Legacy schema unexpectedly started")
    store = Store(settings.database_url, settings.database_schema)
    try:
        async with store.engine.connect() as db:
            assert await db.scalar(sa.text("SELECT count(*) FROM runs WHERE state='queued'")) == 2
            assert await db.scalar(sa.text("SELECT count(*) FROM idempotency_keys")) == 1
            assert (
                await db.scalar(sa.text("SELECT to_regclass('runs_one_appendable_chat')")) is None
            )
    finally:
        await store.close()
