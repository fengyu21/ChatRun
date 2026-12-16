import sqlalchemy as sa

from app.db.schema import history_sequence, messages, runs


class ChatInputsChanged(Exception):
    pass


async def _guards_active(db):
    # Inspect both guards in one snapshot, including during concurrent startup.
    indexed, guarded = (
        await db.execute(
            sa.text("""
        SELECT EXISTS (
            SELECT FROM pg_index
            WHERE indrelid = 'runs'::regclass
              AND indexrelid = to_regclass('runs_one_appendable_chat')
              AND indisunique AND indisvalid AND indisready
        ), EXISTS (
            SELECT FROM pg_trigger
            WHERE tgrelid = 'runs'::regclass AND tgname = 'require_chat_input_version'
              AND tgenabled IN ('O', 'A')
        )
    """)
        )
    ).one()
    if indexed != guarded:
        raise RuntimeError("Incomplete v2 chat guards: check the unique index and insert trigger")
    return indexed


async def ensure_chat_history(db):
    if await _guards_active(db):
        return

    # Serialize empty-schema setup. DDL and the recheck use the same transaction.
    await db.execute(sa.text("LOCK TABLE runs, messages IN ACCESS EXCLUSIVE MODE"))
    if await _guards_active(db):
        return
    if await db.scalar(sa.select(sa.exists(sa.select(runs.c.id)))):
        raise RuntimeError("Cannot activate chat on a nonempty schema without the v2 guard")

    await db.execute(
        sa.text(
            "CREATE UNIQUE INDEX runs_one_appendable_chat ON runs (conversation_id) "
            "WHERE trigger = 'message' AND state IN ('queued','running') "
            "AND cancel_requested_at IS NULL"
        )
    )
    # 停写协议切换后，即使旧进程误留，也不能插入旧协议 Run。
    await db.execute(
        sa.text("""
        CREATE FUNCTION require_chat_input_version() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.input_version <> 2 THEN
            RAISE EXCEPTION 'This schema requires the new chat input protocol'
              USING ERRCODE = '23514';
          END IF;
          RETURN NEW;
        END $$
    """)
    )
    await db.execute(
        sa.text("""
        CREATE TRIGGER require_chat_input_version BEFORE INSERT ON runs
        FOR EACH ROW EXECUTE FUNCTION require_chat_input_version()
    """)
    )


async def next_history_seq(db):
    return await db.scalar(sa.select(history_sequence.next_value()))


async def history_tip(db, conversation_id):
    return await db.scalar(
        sa.select(sa.func.coalesce(sa.func.max(messages.c.history_seq), 0)).where(
            messages.c.conversation_id == conversation_id
        )
    )
