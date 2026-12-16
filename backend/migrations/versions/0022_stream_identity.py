"""Notify conversation subscribers when a login or membership changes."""

from alembic import op

revision = "0022_stream_identity"
down_revision = "0021_first_model_output"


def upgrade():
    op.execute("""
        CREATE FUNCTION notify_stream_identity() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_TABLE_NAME = 'login_sessions' THEN
                PERFORM pg_notify('stream_identity_v1', json_build_array(
                    TG_TABLE_SCHEMA, 'login', encode(sha256(OLD.token_digest), 'hex'),
                    OLD.tenant_revision)::text);
            ELSE
                PERFORM pg_notify('stream_identity_v1', json_build_array(
                    TG_TABLE_SCHEMA, 'member', OLD.user_id, OLD.tenant_id)::text);
            END IF;
            RETURN NULL;
        END;
        $$
    """)
    op.execute("""
        CREATE TRIGGER login_stream_identity_changed
        AFTER UPDATE OF revoked_at, tenant_revision ON login_sessions
        FOR EACH ROW WHEN (OLD.revoked_at IS DISTINCT FROM NEW.revoked_at
                           OR OLD.tenant_revision IS DISTINCT FROM NEW.tenant_revision)
        EXECUTE FUNCTION notify_stream_identity()
    """)
    op.execute("""
        CREATE TRIGGER member_stream_identity_changed
        AFTER UPDATE OF status ON memberships
        FOR EACH ROW WHEN (OLD.status = 'active' AND NEW.status IS DISTINCT FROM OLD.status)
        EXECUTE FUNCTION notify_stream_identity()
    """)
    for table in ("login_sessions", "memberships"):
        op.execute(f"""
            CREATE TRIGGER stream_identity_deleted AFTER DELETE ON {table}
            FOR EACH ROW EXECUTE FUNCTION notify_stream_identity()
        """)


def downgrade():
    op.execute("DROP TRIGGER stream_identity_deleted ON login_sessions")
    op.execute("DROP TRIGGER stream_identity_deleted ON memberships")
    op.execute("DROP TRIGGER login_stream_identity_changed ON login_sessions")
    op.execute("DROP TRIGGER member_stream_identity_changed ON memberships")
    op.execute("DROP FUNCTION notify_stream_identity()")
