"""Store ordered model/tool exchanges and publish one reply anchor."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0028_message_batches"
down_revision = "0027_scheduler_quota"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("LOCK TABLE runs, steps, messages IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM steps WHERE kind = 'tool')
               OR EXISTS (SELECT FROM runs WHERE state = 'running')
               OR EXISTS (SELECT FROM messages WHERE role = 'assistant') THEN
                RAISE EXCEPTION 'Legacy execution history needs an audited offline conversion. '
                    'Stop workers and use a fresh schema or restore the previous release.';
            END IF;
        END $$
    """)
    op.add_column("authorization_audit", sa.Column("source_message_id", sa.Text))
    op.add_column("messages", sa.Column("source_step_id", sa.Text))
    op.add_column("messages", sa.Column("tool_calls", JSONB))
    op.add_column("messages", sa.Column("tool_result", JSONB))
    op.add_column(
        "messages", sa.Column("published", sa.Boolean, nullable=False, server_default=sa.false())
    )
    op.create_foreign_key(
        "messages_source_step_fk",
        "messages",
        "steps",
        ["source_step_id", "run_id", "tenant_id", "user_id"],
        ["id", "run_id", "tenant_id", "user_id"],
    )
    op.create_unique_constraint("messages_source_step_key", "messages", ["source_step_id"])
    op.drop_constraint("message_role", "messages", type_="check")
    op.drop_constraint("step_state", "steps", type_="check")
    op.alter_column("steps", "started_at", nullable=True)
    op.create_check_constraint(
        "message_role", "messages", "role IN ('user','assistant','tool','runtime')"
    )
    op.create_check_constraint(
        "messages_output_fields",
        "messages",
        "(NOT published OR (role = 'assistant' AND history_seq IS NOT NULL)) "
        "AND (role = 'user' OR submitted_attachment_ids IS NULL) "
        "AND ((role IN ('assistant','tool')) = (source_step_id IS NOT NULL)) "
        "AND (tool_calls IS NULL OR (role = 'assistant' AND "
        "jsonb_typeof(tool_calls) = 'array' AND tool_calls <> '[]'::jsonb)) "
        "AND ((role = 'tool') = (tool_result IS NOT NULL)) "
        "AND (tool_result IS NULL OR (jsonb_typeof(tool_result) = 'object' "
        "AND tool_result ?& ARRAY['name','tool_call_id','result'] "
        "AND jsonb_typeof(tool_result->'result') = 'object'))",
    )
    op.create_check_constraint(
        "step_state", "steps", "state IN ('pending','running','succeeded','failed','cancelled')"
    )
    op.create_check_constraint(
        "step_attempt_state",
        "steps",
        "(attempt > 0 AND started_at IS NOT NULL AND state <> 'pending') OR "
        "(attempt = 0 AND started_at IS NULL AND kind = 'tool' AND "
        "(state IN ('pending','failed','cancelled') OR "
        "(state = 'succeeded' AND output IS NOT NULL)) "
        "AND parent_step_id IS NOT NULL AND tool_call_id IS NOT NULL AND attempt_token IS NULL)",
    )

    _indexes("published", "kind = 'tool'")


def _indexes(reply, tool):
    op.drop_index("messages_run_assistant_key", table_name="messages")
    op.drop_index("steps_recovery_tool_call", table_name="steps")
    op.create_index(
        "messages_run_assistant_key",
        "messages",
        ["run_id"],
        unique=True,
        postgresql_where=sa.text(reply),
    )
    op.create_index(
        "steps_recovery_tool_call",
        "steps",
        ["run_id", "tool_call_id"],
        unique=True,
        postgresql_where=sa.text(tool),
    )


def downgrade():
    op.execute("LOCK TABLE runs, steps, messages, authorization_audit IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM messages WHERE role <> 'user')
               OR EXISTS (SELECT FROM steps WHERE started_at IS NULL)
               OR EXISTS (SELECT FROM runs WHERE state = 'running')
               OR EXISTS (SELECT FROM authorization_audit WHERE source_message_id IS NOT NULL) THEN
                RAISE EXCEPTION 'Cannot discard structured history or active executions. '
                    'Restore backup.';
            END IF;
        END $$
    """)
    _indexes("role = 'assistant'", "kind = 'tool' AND execution IS NOT NULL")
    op.drop_constraint("step_attempt_state", "steps")
    op.drop_constraint("step_state", "steps")
    op.create_check_constraint(
        "step_state", "steps", "state IN ('running','succeeded','failed','cancelled')"
    )
    op.alter_column("steps", "started_at", nullable=False)
    op.drop_constraint("message_role", "messages")
    op.create_check_constraint("message_role", "messages", "role IN ('user','assistant')")
    for constraint in (
        "messages_source_step_fk",
        "messages_source_step_key",
        "messages_output_fields",
    ):
        op.drop_constraint(constraint, "messages")
    for column in ("published", "tool_result", "tool_calls", "source_step_id"):
        op.drop_column("messages", column)
    op.drop_column("authorization_audit", "source_message_id")
