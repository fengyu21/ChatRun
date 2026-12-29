"""Add immutable run base versions, step input acceptance, and message-backed outputs."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0029_run_bases"
down_revision = "0028_message_batches"
branch_labels = None
depends_on = None


def attempt_constraint(output):
    expression = (
        "(attempt > 0 AND started_at IS NOT NULL AND state <> 'pending') OR "
        "(attempt = 0 AND started_at IS NULL AND kind = 'tool' AND "
        "(state IN ('pending','failed','cancelled') OR "
        "(state = 'succeeded' AND output_message_id IS NOT NULL)) "
        "AND parent_step_id IS NOT NULL AND tool_call_id IS NOT NULL AND attempt_token IS NULL)"
    )
    op.create_check_constraint(
        "step_attempt_state", "steps", expression.replace("output_message_id", output)
    )


def upgrade():
    op.execute(
        "LOCK TABLE runs, steps, messages, execution_parts, context_checkpoints "
        "IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM runs WHERE state = 'running')
               OR EXISTS (SELECT FROM steps)
               OR EXISTS (SELECT FROM messages WHERE role <> 'user')
               OR EXISTS (SELECT FROM execution_parts)
               OR EXISTS (SELECT FROM context_checkpoints) THEN
                RAISE EXCEPTION 'R2.1 execution data needs an audited offline conversion. '
                    'Stop workers and use a fresh schema or restore the previous release.';
            END IF;
        END $$
    """)
    op.create_table(
        "run_bases",
        sa.Column("run_id", sa.Text, nullable=False),
        sa.Column("version", sa.Integer, nullable=False),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("conversation_id", sa.Text, nullable=False),
        sa.Column("cutoff", sa.BigInteger, nullable=False),
        sa.Column("policy", sa.Text, nullable=False),
        sa.Column("rules_version", sa.Text, nullable=False),
        sa.Column("checkpoint_id", sa.Text),
        sa.Column("checkpoint_policy", sa.Text),
        sa.Column("uncovered_ranges", JSONB, nullable=False, server_default=sa.text("'[]'::jsonb")),
        sa.Column("system_digest", sa.Text, nullable=False),
        sa.Column("tools_digest", sa.Text, nullable=False),
        sa.Column("config_digest", sa.Text, nullable=False),
        sa.Column("memory_digest", sa.Text),
        sa.Column("task_input_digest", sa.Text),
        sa.Column("previous_task_digest", sa.Text),
        sa.Column("parent_version", sa.Integer),
        sa.Column("cause", sa.Text, nullable=False),
        sa.Column("created_at", sa.Text, nullable=False),
        sa.PrimaryKeyConstraint("run_id", "version", name="run_bases_pkey"),
        sa.CheckConstraint("version >= 0", name="run_bases_version"),
        sa.CheckConstraint(
            "(version=0 AND parent_version IS NULL AND cause='start') OR "
            "(version>0 AND parent_version IS NOT NULL AND parent_version=version-1 "
            "AND cause='compaction')",
            name="run_bases_parent",
        ),
        sa.CheckConstraint(
            "(checkpoint_id IS NULL) = (checkpoint_policy IS NULL)", name="run_bases_checkpoint"
        ),
        sa.CheckConstraint("cause IN ('start','compaction')", name="run_bases_cause"),
        sa.CheckConstraint("cutoff >= 0", name="run_bases_cutoff"),
        sa.ForeignKeyConstraint(
            ["run_id", "parent_version"],
            ["run_bases.run_id", "run_bases.version"],
            name="run_bases_parent_fk",
        ),
        sa.ForeignKeyConstraint(
            ["run_id", "tenant_id", "user_id", "conversation_id"],
            ["runs.id", "runs.tenant_id", "runs.user_id", "runs.conversation_id"],
            name="run_bases_run_fk",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["checkpoint_id", "conversation_id", "tenant_id", "user_id", "checkpoint_policy"],
            [
                "context_checkpoints.id",
                "context_checkpoints.conversation_id",
                "context_checkpoints.tenant_id",
                "context_checkpoints.user_id",
                "context_checkpoints.policy",
            ],
            name="run_bases_checkpoint_fk",
        ),
    )
    op.add_column("steps", sa.Column("base_version", sa.Integer))
    op.add_column(
        "steps",
        sa.Column("inputs_accepted", sa.Boolean, nullable=False, server_default=sa.false()),
    )
    op.add_column("steps", sa.Column("input_message_ids", JSONB))
    op.add_column("steps", sa.Column("increment_through", sa.BigInteger))
    op.add_column("steps", sa.Column("input_state", JSONB))
    op.create_foreign_key(
        "steps_base_version_fk",
        "steps",
        "run_bases",
        ["run_id", "base_version"],
        ["run_id", "version"],
    )
    op.create_check_constraint(
        "steps_input_acceptance",
        "steps",
        "(NOT inputs_accepted OR (kind = 'model' AND input_message_ids IS NOT NULL "
        "AND jsonb_typeof(input_message_ids) = 'array' AND increment_through IS NOT NULL "
        "AND base_version IS NOT NULL AND input_state IS NOT NULL "
        "AND jsonb_typeof(input_state)='object')) "
        "AND (inputs_accepted OR input_message_ids IS NULL)",
    )
    op.create_check_constraint(
        "steps_increment_through",
        "steps",
        "increment_through IS NULL OR (increment_through >= 0 AND "
        "((increment_through = 0) OR inputs_accepted))",
    )

    op.drop_constraint("step_attempt_state", "steps")
    op.add_column("steps", sa.Column("output_message_id", sa.Text))
    op.add_column("steps", sa.Column("output_meta", JSONB))
    op.create_unique_constraint("messages_output_source_key", "messages", ["id", "source_step_id"])
    op.create_foreign_key(
        "steps_output_message_fk",
        "steps",
        "messages",
        ["output_message_id", "id"],
        ["id", "source_step_id"],
        deferrable=True,
        initially="DEFERRED",
    )
    op.drop_column("steps", "output")
    attempt_constraint("output_message_id")


def downgrade():
    op.execute(
        "LOCK TABLE runs, steps, messages, execution_parts, context_checkpoints, run_bases "
        "IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM runs WHERE state = 'running')
               OR EXISTS (SELECT FROM steps)
               OR EXISTS (SELECT FROM messages WHERE role <> 'user')
               OR EXISTS (SELECT FROM execution_parts)
               OR EXISTS (SELECT FROM context_checkpoints)
               OR EXISTS (SELECT FROM run_bases) THEN
                RAISE EXCEPTION 'Cannot discard structured history or active executions in R2.2. '
                    'Restore backup.';
            END IF;
        END $$
    """)

    op.drop_constraint("steps_output_message_fk", "steps")
    op.drop_constraint("messages_output_source_key", "messages")
    op.drop_constraint("step_attempt_state", "steps")
    op.add_column("steps", sa.Column("output", sa.Text))
    op.drop_column("steps", "output_message_id")
    op.drop_column("steps", "output_meta")
    attempt_constraint("output")
    op.drop_constraint("steps_increment_through", "steps")
    op.drop_constraint("steps_input_acceptance", "steps")
    op.drop_constraint("steps_base_version_fk", "steps")
    for column in (
        "input_state",
        "increment_through",
        "input_message_ids",
        "inputs_accepted",
        "base_version",
    ):
        op.drop_column("steps", column)
    op.drop_table("run_bases")
