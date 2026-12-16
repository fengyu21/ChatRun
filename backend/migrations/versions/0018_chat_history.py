"""Expand durable chat input and history storage before enabling new writes."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0018_chat_history"
down_revision = "0017_long_term_memory"

LEGACY_SOURCE = (
    "(input_message_id IS NOT NULL AND schedule_id IS NULL AND task_id IS NULL "
    "AND scheduled_for IS NULL AND task_snapshot IS NULL AND history_cutoff IS NULL "
    "AND trigger IN ('message','schedule') AND snapshot_attachment_ids IS NULL "
    "AND rerun_of_run_id IS NULL) "
    "OR (input_message_id IS NULL AND task_id IS NOT NULL AND task_snapshot IS NOT NULL "
    "AND history_cutoff IS NOT NULL AND snapshot_attachment_ids IS NOT NULL AND ("
    "(trigger = 'schedule' AND schedule_id IS NOT NULL AND scheduled_for IS NOT NULL "
    "AND rerun_of_run_id IS NULL) OR (schedule_id IS NULL AND scheduled_for IS NULL "
    "AND ((trigger = 'task' AND rerun_of_run_id IS NULL) "
    "OR (trigger = 'rerun' AND rerun_of_run_id IS NOT NULL)))))"
)


def upgrade():
    op.execute("CREATE SEQUENCE messages_history_seq CACHE 1")
    op.add_column(
        "runs", sa.Column("input_version", sa.SmallInteger(), nullable=False, server_default="1")
    )
    op.add_column("runs", sa.Column("finalized_history_seq", sa.BigInteger()))
    op.drop_constraint("runs_input_source", "runs", type_="check")
    op.create_check_constraint(
        "runs_input_source",
        "runs",
        LEGACY_SOURCE.replace(
            "task_snapshot IS NULL AND history_cutoff IS NULL",
            "task_snapshot IS NULL AND ((input_version = 1 AND history_cutoff IS NULL) "
            "OR input_version = 2)",
        ).replace(
            "AND history_cutoff IS NOT NULL AND snapshot_attachment_ids",
            "AND (history_cutoff IS NOT NULL OR (input_version = 2 AND trigger <> 'rerun')) "
            "AND snapshot_attachment_ids",
        ),
    )
    op.create_check_constraint(
        "runs_input_version",
        "runs",
        "input_version IN (1, 2) AND (input_version = 1 OR state <> 'running' "
        "OR history_cutoff IS NOT NULL)",
    )
    op.add_column("messages", sa.Column("history_seq", sa.BigInteger()))
    op.add_column("messages", sa.Column("consumed_step_id", sa.Text()))
    op.add_column("messages", sa.Column("idempotency_key", sa.Text()))
    op.add_column("messages", sa.Column("request_fingerprint", sa.Text()))
    op.add_column("messages", sa.Column("submitted_attachment_ids", JSONB()))
    op.add_column(
        "messages",
        sa.Column("interrupted", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.create_check_constraint(
        "messages_interrupted_role", "messages", "NOT interrupted OR role = 'assistant'"
    )
    op.create_check_constraint(
        "messages_submission_fields",
        "messages",
        "(idempotency_key IS NULL AND request_fingerprint IS NULL) OR "
        "(role = 'user' AND idempotency_key IS NOT NULL AND request_fingerprint IS NOT NULL "
        "AND ((history_seq IS NULL) = (consumed_step_id IS NULL)))",
    )
    op.create_check_constraint(
        "messages_consumed_input",
        "messages",
        "consumed_step_id IS NULL OR (role = 'user' AND history_seq IS NOT NULL)",
    )
    op.create_foreign_key(
        "messages_consumed_step_fk",
        "messages",
        "steps",
        ["consumed_step_id", "run_id", "tenant_id", "user_id"],
        ["id", "run_id", "tenant_id", "user_id"],
    )
    op.create_index(
        "messages_conversation_history_idx", "messages", ["conversation_id", "history_seq"]
    )
    op.create_index(
        "messages_history_key",
        "messages",
        ["history_seq"],
        unique=True,
        postgresql_where=sa.text("history_seq IS NOT NULL"),
    )
    op.create_index(
        "messages_submission_key",
        "messages",
        ["tenant_id", "user_id", "idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )


def downgrade():
    op.execute("""
        DO $$ BEGIN
          IF EXISTS (SELECT FROM runs WHERE input_version = 2)
             OR to_regclass('runs_one_appendable_chat') IS NOT NULL THEN
            RAISE EXCEPTION 'Cannot downgrade after enabling the new chat protocol';
          END IF;
        END $$
    """)
    for index in (
        "messages_submission_key",
        "messages_history_key",
        "messages_conversation_history_idx",
    ):
        op.drop_index(index, table_name="messages")
    op.drop_constraint("messages_consumed_step_fk", "messages", type_="foreignkey")
    for name in (
        "messages_consumed_input",
        "messages_submission_fields",
        "messages_interrupted_role",
    ):
        op.drop_constraint(name, "messages", type_="check")
    for column in (
        "history_seq",
        "consumed_step_id",
        "idempotency_key",
        "request_fingerprint",
        "submitted_attachment_ids",
        "interrupted",
    ):
        op.drop_column("messages", column)
    op.drop_constraint("runs_input_version", "runs", type_="check")
    op.drop_constraint("runs_input_source", "runs", type_="check")
    op.create_check_constraint("runs_input_source", "runs", LEGACY_SOURCE)
    op.drop_column("runs", "finalized_history_seq")
    op.drop_column("runs", "input_version")
    op.execute("DROP SEQUENCE messages_history_seq")
