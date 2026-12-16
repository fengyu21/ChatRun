"""Weekly schedules and durable trigger snapshots."""

import sqlalchemy as sa
from alembic import op

revision = "0003_schedules"
down_revision = "0002_files"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE tasks (
            id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, user_id TEXT NOT NULL,
            conversation_id TEXT NOT NULL, instruction TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE (id, tenant_id, user_id, conversation_id),
            FOREIGN KEY (conversation_id, tenant_id, user_id)
                REFERENCES conversations (id, tenant_id, user_id)
        )
    """)
    op.execute("""
        CREATE TABLE task_files (
            task_id TEXT NOT NULL, file_id TEXT NOT NULL, tenant_id TEXT NOT NULL,
            user_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
            PRIMARY KEY (task_id, file_id),
            FOREIGN KEY (task_id, tenant_id, user_id, conversation_id)
                REFERENCES tasks (id, tenant_id, user_id, conversation_id),
            FOREIGN KEY (file_id, tenant_id, user_id) REFERENCES files (id, tenant_id, user_id)
        )
    """)
    op.execute("""
        CREATE TABLE schedules (
            id TEXT PRIMARY KEY, task_id TEXT NOT NULL UNIQUE,
            tenant_id TEXT NOT NULL, user_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
            weekday INTEGER NOT NULL, local_time TEXT NOT NULL, timezone TEXT NOT NULL,
            enabled BOOLEAN NOT NULL, next_run_at TIMESTAMPTZ, disabled_reason TEXT,
            request_key TEXT NOT NULL, request_fingerprint TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE (tenant_id, user_id, request_key),
            UNIQUE (id, task_id, tenant_id, user_id, conversation_id),
            CONSTRAINT schedule_weekday CHECK (weekday BETWEEN 1 AND 7),
            CONSTRAINT schedule_due CHECK (enabled = (next_run_at IS NOT NULL)),
            FOREIGN KEY (task_id, tenant_id, user_id, conversation_id)
                REFERENCES tasks (id, tenant_id, user_id, conversation_id)
        )
    """)
    op.create_index("schedules_due_idx", "schedules", ["enabled", "next_run_at"])
    op.alter_column("runs", "input_message_id", nullable=True)
    op.add_column("runs", sa.Column("task_id", sa.Text))
    op.add_column("runs", sa.Column("schedule_id", sa.Text))
    op.add_column("runs", sa.Column("scheduled_for", sa.DateTime(timezone=True)))
    op.add_column("runs", sa.Column("task_snapshot", sa.dialects.postgresql.JSONB))
    op.add_column("runs", sa.Column("history_cutoff", sa.BigInteger))
    op.create_foreign_key(
        "runs_schedule_fk",
        "runs",
        "schedules",
        ["schedule_id", "task_id", "tenant_id", "user_id", "conversation_id"],
        ["id", "task_id", "tenant_id", "user_id", "conversation_id"],
    )
    op.create_unique_constraint("runs_unique_trigger", "runs", ["schedule_id", "scheduled_for"])
    op.create_check_constraint(
        "runs_input_source",
        "runs",
        """(input_message_id IS NOT NULL AND schedule_id IS NULL AND task_id IS NULL
            AND scheduled_for IS NULL AND task_snapshot IS NULL AND history_cutoff IS NULL)
        OR (input_message_id IS NULL AND trigger = 'schedule' AND schedule_id IS NOT NULL
            AND task_id IS NOT NULL AND scheduled_for IS NOT NULL
            AND task_snapshot IS NOT NULL AND history_cutoff IS NOT NULL)""",
    )


def downgrade():
    # 已实际触发的计划 Run 没有旧版要求的输入消息。拒绝破坏历史。
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM runs WHERE input_message_id IS NULL) THEN
                RAISE EXCEPTION 'Cannot downgrade with scheduled P1 runs';
            END IF;
        END $$
    """)
    op.drop_constraint("runs_input_source", "runs", type_="check")
    op.drop_constraint("runs_unique_trigger", "runs", type_="unique")
    op.drop_constraint("runs_schedule_fk", "runs", type_="foreignkey")
    for name in ("history_cutoff", "task_snapshot", "scheduled_for", "schedule_id", "task_id"):
        op.drop_column("runs", name)
    op.alter_column("runs", "input_message_id", nullable=False)
    op.drop_table("schedules")
    op.drop_table("task_files")
    op.drop_table("tasks")
