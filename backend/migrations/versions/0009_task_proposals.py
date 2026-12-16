"""Persist task proposals and immutable task execution inputs."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0009_task_proposals"
down_revision = "0008_schedule_lifecycle"
branch_labels = None
depends_on = None

OWNER = ["tenant_id", "user_id"]
MEMBERSHIP = ["memberships.tenant_id", "memberships.user_id"]
CHAT_INPUT = (
    "input_message_id IS NOT NULL AND schedule_id IS NULL AND task_id IS NULL "
    "AND scheduled_for IS NULL AND task_snapshot IS NULL AND history_cutoff IS NULL"
)
SCHEDULE_INPUT = (
    "input_message_id IS NULL AND trigger = 'schedule' AND schedule_id IS NOT NULL "
    "AND task_id IS NOT NULL AND scheduled_for IS NOT NULL "
    "AND task_snapshot IS NOT NULL AND history_cutoff IS NOT NULL"
)


def upgrade():
    op.add_column("tasks", sa.Column("title", sa.Text))
    op.add_column("tasks", sa.Column("attachment_ids", JSONB))
    op.add_column("runs", sa.Column("snapshot_attachment_ids", JSONB))
    op.add_column("runs", sa.Column("rerun_of_run_id", sa.Text))
    op.execute("""
        UPDATE runs SET snapshot_attachment_ids = COALESCE((
            SELECT jsonb_agg(file_id ORDER BY file_id)
            FROM run_files WHERE run_files.run_id = runs.id
        ), '[]'::jsonb) WHERE task_id IS NOT NULL
    """)
    op.drop_constraint("run_trigger", "runs", type_="check")
    op.drop_constraint("runs_input_source", "runs", type_="check")
    op.create_check_constraint(
        "run_trigger", "runs", "trigger IN ('message','schedule','task','rerun')"
    )
    op.create_check_constraint(
        "runs_input_source",
        "runs",
        f"({CHAT_INPUT} AND trigger IN ('message','schedule') "
        "AND snapshot_attachment_ids IS NULL AND rerun_of_run_id IS NULL) "
        "OR (input_message_id IS NULL AND task_id IS NOT NULL AND task_snapshot IS NOT NULL "
        "AND history_cutoff IS NOT NULL AND snapshot_attachment_ids IS NOT NULL AND ("
        "(trigger = 'schedule' AND schedule_id IS NOT NULL AND scheduled_for IS NOT NULL "
        "AND rerun_of_run_id IS NULL) OR (schedule_id IS NULL AND scheduled_for IS NULL "
        "AND ((trigger = 'task' AND rerun_of_run_id IS NULL) "
        "OR (trigger = 'rerun' AND rerun_of_run_id IS NOT NULL)))))",
    )
    op.create_foreign_key(
        "runs_rerun_fk",
        "runs",
        "runs",
        ["rerun_of_run_id", *OWNER, "conversation_id"],
        ["id", *OWNER, "conversation_id"],
    )
    op.create_index("runs_task_history_idx", "runs", ["task_id", "created_at"])
    op.create_table(
        "task_proposals",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("source_conversation_id", sa.Text),
        sa.Column("source_run_id", sa.Text),
        sa.Column("source_step_id", sa.Text),
        sa.Column("tool_call_id", sa.Text),
        sa.Column("request_key", sa.Text),
        sa.Column("request_fingerprint", sa.Text, nullable=False),
        sa.Column("parameters", JSONB, nullable=False),
        sa.Column("revision", sa.Integer, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("result", JSONB),
        sa.Column("created_at", sa.Text, nullable=False),
        sa.UniqueConstraint(*OWNER, "request_key"),
        sa.UniqueConstraint("source_run_id", "tool_call_id"),
        sa.CheckConstraint("revision > 0", name="task_proposal_revision"),
        sa.CheckConstraint(
            "status IN ('pending','confirmed','rejected')", name="task_proposal_status"
        ),
        sa.CheckConstraint(
            "(status = 'confirmed') = (result IS NOT NULL)", name="task_proposal_result"
        ),
        sa.ForeignKeyConstraint(OWNER, MEMBERSHIP),
        sa.ForeignKeyConstraint(
            ["source_run_id", *OWNER, "source_conversation_id"],
            ["runs.id", "runs.tenant_id", "runs.user_id", "runs.conversation_id"],
        ),
        sa.ForeignKeyConstraint(
            ["source_step_id", "source_run_id", *OWNER],
            ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
        ),
    )
    op.create_index(
        "task_proposals_owner_idx",
        "task_proposals",
        [*OWNER, "source_conversation_id", "created_at"],
    )
    op.create_table(
        "task_run_requests",
        sa.Column("tenant_id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, primary_key=True),
        sa.Column("operation", sa.Text, primary_key=True),
        sa.Column("key", sa.Text, primary_key=True),
        sa.Column("request_fingerprint", sa.Text, nullable=False),
        sa.Column("run_id", sa.Text, nullable=False),
        sa.ForeignKeyConstraint(OWNER, MEMBERSHIP),
    )


def downgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM task_proposals)
               OR EXISTS (SELECT 1 FROM task_run_requests)
               OR EXISTS (SELECT 1 FROM tasks WHERE title IS NOT NULL OR attachment_ids IS NOT NULL)
               OR EXISTS (SELECT 1 FROM runs WHERE trigger IN ('task', 'rerun')) THEN
                RAISE EXCEPTION 'P3.1 task records cannot be represented by the older schema';
            END IF;
        END $$
    """)
    op.drop_table("task_run_requests")
    op.drop_table("task_proposals")
    op.drop_index("runs_task_history_idx", table_name="runs")
    op.drop_constraint("runs_rerun_fk", "runs", type_="foreignkey")
    op.drop_constraint("runs_input_source", "runs", type_="check")
    op.drop_constraint("run_trigger", "runs", type_="check")
    op.create_check_constraint("run_trigger", "runs", "trigger IN ('message','schedule')")
    op.create_check_constraint("runs_input_source", "runs", f"({CHAT_INPUT}) OR ({SCHEDULE_INPUT})")
    op.drop_column("runs", "rerun_of_run_id")
    op.drop_column("runs", "snapshot_attachment_ids")
    op.drop_column("tasks", "attachment_ids")
    op.drop_column("tasks", "title")
