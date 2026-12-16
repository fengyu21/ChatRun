"""Persist private model manifests, tool evidence and retry schedules."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0011_step_recovery"
down_revision = "0010_run_leases"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("runs", sa.Column("execution_limits", JSONB))
    op.add_column("steps", sa.Column("execution", JSONB))
    op.add_column("steps", sa.Column("output", sa.Text))
    op.add_column("steps", sa.Column("attempt_token", sa.BigInteger))
    op.add_column("steps", sa.Column("not_before", sa.DateTime(timezone=True)))
    op.add_column("steps", sa.Column("retry_wait", sa.Double, nullable=False, server_default="0"))
    op.add_column("steps", sa.Column("retry_errors", JSONB))
    op.create_index(
        "steps_recovery_tool_call",
        "steps",
        ["run_id", "tool_call_id"],
        unique=True,
        postgresql_where=sa.text("kind = 'tool' AND execution IS NOT NULL"),
    )
    op.create_table(
        "execution_parts",
        sa.Column("run_id", sa.Text, primary_key=True),
        sa.Column("digest", sa.Text, primary_key=True),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("body", sa.Text, nullable=False),
        sa.ForeignKeyConstraint(
            ["run_id", "tenant_id", "user_id"],
            ["runs.id", "runs.tenant_id", "runs.user_id"],
            ondelete="CASCADE",
        ),
    )
    op.add_column("files", sa.Column("artifact_sha256", sa.Text))
    op.create_index(
        "files_recovery_report_step",
        "files",
        ["step_id"],
        unique=True,
        postgresql_where=sa.text("artifact_sha256 IS NOT NULL"),
    )
    # 停写升级后，新 worker 使用既有语义收尾没有执行检查点的旧 Run。
    op.execute("UPDATE runs SET lease_until = clock_timestamp() WHERE state = 'running'")


def downgrade():
    op.execute("LOCK TABLE runs IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM runs WHERE state = 'running') THEN
                RAISE EXCEPTION 'Complete running Runs before downgrading';
            END IF;
        END $$
    """)
    op.drop_index("files_recovery_report_step", table_name="files")
    op.drop_column("files", "artifact_sha256")
    op.drop_table("execution_parts")
    op.drop_index("steps_recovery_tool_call", table_name="steps")
    for column in (
        "retry_errors",
        "retry_wait",
        "not_before",
        "attempt_token",
        "output",
        "execution",
    ):
        op.drop_column("steps", column)
    op.drop_column("runs", "execution_limits")
