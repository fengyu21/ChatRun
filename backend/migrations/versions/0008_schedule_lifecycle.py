"""Detach immutable Run origins and persist deletion cleanup."""

import sqlalchemy as sa
from alembic import op

revision = "0008_schedule_lifecycle"
down_revision = "0007_checkpoint_generation"
branch_labels = None
depends_on = None

OWNER = ["task_id", "tenant_id", "user_id", "conversation_id"]


def upgrade():
    op.add_column("runs", sa.Column("active_schedule_id", sa.Text))
    op.execute("UPDATE runs SET active_schedule_id = schedule_id WHERE schedule_id IS NOT NULL")
    op.drop_constraint("runs_schedule_fk", "runs", type_="foreignkey")
    op.create_foreign_key(
        "runs_schedule_fk", "runs", "schedules", ["active_schedule_id", *OWNER], ["id", *OWNER]
    )
    op.create_check_constraint(
        "runs_active_schedule_matches_origin",
        "runs",
        "active_schedule_id IS NULL "
        "OR (schedule_id IS NOT NULL AND active_schedule_id = schedule_id)",
    )
    op.create_table(
        "deleted_schedule_keys",
        sa.Column("tenant_id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, primary_key=True),
        sa.Column("request_key", sa.Text, primary_key=True),
        sa.ForeignKeyConstraint(
            ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
        ),
    )
    op.create_table(
        "file_cleanup",
        sa.Column("storage_key", sa.Text, primary_key=True),
        sa.Column("id", sa.Text, nullable=False),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("run_id", sa.Text, nullable=False),
        sa.Column("size_bytes", sa.BigInteger, nullable=False),
        sa.CheckConstraint("size_bytes > 0", name="file_cleanup_size"),
    )
    op.create_index("file_cleanup_owner_idx", "file_cleanup", ["tenant_id", "user_id"])


def downgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM file_cleanup)
               OR EXISTS (SELECT 1 FROM deleted_schedule_keys) THEN
                RAISE EXCEPTION 'P2.5 deletion records cannot be represented by the older schema';
            END IF;
        END $$
    """)
    op.drop_constraint("runs_schedule_fk", "runs", type_="foreignkey")
    op.create_foreign_key(
        "runs_schedule_fk", "runs", "schedules", ["schedule_id", *OWNER], ["id", *OWNER]
    )
    op.drop_constraint("runs_active_schedule_matches_origin", "runs", type_="check")
    op.drop_column("runs", "active_schedule_id")
    op.drop_table("file_cleanup")
    op.drop_table("deleted_schedule_keys")
