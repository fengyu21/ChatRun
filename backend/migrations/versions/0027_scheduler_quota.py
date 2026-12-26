"""Persist the schedule scan position and fail closed for unconfigured quota writers."""

import sqlalchemy as sa
from alembic import op

revision = "0027_scheduler_quota"
down_revision = "0026_report_objects"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "schedule_scan_cursor",
        sa.Column("singleton", sa.Boolean, primary_key=True),
        sa.Column("after_time", sa.DateTime(timezone=True)),
        sa.Column("after_id", sa.Text),
        sa.CheckConstraint("singleton AND (after_time IS NULL) = (after_id IS NULL)"),
    )
    op.execute("INSERT INTO schedule_scan_cursor(singleton) VALUES (true)")
    op.execute("""
        CREATE OR REPLACE FUNCTION initialize_workspace_quota() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO workspace_quotas(tenant_id,user_id,quota_bytes)
            VALUES (NEW.tenant_id, NEW.user_id,
                COALESCE(NULLIF(current_setting('chatrun.quota_bytes', true), ''), '0')::bigint);
            RETURN NEW;
        END $$
    """)


def downgrade():
    op.execute("""
        CREATE OR REPLACE FUNCTION initialize_workspace_quota() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO workspace_quotas(tenant_id,user_id,quota_bytes)
            VALUES (NEW.tenant_id, NEW.user_id, current_setting('chatrun.quota_bytes')::bigint);
            RETURN NEW;
        END $$
    """)
    op.drop_table("schedule_scan_cursor")
