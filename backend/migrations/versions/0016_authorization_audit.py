"""Add authorization audit events independent of resource retention."""

import sqlalchemy as sa
from alembic import op

revision = "0016_authorization_audit"
down_revision = "0015_pdf_grants"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "authorization_audit",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("action", sa.Text, nullable=False),
        sa.Column("resource_type", sa.Text, nullable=False),
        sa.Column("resource_id", sa.Text, nullable=False),
        sa.Column("result", sa.Text, nullable=False),
        sa.Column("reason", sa.Text),
        sa.Column("owner_user_id", sa.Text),
        sa.Column("target_user_id", sa.Text),
        sa.Column("change_id", sa.Text),
        sa.Column("member_grant_id", sa.Text),
        sa.Column("tenant_grant_id", sa.Text),
        sa.Column("request_id", sa.Text),
        sa.Column("run_id", sa.Text),
        sa.Column("step_id", sa.Text),
        sa.Column("attempt", sa.Integer),
        sa.Column("schedule_id", sa.Text),
        sa.Column("event_seq", sa.BigInteger),
        sa.Column("decision_id", sa.Text),
        sa.CheckConstraint(
            "(action IN ('grant','revoke') AND resource_type = 'file' AND request_id IS NOT NULL "
            "AND change_id IS NOT NULL AND result = 'changed' AND owner_user_id IS NOT NULL "
            "AND ((reason = 'member' AND target_user_id IS NOT NULL) "
            "OR (reason = 'tenant' AND target_user_id IS NULL)) AND reason IS NOT NULL) "
            "OR (action = 'invite_accept' AND resource_type = 'membership' "
            "AND request_id IS NOT NULL AND change_id IS NOT NULL AND result = 'changed' "
            "AND target_user_id IS NOT NULL AND reason IS NOT NULL) "
            "OR (action = 'member_activate' AND resource_type = 'membership' "
            "AND request_id IS NOT NULL AND result = 'changed' AND target_user_id IS NOT NULL "
            "AND reason IS NOT NULL) "
            "OR (action IN ('download','document_read') AND resource_type = 'file' "
            "AND ((action = 'download' AND request_id IS NOT NULL) OR "
            "(action = 'document_read' AND run_id IS NOT NULL AND step_id IS NOT NULL "
            "AND attempt >= 1 AND attempt IS NOT NULL)) "
            "AND ((result = 'denied' AND reason IS NOT NULL) OR "
            "(result = 'allowed' AND owner_user_id IS NOT NULL AND owner_user_id <> user_id "
            "AND (member_grant_id IS NOT NULL OR tenant_grant_id IS NOT NULL)))) "
            "OR (action = 'document_unreadable' AND resource_type = 'file' AND result = 'returned' "
            "AND run_id IS NOT NULL AND step_id IS NOT NULL "
            "AND event_seq IS NOT NULL AND reason IS NOT NULL) "
            "OR (action = 'context_redacted' AND resource_type = 'file' AND result = 'replaced' "
            "AND run_id IS NOT NULL AND step_id IS NOT NULL "
            "AND event_seq IS NOT NULL AND reason IS NOT NULL) "
            "OR (action = 'schedule_disabled' AND resource_type IN ('schedule','file') "
            "AND result = 'disabled' AND schedule_id IS NOT NULL AND reason IS NOT NULL) "
            "OR (action = 'run_denied' AND resource_type = 'run' AND result = 'failed' "
            "AND run_id IS NOT NULL AND event_seq IS NOT NULL AND reason IS NOT NULL)",
            name="authorization_audit_fields",
        ),
        sa.CheckConstraint(
            "event_seq IS NULL OR (event_seq > 0 AND run_id IS NOT NULL)",
            name="authorization_audit_event_ref",
        ),
    )
    for name, keys in (
        ("authorization_audit_time_idx", ["created_at"]),
        ("authorization_audit_run_idx", ["run_id", "created_at"]),
        (
            "authorization_audit_resource_idx",
            ["tenant_id", "resource_type", "resource_id", "created_at"],
        ),
        ("authorization_audit_schedule_idx", ["schedule_id", "created_at"]),
    ):
        op.create_index(name, "authorization_audit", keys)


def downgrade():
    op.drop_table("authorization_audit")
