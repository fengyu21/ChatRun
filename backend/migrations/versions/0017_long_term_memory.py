"""Add scoped long-term memory, frozen conversation views and Step receipts."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0017_long_term_memory"
down_revision = "0016_authorization_audit"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "memory_entries",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("content", sa.Text, nullable=False),
        sa.Column("revision", sa.Integer, nullable=False, server_default="1"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.CheckConstraint("kind IN ('user','memory')", name="memory_entry_kind"),
        sa.CheckConstraint("revision > 0 AND content <> ''", name="memory_entry_value"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
        ),
    )
    op.create_table(
        "conversation_memory",
        sa.Column("conversation_id", sa.Text, primary_key=True),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("user_text", sa.Text, nullable=False),
        sa.Column("memory_text", sa.Text, nullable=False),
        sa.Column("versions", JSONB, nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.ForeignKeyConstraint(
            ["conversation_id", "tenant_id", "user_id"],
            ["conversations.id", "conversations.tenant_id", "conversations.user_id"],
            ondelete="CASCADE",
        ),
    )
    op.create_table(
        "memory_receipts",
        sa.Column("step_id", sa.Text, primary_key=True),
        sa.Column("run_id", sa.Text, nullable=False),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("operation", sa.Text, nullable=False),
        sa.Column("fingerprint", sa.Text, nullable=False),
        sa.Column("result", JSONB, nullable=False),
        sa.Column("versions", JSONB, nullable=False),
        sa.CheckConstraint(
            "operation IN ('add','list','update','remove')", name="memory_receipt_operation"
        ),
        sa.ForeignKeyConstraint(
            ["step_id", "run_id", "tenant_id", "user_id"],
            ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
            ondelete="CASCADE",
        ),
    )
    op.create_index(
        "memory_entries_scope_idx",
        "memory_entries",
        ["tenant_id", "user_id", "kind", "created_at", "id"],
    )
    op.create_index("memory_receipts_run_idx", "memory_receipts", ["run_id"])


def downgrade():
    op.drop_table("memory_receipts")
    op.drop_table("conversation_memory")
    op.drop_table("memory_entries")
