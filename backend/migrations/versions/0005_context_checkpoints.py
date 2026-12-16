"""Store versioned conversation context checkpoints."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0005_context_checkpoints"
down_revision = "0004_run_inputs"
branch_labels = None
depends_on = None


def upgrade():
    owner = ["conversation_id", "tenant_id", "user_id", "policy"]
    op.create_table(
        "context_checkpoints",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("conversation_id", sa.Text, nullable=False),
        sa.Column("parent_id", sa.Text),
        sa.Column("policy", sa.Text, nullable=False),
        sa.Column("summary", sa.Text, nullable=False),
        sa.Column("covered_through", sa.BigInteger, nullable=False),
        sa.Column("reference_through", sa.BigInteger, nullable=False),
        sa.Column("file_ids", JSONB, nullable=False),
        sa.CheckConstraint("covered_through > 0 AND covered_through <= reference_through"),
        sa.UniqueConstraint("conversation_id", "policy", "covered_through"),
        sa.UniqueConstraint("id", *owner),
        sa.ForeignKeyConstraint(owner[:3], ["conversations.id", "conversations.tenant_id",
                                            "conversations.user_id"]),
        sa.ForeignKeyConstraint(["parent_id", *owner],
                                [f"context_checkpoints.{key}" for key in ["id", *owner]]),
    )
    op.create_index(
        "messages_context_position_idx", "messages", ["conversation_id", "position"],
        postgresql_where=sa.text("NOT pending_input"),
    )


def downgrade():
    op.drop_index("messages_context_position_idx", table_name="messages")
    op.drop_table("context_checkpoints")
