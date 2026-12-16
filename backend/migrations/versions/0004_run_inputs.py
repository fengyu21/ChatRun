"""Allow a chat Run to receive user messages between model calls."""

import sqlalchemy as sa
from alembic import op

revision = "0004_run_inputs"
down_revision = "0003_schedules"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "messages",
        sa.Column("pending_input", sa.Boolean, nullable=False, server_default=sa.false()),
    )
    op.create_check_constraint(
        "pending_user_input", "messages", "NOT pending_input OR role = 'user'"
    )
    op.drop_constraint("messages_run_id_role_key", "messages", type_="unique")
    op.create_index(
        "messages_run_assistant_key",
        "messages",
        ["run_id"],
        unique=True,
        postgresql_where=sa.text("role = 'assistant'"),
    )
    op.create_index(
        "messages_pending_run_idx",
        "messages",
        ["run_id", "position"],
        postgresql_where=sa.text("pending_input"),
    )


def downgrade():
    # The old uniqueness rule rejects a downgrade once a Run has several user messages.
    op.create_unique_constraint("messages_run_id_role_key", "messages", ["run_id", "role"])
    op.drop_index("messages_pending_run_idx", table_name="messages")
    op.drop_index("messages_run_assistant_key", table_name="messages")
    op.drop_constraint("pending_user_input", "messages", type_="check")
    op.drop_column("messages", "pending_input")
