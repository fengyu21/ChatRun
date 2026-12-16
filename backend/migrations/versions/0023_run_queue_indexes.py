"""Index per-conversation queue heads and running lease recovery."""

import sqlalchemy as sa
from alembic import op

revision = "0023_run_queue_indexes"
down_revision = "0022_stream_identity"


def upgrade():
    op.create_index(
        "runs_queued_conversation_idx",
        "runs",
        ["conversation_id", "created_at", "id"],
        postgresql_where=sa.text("state = 'queued'"),
    )
    op.create_index(
        "runs_running_lease_idx",
        "runs",
        ["lease_until", "id"],
        postgresql_include=["conversation_id"],
        postgresql_where=sa.text("state = 'running'"),
    )


def downgrade():
    op.drop_index("runs_running_lease_idx", table_name="runs")
    op.drop_index("runs_queued_conversation_idx", table_name="runs")
