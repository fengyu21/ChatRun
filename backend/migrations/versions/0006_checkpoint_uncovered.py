"""Keep unsummarized historical ranges below a checkpoint boundary."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0006_checkpoint_uncovered"
down_revision = "0005_context_checkpoints"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "context_checkpoints",
        sa.Column("uncovered_ranges", JSONB, nullable=False, server_default=sa.text("'[]'::jsonb")),
    )


def downgrade():
    # 含缺口的检查点不能交给只识别连续前缀的旧版读取器。
    op.execute("DELETE FROM context_checkpoints WHERE uncovered_ranges <> '[]'::jsonb")
    op.drop_column("context_checkpoints", "uncovered_ranges")
