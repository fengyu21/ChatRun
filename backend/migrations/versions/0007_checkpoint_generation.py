"""Version checkpoints that close gaps without advancing the history boundary."""

import sqlalchemy as sa
from alembic import op

revision = "0007_checkpoint_generation"
down_revision = "0006_checkpoint_uncovered"
branch_labels = None
depends_on = None

TABLE = "context_checkpoints"
BOUNDARY_KEY = "context_checkpoints_conversation_id_policy_covered_through_key"
VERSION_INDEX = "context_checkpoints_version_idx"


def upgrade():
    op.add_column(
        TABLE,
        sa.Column("generation", sa.BigInteger, sa.Identity(always=True), nullable=False),
    )
    op.drop_constraint(BOUNDARY_KEY, TABLE, type_="unique")
    op.create_index(
        VERSION_INDEX,
        TABLE,
        ["conversation_id", "policy", "covered_through", "generation"],
        unique=True,
    )


def downgrade():
    # 旧版只识别每个边界的首个检查点，相关后代可由原消息重新生成。
    op.execute(
        sa.text("""
        WITH RECURSIVE discarded(id) AS (
            SELECT id FROM (
                SELECT id, row_number() OVER (
                    PARTITION BY conversation_id, policy, covered_through ORDER BY generation
                ) AS version
                FROM context_checkpoints
            ) AS revisions WHERE version > 1
            UNION
            SELECT child.id
            FROM context_checkpoints AS child JOIN discarded ON child.parent_id = discarded.id
        )
        DELETE FROM context_checkpoints WHERE id IN (SELECT id FROM discarded)
    """)
    )
    op.create_unique_constraint(
        BOUNDARY_KEY, TABLE, ["conversation_id", "policy", "covered_through"]
    )
    op.drop_index(VERSION_INDEX, table_name=TABLE)
    op.drop_column(TABLE, "generation")
