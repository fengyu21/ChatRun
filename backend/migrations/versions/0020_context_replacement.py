"""Enforce at most one replacement model Step for a rejected input."""

import sqlalchemy as sa
from alembic import op

revision = "0020_context_replacement"
down_revision = "0019_execution_deadline"


def upgrade():
    op.create_index(
        "steps_one_context_replacement",
        "steps",
        ["parent_step_id"],
        unique=True,
        postgresql_where=sa.text("kind = 'model' AND parent_step_id IS NOT NULL"),
    )


def downgrade():
    op.drop_index("steps_one_context_replacement", table_name="steps")
