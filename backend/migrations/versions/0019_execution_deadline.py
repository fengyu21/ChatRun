"""Persist the execution deadline independently of the Run's execution manifest."""

import sqlalchemy as sa
from alembic import op

revision = "0019_execution_deadline"
down_revision = "0018_chat_history"


def upgrade():
    op.add_column("runs", sa.Column("execution_deadline", sa.DateTime(timezone=True)))


def downgrade():
    op.drop_column("runs", "execution_deadline")
