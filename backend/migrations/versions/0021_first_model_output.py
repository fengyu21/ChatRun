"""Record the first attempted publication of visible model output."""

import sqlalchemy as sa
from alembic import op

revision = "0021_first_model_output"
down_revision = "0020_context_replacement"


def upgrade():
    op.add_column("steps", sa.Column("first_output_at", sa.DateTime(timezone=True)))
    op.create_check_constraint(
        "step_first_output_kind", "steps", "first_output_at IS NULL OR kind = 'model'"
    )


def downgrade():
    op.drop_constraint("step_first_output_kind", "steps", type_="check")
    op.drop_column("steps", "first_output_at")
