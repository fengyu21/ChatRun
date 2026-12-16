"""Add durable Run cancellation and Step attempt registrations."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0012_run_cancellation"
down_revision = "0011_step_recovery"
branch_labels = None
depends_on = None


def upgrade():
    # 连续升级时，0011 对旧 Run 的更新可能留下延迟外键触发器。
    op.execute("SET CONSTRAINTS ALL IMMEDIATE")
    op.add_column("runs", sa.Column("cancel_requested_at", sa.DateTime(timezone=True)))
    op.add_column("steps", sa.Column("attempt_registrations", JSONB))
    op.drop_constraint("step_state", "steps", type_="check")
    op.create_check_constraint(
        "step_state", "steps", "state IN ('running','succeeded','failed','cancelled')"
    )
    op.execute("SET CONSTRAINTS ALL DEFERRED")


def downgrade():
    op.execute("LOCK TABLE runs IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM runs
                       WHERE state = 'running' AND cancel_requested_at IS NOT NULL)
               OR EXISTS (SELECT 1 FROM steps WHERE state = 'cancelled') THEN
                RAISE EXCEPTION 'This database contains P3.4 cancellation history';
            END IF;
        END $$
    """)
    op.drop_constraint("step_state", "steps", type_="check")
    op.create_check_constraint("step_state", "steps", "state IN ('running','succeeded','failed')")
    op.drop_column("steps", "attempt_registrations")
    op.drop_column("runs", "cancel_requested_at")
