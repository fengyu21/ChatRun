"""Record new team creators and durable invitations."""

import sqlalchemy as sa
from alembic import op

revision = "0014_teams"
down_revision = "0013_login_sessions"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("tenants", sa.Column("created_by", sa.Text))
    op.create_foreign_key("tenants_creator_fk", "tenants", "users", ["created_by"], ["id"])
    op.create_table(
        "team_invitations",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("tenant_id", sa.Text, sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("user_id", sa.Text, sa.ForeignKey("users.id"), nullable=False),
        sa.Column("recipient_user_id", sa.Text, sa.ForeignKey("users.id"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("accepted_at", sa.DateTime(timezone=True)),
    )
    pending = sa.text("accepted_at IS NULL")
    op.create_index(
        "team_invitations_pending_key",
        "team_invitations",
        ["tenant_id", "recipient_user_id"],
        unique=True,
        postgresql_where=pending,
    )
    op.create_index(
        "team_invitations_recipient_idx",
        "team_invitations",
        ["recipient_user_id"],
        postgresql_where=pending,
    )


def downgrade():
    op.execute("LOCK TABLE tenants IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM tenants WHERE created_by IS NOT NULL) THEN
                RAISE EXCEPTION 'Cannot remove team ownership and invitations';
            END IF;
        END $$
    """)
    op.drop_table("team_invitations")
    op.drop_constraint("tenants_creator_fk", "tenants", type_="foreignkey")
    op.drop_column("tenants", "created_by")
