"""Add credentials and browser login sessions without assigning legacy accounts."""

import sqlalchemy as sa
from alembic import op

revision = "0013_login_sessions"
down_revision = "0012_run_cancellation"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "login_credentials",
        sa.Column("user_id", sa.Text, sa.ForeignKey("users.id"), primary_key=True),
        sa.Column("tenant_id", sa.Text, nullable=False, unique=True),
        sa.Column("username", sa.String(64), nullable=False),
        sa.Column("password_hash", sa.Text, nullable=False),
        sa.UniqueConstraint("username", name="login_credentials_username_key"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
        ),
    )
    op.create_table(
        "login_sessions",
        sa.Column("token_digest", sa.LargeBinary(32), primary_key=True),
        sa.Column("user_id", sa.Text, sa.ForeignKey("login_credentials.user_id"), nullable=False),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("tenant_revision", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True)),
        sa.ForeignKeyConstraint(
            ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
        ),
    )


def downgrade():
    op.execute("LOCK TABLE login_credentials IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM login_credentials) THEN
                RAISE EXCEPTION 'Cannot remove registered login credentials';
            END IF;
        END $$
    """)
    op.drop_table("login_sessions")
    op.drop_table("login_credentials")
