"""Allow tenant-local references to shared PDF files and record explicit read grants."""

import sqlalchemy as sa
from alembic import op

revision = "0015_pdf_grants"
down_revision = "0014_teams"
branch_labels = None
depends_on = None

REFERENCES = ("message_files", "run_files", "task_files")


def upgrade():
    op.execute("SET CONSTRAINTS ALL IMMEDIATE")
    op.create_unique_constraint("files_id_tenant_key", "files", ["id", "tenant_id"])
    for table in REFERENCES:
        op.drop_constraint(f"{table}_file_id_tenant_id_user_id_fkey", table, type_="foreignkey")
        op.create_foreign_key(
            f"{table}_file_tenant_fk", table, "files", ["file_id", "tenant_id"], ["id", "tenant_id"]
        )
    op.create_table(
        "file_read_grants",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("file_id", sa.Text, nullable=False),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, sa.ForeignKey("users.id"), nullable=False),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("recipient_user_id", sa.Text, sa.ForeignKey("users.id")),
        sa.ForeignKeyConstraint(
            ["file_id", "tenant_id"], ["files.id", "files.tenant_id"], ondelete="CASCADE"
        ),
        sa.CheckConstraint(
            "(kind = 'member' AND recipient_user_id IS NOT NULL) OR "
            "(kind = 'tenant' AND recipient_user_id IS NULL)",
            name="file_read_grant_recipient",
        ),
    )
    op.create_index(
        "file_read_grants_tenant_key",
        "file_read_grants",
        ["file_id"],
        unique=True,
        postgresql_where=sa.text("kind = 'tenant'"),
    )
    op.create_index(
        "file_read_grants_member_key",
        "file_read_grants",
        ["file_id", "recipient_user_id"],
        unique=True,
        postgresql_where=sa.text("kind = 'member'"),
    )
    op.execute("SET CONSTRAINTS ALL DEFERRED")


def downgrade():
    op.execute("SET CONSTRAINTS ALL IMMEDIATE")
    op.execute(
        "LOCK TABLE message_files, run_files, task_files, file_read_grants IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM file_read_grants) THEN
                RAISE EXCEPTION 'Cannot remove existing file read grants';
            END IF;
        END $$
    """)
    for table in REFERENCES:
        op.execute(f"""
            DO $$ BEGIN
                IF EXISTS (SELECT 1 FROM {table} AS r JOIN files AS f ON f.id = r.file_id
                           WHERE f.user_id <> r.user_id) THEN
                    RAISE EXCEPTION 'Cannot downgrade cross-owner file references';
                END IF;
            END $$
        """)
        op.drop_constraint(f"{table}_file_tenant_fk", table, type_="foreignkey")
        op.create_foreign_key(
            f"{table}_file_id_tenant_id_user_id_fkey",
            table,
            "files",
            ["file_id", "tenant_id", "user_id"],
            ["id", "tenant_id", "user_id"],
        )
    op.drop_table("file_read_grants")
    op.drop_constraint("files_id_tenant_key", "files", type_="unique")
