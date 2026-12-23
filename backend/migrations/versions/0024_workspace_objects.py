"""Register physical object attempts and per-member quotas."""

import sqlalchemy as sa
from alembic import op

revision = "0024_workspace_objects"
down_revision = "0023_run_queue_indexes"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "workspace_quotas",
        sa.Column("tenant_id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, primary_key=True),
        sa.Column("quota_bytes", sa.BigInteger, nullable=False),
        sa.Column("allocated_bytes", sa.BigInteger, nullable=False, server_default="0"),
        sa.CheckConstraint("quota_bytes >= 0 AND allocated_bytes >= 0", name="quota_nonnegative"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
        ),
    )

    op.create_table(
        "file_objects",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("file_id", sa.Text, sa.ForeignKey("files.id"), nullable=False),
        sa.Column("storage_key", sa.Text, nullable=False, unique=True),
        sa.Column("size_bytes", sa.BigInteger, nullable=False),
        sa.Column("sha256", sa.Text, nullable=False),
        sa.Column("state", sa.Text, nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("cleanup_after", sa.DateTime(timezone=True)),
        sa.CheckConstraint("storage_key <> ''", name="object_key"),
        sa.CheckConstraint("size_bytes > 0", name="object_size"),
        sa.CheckConstraint("sha256 ~ '^[0-9a-f]{64}$'", name="object_digest"),
        sa.CheckConstraint(
            "state IN ('writing','available','active','cleanup')", name="object_state"
        ),
    )
    op.create_index("objects_file_idx", "file_objects", ["file_id"])
    op.create_index(
        "objects_active_idx",
        "file_objects",
        ["file_id"],
        unique=True,
        postgresql_where=sa.text("state = 'active'"),
    )
    op.create_index(
        "objects_cleanup_idx",
        "file_objects",
        ["cleanup_after", "id"],
        postgresql_where=sa.text("state = 'cleanup'"),
    )
    op.execute("""
        CREATE FUNCTION check_object_identity() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF (NEW.id, NEW.file_id, NEW.storage_key, NEW.size_bytes, NEW.sha256)
                IS DISTINCT FROM
               (OLD.id, OLD.file_id, OLD.storage_key, OLD.size_bytes, OLD.sha256) THEN
                RAISE EXCEPTION 'immutable object identity' USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute("""
        CREATE TRIGGER object_identity BEFORE UPDATE ON file_objects
        FOR EACH ROW EXECUTE FUNCTION check_object_identity()
    """)


def downgrade():
    op.drop_table("file_objects")
    op.execute("DROP FUNCTION check_object_identity()")
    op.drop_table("workspace_quotas")
