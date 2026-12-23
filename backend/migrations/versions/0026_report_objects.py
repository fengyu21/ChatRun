"""Remove the local report store. Never discard outstanding bytes or cleanup evidence."""

import sqlalchemy as sa
from alembic import op

revision = "0026_report_objects"
down_revision = "0025_upload_attempts"
branch_labels = None
depends_on = None


def drop_checks():
    for name in ("file_storage", "file_origin"):
        op.drop_constraint(name, "files", type_="check")


def upgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM files WHERE kind='artifact') OR EXISTS (SELECT FROM file_cleanup)
            THEN RAISE EXCEPTION '0026 cannot migrate local reports or pending cleanup';
            END IF;
        END $$
    """)
    op.drop_table("file_cleanup")
    drop_checks()
    op.drop_column("files", "storage_key")
    op.create_check_constraint(
        "file_storage",
        "files",
        "(kind = 'upload' AND artifact_sha256 IS NULL "
        "AND sha256 ~ '^[0-9a-f]{64}$' AND "
        "((upload_attempt IS NULL AND upload_deadline IS NULL) OR "
        "(state = 'uploading' AND upload_attempt IS NOT NULL AND upload_deadline IS NOT NULL))) "
        "OR (kind = 'artifact' AND artifact_sha256 IS NOT NULL "
        "AND artifact_sha256 ~ '^[0-9a-f]{64}$' "
        "AND upload_attempt IS NULL AND upload_deadline IS NULL)",
    )
    op.create_check_constraint(
        "file_origin",
        "files",
        "(kind = 'upload' AND state IN ('uploading','ready') "
        "AND upload_key IS NOT NULL AND sha256 IS NOT NULL AND run_id IS NULL AND step_id IS NULL) "
        "OR (kind = 'artifact' "
        "AND upload_key IS NULL AND sha256 IS NULL "
        "AND ((state IN ('staged','ready') AND run_id IS NOT NULL AND step_id IS NOT NULL) "
        "OR (state = 'deleted' AND run_id IS NULL AND step_id IS NULL)))",
    )


def downgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM files WHERE kind='artifact')
            THEN RAISE EXCEPTION 'Cannot downgrade 0026 with object-backed reports';
            END IF;
        END $$
    """)
    drop_checks()
    op.add_column("files", sa.Column("storage_key", sa.Text))
    op.create_unique_constraint("files_storage_key_key", "files", ["storage_key"])
    op.create_check_constraint(
        "file_storage",
        "files",
        "(kind = 'upload' AND storage_key IS NULL AND artifact_sha256 IS NULL "
        "AND sha256 ~ '^[0-9a-f]{64}$' AND "
        "((upload_attempt IS NULL AND upload_deadline IS NULL) OR "
        "(state = 'uploading' AND upload_attempt IS NOT NULL AND upload_deadline IS NOT NULL))) "
        "OR (kind = 'artifact' AND storage_key IS NOT NULL "
        "AND upload_attempt IS NULL AND upload_deadline IS NULL)",
    )
    op.create_check_constraint(
        "file_origin",
        "files",
        "(kind = 'upload' AND state IN ('uploading','ready') "
        "AND upload_key IS NOT NULL AND sha256 IS NOT NULL AND run_id IS NULL AND step_id IS NULL) "
        "OR (kind = 'artifact' AND state IN ('staged','ready','cleanup') "
        "AND upload_key IS NULL AND sha256 IS NULL AND run_id IS NOT NULL AND step_id IS NOT NULL)",
    )
    op.create_table(
        "file_cleanup",
        sa.Column("storage_key", sa.Text, primary_key=True),
        sa.Column("id", sa.Text, nullable=False),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("run_id", sa.Text, nullable=False),
        sa.Column("size_bytes", sa.BigInteger, nullable=False),
        sa.CheckConstraint("size_bytes > 0", name="file_cleanup_size"),
    )
    op.create_index("file_cleanup_owner_idx", "file_cleanup", ["tenant_id", "user_id"])
