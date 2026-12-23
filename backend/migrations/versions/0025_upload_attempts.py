"""New databases only. Uploads have no local storage key."""

import sqlalchemy as sa
from alembic import op

revision = "0025_upload_attempts"
down_revision = "0024_workspace_objects"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM files) OR EXISTS (SELECT FROM memberships)
                OR EXISTS (SELECT FROM file_cleanup) THEN
                RAISE EXCEPTION '0025 requires a fresh database';
            END IF;
        END $$
    """)
    op.alter_column("files", "storage_key", nullable=True)
    op.add_column("files", sa.Column("upload_attempt", sa.Text))
    op.create_unique_constraint("files_upload_attempt_key", "files", ["upload_attempt"])
    op.add_column("files", sa.Column("upload_deadline", sa.DateTime(timezone=True)))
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
    op.create_index(
        "files_upload_due",
        "files",
        ["upload_deadline", "id"],
        postgresql_where=sa.text("state = 'uploading'"),
    )
    # Membership activation via UPDATE must never reset an existing allocation.
    op.execute("""
        CREATE FUNCTION initialize_workspace_quota() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO workspace_quotas(tenant_id,user_id,quota_bytes)
            VALUES (NEW.tenant_id,NEW.user_id,
                    current_setting('chatrun.quota_bytes')::bigint);
            RETURN NEW;
        END $$
    """)
    op.execute("""
        CREATE TRIGGER membership_quota AFTER INSERT ON memberships
        FOR EACH ROW EXECUTE FUNCTION initialize_workspace_quota()
    """)


def downgrade():
    # The previous schema requires a local path for every upload.
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM files WHERE storage_key IS NULL) THEN
                RAISE EXCEPTION 'Cannot downgrade 0025 with object-backed uploads';
            END IF;
        END $$
    """)
    op.execute("DROP TRIGGER membership_quota ON memberships")
    op.execute("DROP FUNCTION initialize_workspace_quota()")
    op.drop_index("files_upload_due", table_name="files")
    op.drop_constraint("file_storage", "files", type_="check")
    op.drop_column("files", "upload_attempt")
    op.drop_column("files", "upload_deadline")
    op.alter_column("files", "storage_key", nullable=False)
