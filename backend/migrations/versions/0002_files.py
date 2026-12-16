"""Private files, quota reservations and attachment snapshots."""

from alembic import op

revision = "0002_files"
down_revision = "0001_p01"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE files (
            id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, user_id TEXT NOT NULL,
            name TEXT NOT NULL, media_type TEXT NOT NULL, size_bytes BIGINT NOT NULL,
            storage_key TEXT NOT NULL UNIQUE, state TEXT NOT NULL, kind TEXT NOT NULL,
            upload_key TEXT, sha256 TEXT, run_id TEXT, step_id TEXT, created_at TEXT NOT NULL,
            UNIQUE (id, tenant_id, user_id), UNIQUE (tenant_id, user_id, upload_key),
            CONSTRAINT file_size CHECK (size_bytes > 0),
            CONSTRAINT file_origin CHECK (
                (kind = 'upload' AND state IN ('uploading','ready')
                AND upload_key IS NOT NULL AND sha256 IS NOT NULL
                AND run_id IS NULL AND step_id IS NULL)
                OR (kind = 'artifact' AND state IN ('staged','ready','cleanup')
                AND upload_key IS NULL AND sha256 IS NULL
                AND run_id IS NOT NULL AND step_id IS NOT NULL)
            ),
            FOREIGN KEY (tenant_id, user_id) REFERENCES memberships (tenant_id, user_id),
            FOREIGN KEY (step_id, run_id, tenant_id, user_id)
                REFERENCES steps (id, run_id, tenant_id, user_id)
        )
    """)
    op.create_index("files_run_idx", "files", ["run_id"])
    for parent, column in (("messages", "message_id"), ("runs", "run_id")):
        op.execute(f"""
            CREATE TABLE {parent[:-1]}_files (
                {column} TEXT NOT NULL, file_id TEXT NOT NULL, tenant_id TEXT NOT NULL,
                user_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
                PRIMARY KEY ({column}, file_id),
                FOREIGN KEY ({column}, tenant_id, user_id, conversation_id)
                    REFERENCES {parent} (id, tenant_id, user_id, conversation_id),
                FOREIGN KEY (file_id, tenant_id, user_id) REFERENCES files (id, tenant_id, user_id)
            )
        """)
    op.create_index("message_files_conversation_idx", "message_files", ["conversation_id"])


def downgrade():
    op.drop_table("run_files")
    op.drop_table("message_files")
    op.drop_table("files")
