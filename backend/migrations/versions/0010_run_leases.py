"""Finalize legacy interrupted Runs offline and install hard leases."""

import sqlalchemy as sa
from alembic import op

revision = "0010_run_leases"
down_revision = "0009_task_proposals"
branch_labels = None
depends_on = None


# 在同一迁移事务内复现 0009 的失败收尾，包括未应用输入的后继 Run。
INTERRUPT_LEGACY = """
DO $$
DECLARE
    r record;
    step text;
    first_input record;
    followup text;
    seq_no bigint;
    at_time text;
    err jsonb := jsonb_build_object('category','internal','code','worker_interrupted',
        'message','执行中断','source','runtime','retryable',false);
    payload jsonb;
BEGIN
    FOR r IN SELECT * FROM runs WHERE state = 'running' ORDER BY created_at, id LOOP
        at_time := to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"');
        SELECT COALESCE(max(seq), 0) INTO seq_no FROM run_events WHERE run_id = r.id;
        FOR step IN SELECT id FROM steps WHERE run_id = r.id AND state = 'running'
                    ORDER BY position LOOP
            UPDATE steps SET state = 'failed', error = err, finished_at = at_time WHERE id = step;
            seq_no := seq_no + 1;
            INSERT INTO run_events (run_id, seq, tenant_id, user_id, payload)
            VALUES (r.id, seq_no, r.tenant_id, r.user_id,
                jsonb_build_object('v',1,'run_id',r.id,'seq',seq_no,'ts',at_time,
                    'type','step.finished','step_id',step,
                    'data',jsonb_build_object('state','failed','error',err)));
        END LOOP;
        UPDATE files SET state = 'cleanup' WHERE run_id = r.id AND state = 'staged';
        UPDATE runs SET state = 'failed', finished_at = at_time, error = err WHERE id = r.id;

        payload := jsonb_build_object('state','failed','error',err);
        SELECT id, content INTO first_input FROM messages
            WHERE run_id = r.id AND pending_input ORDER BY position LIMIT 1;
        IF FOUND THEN
            followup := 'run_' || replace(gen_random_uuid()::text, '-', '');
            INSERT INTO runs (id, tenant_id, user_id, conversation_id, input_message_id,
                              trigger, state, request_fingerprint, created_at)
            VALUES (followup, r.tenant_id, r.user_id, r.conversation_id, first_input.id,
                    'message', 'queued',
                    encode(sha256(convert_to(to_jsonb(first_input.content)::text, 'UTF8')), 'hex'),
                    at_time);
            INSERT INTO run_files (run_id, file_id, tenant_id, user_id, conversation_id)
            SELECT followup, f.id, r.tenant_id, r.user_id, r.conversation_id FROM files f
            WHERE f.tenant_id = r.tenant_id AND f.user_id = r.user_id AND f.state = 'ready'
              AND f.id IN (
                SELECT mf.file_id FROM message_files mf JOIN messages m ON m.id = mf.message_id
                WHERE mf.conversation_id = r.conversation_id
                  AND (NOT m.pending_input OR m.id = first_input.id)
                UNION ALL
                SELECT tf.file_id FROM task_files tf JOIN task_proposals p
                  ON p.result->>'task_id' = tf.task_id
                WHERE p.status = 'confirmed' AND p.result->>'conversation_id' = r.conversation_id
                UNION ALL
                SELECT rf.file_id FROM run_files rf JOIN runs previous ON previous.id = rf.run_id
                  JOIN task_proposals p ON p.result->>'task_id' = previous.task_id
                WHERE previous.state = 'succeeded' AND p.status = 'confirmed'
                  AND p.result->>'conversation_id' = r.conversation_id
              );
            UPDATE messages SET run_id = followup, pending_input = false, position = DEFAULT
                WHERE id = first_input.id;
            UPDATE messages SET run_id = followup WHERE run_id = r.id AND pending_input;
            INSERT INTO run_events (run_id, seq, tenant_id, user_id, payload)
            VALUES (followup, 1, r.tenant_id, r.user_id,
                jsonb_build_object('v',1,'run_id',followup,'seq',1,'ts',at_time,
                    'type','run.created','data',jsonb_build_object(
                        'state','queued','trigger','message','message_id',first_input.id)));
            payload := payload || jsonb_build_object('followup_run_id',followup);
        END IF;
        seq_no := seq_no + 1;
        INSERT INTO run_events (run_id, seq, tenant_id, user_id, payload)
        VALUES (r.id, seq_no, r.tenant_id, r.user_id,
            jsonb_build_object('v',1,'run_id',r.id,'seq',seq_no,'ts',at_time,
                'type','run.finished','data',payload));
    END LOOP;
END $$
"""


def upgrade():
    op.add_column("runs", sa.Column("worker_id", sa.Text))
    op.add_column(
        "runs", sa.Column("fencing_token", sa.BigInteger, server_default="0", nullable=False)
    )
    op.add_column("runs", sa.Column("lease_until", sa.DateTime(timezone=True)))
    op.execute(INTERRUPT_LEGACY)
    # 后继 Run 与输入消息的双向外键延迟到这里统一验证，再加约束。
    op.execute("SET CONSTRAINTS ALL IMMEDIATE")
    op.create_check_constraint("runs_fencing_token_valid", "runs", "fencing_token >= 0")
    op.create_check_constraint(
        "runs_lease_matches_state",
        "runs",
        "(state = 'running' AND worker_id IS NOT NULL AND worker_id <> '' "
        "AND fencing_token > 0 AND lease_until IS NOT NULL AND isfinite(lease_until)) "
        "OR (state <> 'running' AND worker_id IS NULL AND lease_until IS NULL)",
    )
    op.create_index(
        "runs_one_running_per_conversation",
        "runs",
        ["conversation_id"],
        unique=True,
        postgresql_where=sa.text("state = 'running'"),
    )
    op.execute("SET CONSTRAINTS ALL DEFERRED")


def downgrade():
    op.execute("LOCK TABLE runs IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM runs WHERE state = 'running') THEN
                RAISE EXCEPTION 'Complete or reclaim running Runs before downgrading';
            END IF;
        END $$
    """)
    op.drop_index("runs_one_running_per_conversation", table_name="runs")
    op.drop_constraint("runs_lease_matches_state", "runs", type_="check")
    op.drop_constraint("runs_fencing_token_valid", "runs", type_="check")
    op.drop_column("runs", "lease_until")
    op.drop_column("runs", "fencing_token")
    op.drop_column("runs", "worker_id")
