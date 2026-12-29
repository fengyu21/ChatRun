import re

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import create_async_engine

from app.contracts import DEFAULT_FILE_QUOTA_BYTES

SCHEMA_REVISION = "0029_run_bases"
metadata = sa.MetaData()
history_sequence = sa.Sequence("messages_history_seq", metadata=metadata, cache=1)
RUN_TRIGGERS = "trigger IN ('message','schedule','task','rerun')"
RUN_INPUT_SOURCE = (
    "(input_message_id IS NOT NULL AND schedule_id IS NULL AND task_id IS NULL "
    "AND scheduled_for IS NULL AND task_snapshot IS NULL "
    "AND ((input_version = 1 AND history_cutoff IS NULL) OR input_version = 2) "
    "AND trigger IN ('message','schedule') AND snapshot_attachment_ids IS NULL "
    "AND rerun_of_run_id IS NULL) "
    "OR (input_message_id IS NULL AND task_id IS NOT NULL AND task_snapshot IS NOT NULL "
    "AND (history_cutoff IS NOT NULL OR (input_version = 2 AND trigger <> 'rerun')) "
    "AND snapshot_attachment_ids IS NOT NULL AND ("
    "(trigger = 'schedule' AND schedule_id IS NOT NULL AND scheduled_for IS NOT NULL "
    "AND rerun_of_run_id IS NULL) OR (schedule_id IS NULL AND scheduled_for IS NULL "
    "AND ((trigger = 'task' AND rerun_of_run_id IS NULL) "
    "OR (trigger = 'rerun' AND rerun_of_run_id IS NOT NULL)))))"
)

tenants = sa.Table(
    "tenants",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("name", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.Column("created_by", sa.Text, sa.ForeignKey("users.id", name="tenants_creator_fk")),
)
users = sa.Table(
    "users",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("display_name", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
)
memberships = sa.Table(
    "memberships",
    metadata,
    sa.Column("tenant_id", sa.Text, sa.ForeignKey("tenants.id"), primary_key=True),
    sa.Column("user_id", sa.Text, sa.ForeignKey("users.id"), primary_key=True),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.CheckConstraint("status IN ('active','inactive')", name="membership_status"),
)
login_credentials = sa.Table(
    "login_credentials",
    metadata,
    sa.Column("user_id", sa.Text, sa.ForeignKey("users.id"), primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False, unique=True),
    sa.Column("username", sa.String(64), nullable=False),
    sa.Column("password_hash", sa.Text, nullable=False),
    sa.UniqueConstraint("username", name="login_credentials_username_key"),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
    ),
)
login_sessions = sa.Table(
    "login_sessions",
    metadata,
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
team_invitations = sa.Table(
    "team_invitations",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, sa.ForeignKey("tenants.id"), nullable=False),
    sa.Column("user_id", sa.Text, sa.ForeignKey("users.id"), nullable=False),
    sa.Column("recipient_user_id", sa.Text, sa.ForeignKey("users.id"), nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column("accepted_at", sa.DateTime(timezone=True)),
)
sa.Index(
    "team_invitations_pending_key",
    team_invitations.c.tenant_id,
    team_invitations.c.recipient_user_id,
    unique=True,
    postgresql_where=team_invitations.c.accepted_at.is_(None),
)
sa.Index(
    "team_invitations_recipient_idx",
    team_invitations.c.recipient_user_id,
    postgresql_where=team_invitations.c.accepted_at.is_(None),
)
conversations = sa.Table(
    "conversations",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.UniqueConstraint("id", "tenant_id", "user_id"),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"],
        ["memberships.tenant_id", "memberships.user_id"],
    ),
)
runs = sa.Table(
    "runs",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("conversation_id", sa.Text, nullable=False),
    sa.Column("input_message_id", sa.Text, unique=True),
    sa.Column("trigger", sa.Text, nullable=False),
    sa.Column("state", sa.Text, nullable=False),
    sa.Column("request_fingerprint", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.Column("started_at", sa.Text),
    sa.Column("finished_at", sa.Text),
    sa.Column("error", JSONB),
    sa.Column("usage", JSONB),
    sa.Column("task_id", sa.Text),
    sa.Column("schedule_id", sa.Text),
    sa.Column("active_schedule_id", sa.Text),
    sa.Column("scheduled_for", sa.DateTime(timezone=True)),
    sa.Column("task_snapshot", JSONB),
    sa.Column("history_cutoff", sa.BigInteger),
    sa.Column("input_version", sa.SmallInteger, nullable=False, server_default="1"),
    sa.Column("finalized_history_seq", sa.BigInteger),
    sa.Column("snapshot_attachment_ids", JSONB),
    sa.Column("rerun_of_run_id", sa.Text),
    sa.Column("worker_id", sa.Text),
    sa.Column("fencing_token", sa.BigInteger, server_default="0", nullable=False),
    sa.Column("lease_until", sa.DateTime(timezone=True)),
    sa.Column("execution_deadline", sa.DateTime(timezone=True)),
    sa.Column("execution_limits", JSONB),
    sa.Column("cancel_requested_at", sa.DateTime(timezone=True)),
    sa.UniqueConstraint("id", "tenant_id", "user_id"),
    sa.UniqueConstraint("id", "tenant_id", "user_id", "conversation_id"),
    sa.UniqueConstraint("schedule_id", "scheduled_for", name="runs_unique_trigger"),
    sa.CheckConstraint(
        "active_schedule_id IS NULL "
        "OR (schedule_id IS NOT NULL AND active_schedule_id = schedule_id)",
        name="runs_active_schedule_matches_origin",
    ),
    sa.CheckConstraint(RUN_TRIGGERS, name="run_trigger"),
    sa.CheckConstraint(RUN_INPUT_SOURCE, name="runs_input_source"),
    sa.CheckConstraint(
        "input_version IN (1, 2) AND (input_version = 1 OR state <> 'running' "
        "OR history_cutoff IS NOT NULL)",
        name="runs_input_version",
    ),
    sa.CheckConstraint("fencing_token >= 0", name="runs_fencing_token_valid"),
    sa.CheckConstraint(
        "(state = 'running' AND worker_id IS NOT NULL AND worker_id <> '' "
        "AND fencing_token > 0 AND lease_until IS NOT NULL AND isfinite(lease_until)) "
        "OR (state <> 'running' AND worker_id IS NULL AND lease_until IS NULL)",
        name="runs_lease_matches_state",
    ),
    sa.ForeignKeyConstraint(
        ["rerun_of_run_id", "tenant_id", "user_id", "conversation_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id", "runs.conversation_id"],
        name="runs_rerun_fk",
    ),
    sa.CheckConstraint(
        "state IN ('queued','running','succeeded','failed','cancelled','expired')",
        name="run_state",
    ),
    sa.ForeignKeyConstraint(
        ["conversation_id", "tenant_id", "user_id"],
        ["conversations.id", "conversations.tenant_id", "conversations.user_id"],
    ),
)
messages = sa.Table(
    "messages",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("conversation_id", sa.Text, nullable=False),
    sa.Column("run_id", sa.Text, nullable=False),
    sa.Column("role", sa.Text, nullable=False),
    sa.Column("content", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.Column("position", sa.BigInteger, sa.Identity(), nullable=False, unique=True),
    sa.Column("pending_input", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.Column("history_seq", sa.BigInteger),
    sa.Column("consumed_step_id", sa.Text),
    sa.Column("source_step_id", sa.Text),
    sa.Column("tool_calls", JSONB(none_as_null=True)),
    sa.Column("tool_result", JSONB(none_as_null=True)),
    sa.Column("published", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.ForeignKeyConstraint(
        ["source_step_id", "run_id", "tenant_id", "user_id"],
        ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
        name="messages_source_step_fk",
    ),
    sa.UniqueConstraint("source_step_id", name="messages_source_step_key"),
    sa.UniqueConstraint("id", "source_step_id", name="messages_output_source_key"),
    sa.CheckConstraint(
        "(NOT published OR (role = 'assistant' AND history_seq IS NOT NULL)) "
        "AND (role = 'user' OR submitted_attachment_ids IS NULL) "
        "AND ((role IN ('assistant','tool')) = (source_step_id IS NOT NULL)) "
        "AND (tool_calls IS NULL OR (role = 'assistant' AND "
        "jsonb_typeof(tool_calls) = 'array' AND tool_calls <> '[]'::jsonb)) "
        "AND ((role = 'tool') = (tool_result IS NOT NULL)) "
        "AND (tool_result IS NULL OR (jsonb_typeof(tool_result) = 'object' "
        "AND tool_result ?& ARRAY['name','tool_call_id','result'] "
        "AND jsonb_typeof(tool_result->'result') = 'object'))",
        name="messages_output_fields",
    ),
    sa.Column("idempotency_key", sa.Text),
    sa.Column("request_fingerprint", sa.Text),
    sa.Column("submitted_attachment_ids", JSONB),
    sa.Column("interrupted", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.CheckConstraint("NOT interrupted OR role = 'assistant'", name="messages_interrupted_role"),
    sa.CheckConstraint(
        "(idempotency_key IS NULL AND request_fingerprint IS NULL) OR "
        "(role = 'user' AND idempotency_key IS NOT NULL AND request_fingerprint IS NOT NULL "
        "AND ((history_seq IS NULL) = (consumed_step_id IS NULL)))",
        name="messages_submission_fields",
    ),
    sa.CheckConstraint(
        "consumed_step_id IS NULL OR (role = 'user' AND history_seq IS NOT NULL)",
        name="messages_consumed_input",
    ),
    sa.ForeignKeyConstraint(
        ["consumed_step_id", "run_id", "tenant_id", "user_id"],
        ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
        name="messages_consumed_step_fk",
    ),
    sa.CheckConstraint("role IN ('user','assistant','tool','runtime')", name="message_role"),
    sa.CheckConstraint("NOT pending_input OR role = 'user'", name="pending_user_input"),
    sa.UniqueConstraint("id", "tenant_id", "user_id", "conversation_id"),
    sa.ForeignKeyConstraint(
        ["run_id", "tenant_id", "user_id", "conversation_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id", "runs.conversation_id"],
        deferrable=True,
        initially="DEFERRED",
    ),
)
sa.Index(
    "messages_run_assistant_key",
    messages.c.run_id,
    unique=True,
    postgresql_where=messages.c.published,
)
sa.Index(
    "messages_pending_run_idx",
    messages.c.run_id,
    messages.c.position,
    postgresql_where=messages.c.pending_input,
)
sa.Index(
    "messages_context_position_idx",
    messages.c.conversation_id,
    messages.c.position,
    postgresql_where=~messages.c.pending_input,
)
context_checkpoints = sa.Table(
    "context_checkpoints",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("conversation_id", sa.Text, nullable=False),
    sa.Column("parent_id", sa.Text),
    sa.Column("policy", sa.Text, nullable=False),
    sa.Column("summary", sa.Text, nullable=False),
    sa.Column("covered_through", sa.BigInteger, nullable=False),
    sa.Column("generation", sa.BigInteger, sa.Identity(always=True), nullable=False),
    sa.Column("uncovered_ranges", JSONB, nullable=False, server_default=sa.text("'[]'::jsonb")),
    sa.Column("reference_through", sa.BigInteger, nullable=False),
    sa.Column("file_ids", JSONB, nullable=False),
    sa.CheckConstraint("covered_through > 0 AND covered_through <= reference_through"),
    sa.UniqueConstraint("id", "conversation_id", "tenant_id", "user_id", "policy"),
    sa.ForeignKeyConstraint(
        ["conversation_id", "tenant_id", "user_id"],
        ["conversations.id", "conversations.tenant_id", "conversations.user_id"],
    ),
    sa.ForeignKeyConstraint(
        ["parent_id", "conversation_id", "tenant_id", "user_id", "policy"],
        [
            f"context_checkpoints.{key}"
            for key in ("id", "conversation_id", "tenant_id", "user_id", "policy")
        ],
    ),
)
sa.Index(
    "context_checkpoints_version_idx",
    context_checkpoints.c.conversation_id,
    context_checkpoints.c.policy,
    context_checkpoints.c.covered_through,
    context_checkpoints.c.generation,
    unique=True,
)
runs.append_constraint(
    sa.ForeignKeyConstraint(
        ["input_message_id", "tenant_id", "user_id", "conversation_id"],
        ["messages.id", "messages.tenant_id", "messages.user_id", "messages.conversation_id"],
        name="runs_input_message_fk",
        use_alter=True,
        deferrable=True,
        initially="DEFERRED",
    )
)
run_bases = sa.Table(
    "run_bases",
    metadata,
    sa.Column("run_id", sa.Text, primary_key=True),
    sa.Column("version", sa.Integer, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("conversation_id", sa.Text, nullable=False),
    sa.Column("cutoff", sa.BigInteger, nullable=False),
    sa.Column("policy", sa.Text, nullable=False),
    sa.Column("rules_version", sa.Text, nullable=False),
    sa.Column("checkpoint_id", sa.Text),
    sa.Column("checkpoint_policy", sa.Text),
    sa.Column("uncovered_ranges", JSONB, nullable=False, server_default=sa.text("'[]'::jsonb")),
    sa.Column("system_digest", sa.Text, nullable=False),
    sa.Column("tools_digest", sa.Text, nullable=False),
    sa.Column("config_digest", sa.Text, nullable=False),
    sa.Column("memory_digest", sa.Text),
    sa.Column("task_input_digest", sa.Text),
    sa.Column("previous_task_digest", sa.Text),
    sa.Column("parent_version", sa.Integer),
    sa.Column("cause", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.CheckConstraint("version >= 0", name="run_bases_version"),
    sa.CheckConstraint(
        "(version=0 AND parent_version IS NULL AND cause='start') OR "
        "(version>0 AND parent_version IS NOT NULL AND parent_version=version-1 "
        "AND cause='compaction')",
        name="run_bases_parent",
    ),
    sa.CheckConstraint(
        "(checkpoint_id IS NULL) = (checkpoint_policy IS NULL)", name="run_bases_checkpoint"
    ),
    sa.CheckConstraint("cause IN ('start','compaction')", name="run_bases_cause"),
    sa.CheckConstraint("cutoff >= 0", name="run_bases_cutoff"),
    sa.ForeignKeyConstraint(
        ["run_id", "parent_version"],
        ["run_bases.run_id", "run_bases.version"],
        name="run_bases_parent_fk",
    ),
    sa.ForeignKeyConstraint(
        ["run_id", "tenant_id", "user_id", "conversation_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id", "runs.conversation_id"],
        name="run_bases_run_fk",
        ondelete="CASCADE",
    ),
    sa.ForeignKeyConstraint(
        ["checkpoint_id", "conversation_id", "tenant_id", "user_id", "checkpoint_policy"],
        [
            "context_checkpoints.id",
            "context_checkpoints.conversation_id",
            "context_checkpoints.tenant_id",
            "context_checkpoints.user_id",
            "context_checkpoints.policy",
        ],
        name="run_bases_checkpoint_fk",
    ),
)
steps = sa.Table(
    "steps",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("run_id", sa.Text, nullable=False),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("kind", sa.Text, nullable=False),
    sa.Column("iteration", sa.Integer, nullable=False),
    sa.Column("attempt", sa.Integer, nullable=False),
    sa.Column("state", sa.Text, nullable=False),
    sa.Column("tool_name", sa.Text),
    sa.Column("parent_step_id", sa.Text),
    sa.Column("tool_call_id", sa.Text),
    sa.Column("started_at", sa.Text),
    sa.Column("finished_at", sa.Text),
    sa.Column("error", JSONB),
    sa.Column("usage", JSONB),
    sa.Column("position", sa.BigInteger, sa.Identity(), nullable=False, unique=True),
    sa.UniqueConstraint("id", "run_id", "tenant_id", "user_id"),
    sa.Column("execution", JSONB),
    sa.Column("output_message_id", sa.Text),
    sa.Column("output_meta", JSONB),
    sa.ForeignKeyConstraint(
        ["output_message_id", "id"],
        ["messages.id", "messages.source_step_id"],
        name="steps_output_message_fk",
        use_alter=True,
        deferrable=True,
        initially="DEFERRED",
    ),
    sa.Column("attempt_token", sa.BigInteger),
    sa.Column("base_version", sa.Integer),
    sa.Column("inputs_accepted", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.Column("input_message_ids", JSONB),
    sa.Column("increment_through", sa.BigInteger),
    sa.Column("input_state", JSONB),
    sa.CheckConstraint(
        "(NOT inputs_accepted OR (kind = 'model' AND input_message_ids IS NOT NULL "
        "AND jsonb_typeof(input_message_ids) = 'array' AND increment_through IS NOT NULL "
        "AND base_version IS NOT NULL AND input_state IS NOT NULL "
        "AND jsonb_typeof(input_state)='object')) "
        "AND (inputs_accepted OR input_message_ids IS NULL)",
        name="steps_input_acceptance",
    ),
    sa.CheckConstraint(
        "increment_through IS NULL OR (increment_through >= 0 AND "
        "((increment_through = 0) OR inputs_accepted))",
        name="steps_increment_through",
    ),
    sa.ForeignKeyConstraint(
        ["run_id", "base_version"],
        ["run_bases.run_id", "run_bases.version"],
        name="steps_base_version_fk",
    ),
    sa.Column("first_output_at", sa.DateTime(timezone=True)),
    sa.Column("not_before", sa.DateTime(timezone=True)),
    sa.Column("retry_wait", sa.Double, nullable=False, server_default="0"),
    sa.Column("retry_errors", JSONB),
    sa.Column("attempt_registrations", JSONB),
    sa.CheckConstraint("kind IN ('model','tool')", name="step_kind"),
    sa.CheckConstraint("first_output_at IS NULL OR kind = 'model'", name="step_first_output_kind"),
    sa.CheckConstraint(
        "state IN ('pending','running','succeeded','failed','cancelled')", name="step_state"
    ),
    sa.CheckConstraint(
        "(attempt > 0 AND started_at IS NOT NULL AND state <> 'pending') OR "
        "(attempt = 0 AND started_at IS NULL AND kind = 'tool' AND "
        "(state IN ('pending','failed','cancelled') OR "
        "(state = 'succeeded' AND output_message_id IS NOT NULL)) "
        "AND parent_step_id IS NOT NULL AND tool_call_id IS NOT NULL AND attempt_token IS NULL)",
        name="step_attempt_state",
    ),
    sa.ForeignKeyConstraint(
        ["run_id", "tenant_id", "user_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id"],
    ),
    sa.ForeignKeyConstraint(
        ["parent_step_id", "run_id", "tenant_id", "user_id"],
        ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
    ),
)
sa.Index(
    "steps_one_context_replacement",
    steps.c.parent_step_id,
    unique=True,
    postgresql_where=sa.and_(steps.c.kind == "model", steps.c.parent_step_id.is_not(None)),
)
run_events = sa.Table(
    "run_events",
    metadata,
    sa.Column("run_id", sa.Text, primary_key=True),
    sa.Column("seq", sa.BigInteger, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("payload", JSONB, nullable=False),
    sa.CheckConstraint("seq > 0", name="event_seq"),
    sa.ForeignKeyConstraint(
        ["run_id", "tenant_id", "user_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id"],
    ),
)
idempotency_keys = sa.Table(
    "idempotency_keys",
    metadata,
    sa.Column("tenant_id", sa.Text, primary_key=True),
    sa.Column("user_id", sa.Text, primary_key=True),
    sa.Column("key", sa.Text, primary_key=True),
    sa.Column("request_fingerprint", sa.Text, nullable=False),
    sa.Column("run_id", sa.Text, nullable=False),
    sa.ForeignKeyConstraint(
        ["run_id", "tenant_id", "user_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id"],
    ),
)
sa.Index("runs_state_idx", runs.c.state, runs.c.created_at)
sa.Index(
    "runs_queued_conversation_idx",
    runs.c.conversation_id,
    runs.c.created_at,
    runs.c.id,
    postgresql_where=runs.c.state == "queued",
)
sa.Index(
    "runs_running_lease_idx",
    runs.c.lease_until,
    runs.c.id,
    postgresql_include=["conversation_id"],
    postgresql_where=runs.c.state == "running",
)


def appendable_chat():
    return sa.and_(
        runs.c.trigger == "message",
        runs.c.state.in_(("queued", "running")),
        runs.c.cancel_requested_at.is_(None),
    )


sa.Index(
    "messages_history_key",
    messages.c.history_seq,
    unique=True,
    postgresql_where=messages.c.history_seq.is_not(None),
)
sa.Index("messages_conversation_history_idx", messages.c.conversation_id, messages.c.history_seq)
sa.Index(
    "messages_submission_key",
    messages.c.tenant_id,
    messages.c.user_id,
    messages.c.idempotency_key,
    unique=True,
    postgresql_where=messages.c.idempotency_key.is_not(None),
)
sa.Index(
    "runs_one_running_per_conversation",
    runs.c.conversation_id,
    unique=True,
    postgresql_where=runs.c.state == "running",
)
sa.Index("messages_conversation_idx", messages.c.conversation_id, messages.c.position)
sa.Index("steps_run_idx", steps.c.run_id, steps.c.position)
sa.Index(
    "steps_recovery_tool_call",
    steps.c.run_id,
    steps.c.tool_call_id,
    unique=True,
    postgresql_where=steps.c.kind == "tool",
)

execution_parts = sa.Table(
    "execution_parts",
    metadata,
    sa.Column("run_id", sa.Text, primary_key=True),
    sa.Column("digest", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("body", sa.Text, nullable=False),
    sa.ForeignKeyConstraint(
        ["run_id", "tenant_id", "user_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id"],
        ondelete="CASCADE",
    ),
)

files = sa.Table(
    "files",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("name", sa.Text, nullable=False),
    sa.Column("media_type", sa.Text, nullable=False),
    sa.Column("size_bytes", sa.BigInteger, nullable=False),
    sa.Column("upload_attempt", sa.Text, unique=True),
    sa.Column("upload_deadline", sa.DateTime(timezone=True)),
    sa.Column("state", sa.Text, nullable=False),
    sa.Column("kind", sa.Text, nullable=False),
    sa.Column("upload_key", sa.Text),
    sa.Column("sha256", sa.Text),
    sa.Column("artifact_sha256", sa.Text),
    sa.Column("run_id", sa.Text),
    sa.Column("step_id", sa.Text),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.UniqueConstraint("id", "tenant_id", "user_id"),
    sa.UniqueConstraint("id", "tenant_id", name="files_id_tenant_key"),
    sa.UniqueConstraint("tenant_id", "user_id", "upload_key"),
    sa.CheckConstraint(
        "(kind = 'upload' AND artifact_sha256 IS NULL "
        "AND sha256 ~ '^[0-9a-f]{64}$' AND "
        "((upload_attempt IS NULL AND upload_deadline IS NULL) OR "
        "(state = 'uploading' AND upload_attempt IS NOT NULL AND upload_deadline IS NOT NULL))) "
        "OR (kind = 'artifact' AND artifact_sha256 IS NOT NULL "
        "AND artifact_sha256 ~ '^[0-9a-f]{64}$' "
        "AND upload_attempt IS NULL AND upload_deadline IS NULL)",
        name="file_storage",
    ),
    sa.CheckConstraint("size_bytes > 0", name="file_size"),
    sa.CheckConstraint(
        "(kind = 'upload' AND state IN ('uploading','ready') "
        "AND upload_key IS NOT NULL AND sha256 IS NOT NULL AND run_id IS NULL AND step_id IS NULL) "
        "OR (kind = 'artifact' "
        "AND upload_key IS NULL AND sha256 IS NULL "
        "AND ((state IN ('staged','ready') AND run_id IS NOT NULL AND step_id IS NOT NULL) "
        "OR (state = 'deleted' AND run_id IS NULL AND step_id IS NULL)))",
        name="file_origin",
    ),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
    ),
    sa.ForeignKeyConstraint(
        ["step_id", "run_id", "tenant_id", "user_id"],
        ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
    ),
)
sa.Index(
    "files_upload_due",
    files.c.upload_deadline,
    files.c.id,
    postgresql_where=files.c.state == "uploading",
)
sa.Index("files_run_idx", files.c.run_id)

workspace_quotas = sa.Table(
    "workspace_quotas",
    metadata,
    sa.Column("tenant_id", sa.Text, primary_key=True),
    sa.Column("user_id", sa.Text, primary_key=True),
    sa.Column("quota_bytes", sa.BigInteger, nullable=False),
    sa.Column("allocated_bytes", sa.BigInteger, nullable=False, server_default="0"),
    sa.CheckConstraint("quota_bytes >= 0 AND allocated_bytes >= 0", name="quota_nonnegative"),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
    ),
)

file_objects = sa.Table(
    "file_objects",
    metadata,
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
    sa.CheckConstraint("state IN ('writing','available','active','cleanup')", name="object_state"),
)
sa.Index("objects_file_idx", file_objects.c.file_id)
sa.Index(
    "objects_active_idx",
    file_objects.c.file_id,
    unique=True,
    postgresql_where=file_objects.c.state == "active",
)
sa.Index(
    "objects_cleanup_idx",
    file_objects.c.cleanup_after,
    file_objects.c.id,
    postgresql_where=file_objects.c.state == "cleanup",
)

file_read_grants = sa.Table(
    "file_read_grants",
    metadata,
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
sa.Index(
    "file_read_grants_tenant_key",
    file_read_grants.c.file_id,
    unique=True,
    postgresql_where=file_read_grants.c.kind == "tenant",
)
sa.Index(
    "file_read_grants_member_key",
    file_read_grants.c.file_id,
    file_read_grants.c.recipient_user_id,
    unique=True,
    postgresql_where=file_read_grants.c.kind == "member",
)
sa.Index(
    "files_recovery_report_step",
    files.c.step_id,
    unique=True,
    postgresql_where=files.c.artifact_sha256.is_not(None),
)


def _file_refs(name, parent):
    parent_id = f"{parent.name[:-1]}_id"
    return sa.Table(
        name,
        metadata,
        sa.Column(parent_id, sa.Text, primary_key=True),
        sa.Column("file_id", sa.Text, primary_key=True),
        sa.Column("tenant_id", sa.Text, nullable=False),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("conversation_id", sa.Text, nullable=False),
        sa.ForeignKeyConstraint(
            [parent_id, "tenant_id", "user_id", "conversation_id"],
            [f"{parent.name}.{col}" for col in ("id", "tenant_id", "user_id", "conversation_id")],
        ),
        sa.ForeignKeyConstraint(
            ["file_id", "tenant_id"], ["files.id", "files.tenant_id"], name=f"{name}_file_tenant_fk"
        ),
    )


message_files = _file_refs("message_files", messages)
run_files = _file_refs("run_files", runs)
sa.Index("message_files_conversation_idx", message_files.c.conversation_id)

tasks = sa.Table(
    "tasks",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("conversation_id", sa.Text, nullable=False),
    sa.Column("instruction", sa.Text, nullable=False),
    sa.Column("title", sa.Text),
    sa.Column("attachment_ids", JSONB),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.UniqueConstraint("id", "tenant_id", "user_id", "conversation_id"),
    sa.ForeignKeyConstraint(
        ["conversation_id", "tenant_id", "user_id"],
        ["conversations.id", "conversations.tenant_id", "conversations.user_id"],
    ),
)
task_files = _file_refs("task_files", tasks)
schedule_scan_cursor = sa.Table(
    "schedule_scan_cursor",
    metadata,
    sa.Column("singleton", sa.Boolean, primary_key=True),
    sa.Column("after_time", sa.DateTime(timezone=True)),
    sa.Column("after_id", sa.Text),
    sa.CheckConstraint("singleton AND (after_time IS NULL) = (after_id IS NULL)"),
)

schedules = sa.Table(
    "schedules",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("task_id", sa.Text, unique=True, nullable=False),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("conversation_id", sa.Text, nullable=False),
    sa.Column("weekday", sa.Integer, nullable=False),
    sa.Column("local_time", sa.Text, nullable=False),
    sa.Column("timezone", sa.Text, nullable=False),
    sa.Column("enabled", sa.Boolean, nullable=False),
    sa.Column("next_run_at", sa.DateTime(timezone=True)),
    sa.Column("disabled_reason", sa.Text),
    sa.Column("request_key", sa.Text, nullable=False),
    sa.Column("request_fingerprint", sa.Text, nullable=False),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.UniqueConstraint("tenant_id", "user_id", "request_key"),
    sa.UniqueConstraint("id", "task_id", "tenant_id", "user_id", "conversation_id"),
    sa.CheckConstraint("weekday BETWEEN 1 AND 7", name="schedule_weekday"),
    sa.CheckConstraint("enabled = (next_run_at IS NOT NULL)", name="schedule_due"),
    sa.ForeignKeyConstraint(
        ["task_id", "tenant_id", "user_id", "conversation_id"],
        ["tasks.id", "tasks.tenant_id", "tasks.user_id", "tasks.conversation_id"],
    ),
)
sa.Index("schedules_due_idx", schedules.c.enabled, schedules.c.next_run_at)
runs.append_constraint(
    sa.ForeignKeyConstraint(
        ["active_schedule_id", "task_id", "tenant_id", "user_id", "conversation_id"],
        [
            "schedules.id",
            "schedules.task_id",
            "schedules.tenant_id",
            "schedules.user_id",
            "schedules.conversation_id",
        ],
        name="runs_schedule_fk",
    )
)
deleted_schedule_keys = sa.Table(
    "deleted_schedule_keys",
    metadata,
    sa.Column("tenant_id", sa.Text, primary_key=True),
    sa.Column("user_id", sa.Text, primary_key=True),
    sa.Column("request_key", sa.Text, primary_key=True),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
    ),
)

task_proposals = sa.Table(
    "task_proposals",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("source_conversation_id", sa.Text),
    sa.Column("source_run_id", sa.Text),
    sa.Column("source_step_id", sa.Text),
    sa.Column("tool_call_id", sa.Text),
    sa.Column("request_key", sa.Text),
    sa.Column("request_fingerprint", sa.Text, nullable=False),
    sa.Column("parameters", JSONB, nullable=False),
    sa.Column("revision", sa.Integer, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("result", JSONB),
    sa.Column("created_at", sa.Text, nullable=False),
    sa.UniqueConstraint("tenant_id", "user_id", "request_key"),
    sa.UniqueConstraint("source_run_id", "tool_call_id"),
    sa.CheckConstraint("revision > 0", name="task_proposal_revision"),
    sa.CheckConstraint("status IN ('pending','confirmed','rejected')", name="task_proposal_status"),
    sa.CheckConstraint(
        "(status = 'confirmed') = (result IS NOT NULL)", name="task_proposal_result"
    ),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
    ),
    sa.ForeignKeyConstraint(
        ["source_run_id", "tenant_id", "user_id", "source_conversation_id"],
        ["runs.id", "runs.tenant_id", "runs.user_id", "runs.conversation_id"],
    ),
    sa.ForeignKeyConstraint(
        ["source_step_id", "source_run_id", "tenant_id", "user_id"],
        ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
    ),
)
sa.Index(
    "task_proposals_owner_idx",
    task_proposals.c.tenant_id,
    task_proposals.c.user_id,
    task_proposals.c.source_conversation_id,
    task_proposals.c.created_at,
)

task_run_requests = sa.Table(
    "task_run_requests",
    metadata,
    sa.Column("tenant_id", sa.Text, primary_key=True),
    sa.Column("user_id", sa.Text, primary_key=True),
    sa.Column("operation", sa.Text, primary_key=True),
    sa.Column("key", sa.Text, primary_key=True),
    sa.Column("request_fingerprint", sa.Text, nullable=False),
    sa.Column("run_id", sa.Text, nullable=False),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
    ),
)
sa.Index("runs_task_history_idx", runs.c.task_id, runs.c.created_at)


authorization_audit = sa.Table(
    "authorization_audit",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        server_default=sa.text("clock_timestamp()"),
        nullable=False,
    ),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("action", sa.Text, nullable=False),
    sa.Column("resource_type", sa.Text, nullable=False),
    sa.Column("resource_id", sa.Text, nullable=False),
    sa.Column("result", sa.Text, nullable=False),
    sa.Column("reason", sa.Text),
    sa.Column("owner_user_id", sa.Text),
    sa.Column("target_user_id", sa.Text),
    sa.Column("source_message_id", sa.Text),
    sa.Column("change_id", sa.Text),
    sa.Column("member_grant_id", sa.Text),
    sa.Column("tenant_grant_id", sa.Text),
    sa.Column("request_id", sa.Text),
    sa.Column("run_id", sa.Text),
    sa.Column("step_id", sa.Text),
    sa.Column("attempt", sa.Integer),
    sa.Column("schedule_id", sa.Text),
    sa.Column("event_seq", sa.BigInteger),
    sa.Column("decision_id", sa.Text),
    sa.CheckConstraint(
        "(action IN ('grant','revoke') AND resource_type = 'file' AND request_id IS NOT NULL "
        "AND change_id IS NOT NULL AND result = 'changed' AND owner_user_id IS NOT NULL "
        "AND ((reason = 'member' AND target_user_id IS NOT NULL) "
        "OR (reason = 'tenant' AND target_user_id IS NULL)) AND reason IS NOT NULL) "
        "OR (action = 'invite_accept' AND resource_type = 'membership' "
        "AND request_id IS NOT NULL AND change_id IS NOT NULL AND result = 'changed' "
        "AND target_user_id IS NOT NULL AND reason IS NOT NULL) "
        "OR (action = 'member_activate' AND resource_type = 'membership' "
        "AND request_id IS NOT NULL AND result = 'changed' AND target_user_id IS NOT NULL "
        "AND reason IS NOT NULL) "
        "OR (action IN ('download','document_read') AND resource_type = 'file' "
        "AND ((action = 'download' AND request_id IS NOT NULL) OR "
        "(action = 'document_read' AND run_id IS NOT NULL AND step_id IS NOT NULL "
        "AND attempt >= 1 AND attempt IS NOT NULL)) "
        "AND ((result = 'denied' AND reason IS NOT NULL) OR "
        "(result = 'allowed' AND owner_user_id IS NOT NULL AND owner_user_id <> user_id "
        "AND (member_grant_id IS NOT NULL OR tenant_grant_id IS NOT NULL)))) "
        "OR (action = 'document_unreadable' AND resource_type = 'file' AND result = 'returned' "
        "AND run_id IS NOT NULL AND step_id IS NOT NULL "
        "AND event_seq IS NOT NULL AND reason IS NOT NULL) "
        "OR (action = 'context_redacted' AND resource_type = 'file' AND result = 'replaced' "
        "AND run_id IS NOT NULL AND step_id IS NOT NULL "
        "AND event_seq IS NOT NULL AND reason IS NOT NULL) "
        "OR (action = 'schedule_disabled' AND resource_type IN ('schedule','file') "
        "AND result = 'disabled' AND schedule_id IS NOT NULL AND reason IS NOT NULL) "
        "OR (action = 'run_denied' AND resource_type = 'run' AND result = 'failed' "
        "AND run_id IS NOT NULL AND event_seq IS NOT NULL AND reason IS NOT NULL)",
        name="authorization_audit_fields",
    ),
    sa.CheckConstraint(
        "event_seq IS NULL OR (event_seq > 0 AND run_id IS NOT NULL)",
        name="authorization_audit_event_ref",
    ),
)
for name, keys in (
    ("authorization_audit_time_idx", ("created_at",)),
    ("authorization_audit_run_idx", ("run_id", "created_at")),
    (
        "authorization_audit_resource_idx",
        ("tenant_id", "resource_type", "resource_id", "created_at"),
    ),
    ("authorization_audit_schedule_idx", ("schedule_id", "created_at")),
):
    sa.Index(name, *(authorization_audit.c[key] for key in keys))


memory_entries = sa.Table(
    "memory_entries",
    metadata,
    sa.Column("id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("kind", sa.Text, nullable=False),
    sa.Column("content", sa.Text, nullable=False),
    sa.Column("revision", sa.Integer, nullable=False, server_default="1"),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.text("clock_timestamp()"),
    ),
    sa.Column(
        "updated_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.text("clock_timestamp()"),
    ),
    sa.CheckConstraint("kind IN ('user','memory')", name="memory_entry_kind"),
    sa.CheckConstraint("revision > 0 AND content <> ''", name="memory_entry_value"),
    sa.ForeignKeyConstraint(
        ["tenant_id", "user_id"], ["memberships.tenant_id", "memberships.user_id"]
    ),
)

conversation_memory = sa.Table(
    "conversation_memory",
    metadata,
    sa.Column("conversation_id", sa.Text, primary_key=True),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("user_text", sa.Text, nullable=False),
    sa.Column("memory_text", sa.Text, nullable=False),
    sa.Column("versions", JSONB, nullable=False),
    sa.Column(
        "updated_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.text("clock_timestamp()"),
    ),
    sa.ForeignKeyConstraint(
        ["conversation_id", "tenant_id", "user_id"],
        ["conversations.id", "conversations.tenant_id", "conversations.user_id"],
        ondelete="CASCADE",
    ),
)

memory_receipts = sa.Table(
    "memory_receipts",
    metadata,
    sa.Column("step_id", sa.Text, primary_key=True),
    sa.Column("run_id", sa.Text, nullable=False),
    sa.Column("tenant_id", sa.Text, nullable=False),
    sa.Column("user_id", sa.Text, nullable=False),
    sa.Column("operation", sa.Text, nullable=False),
    sa.Column("fingerprint", sa.Text, nullable=False),
    sa.Column("result", JSONB, nullable=False),
    sa.Column("versions", JSONB, nullable=False),
    sa.CheckConstraint(
        "operation IN ('add','list','update','remove')", name="memory_receipt_operation"
    ),
    sa.ForeignKeyConstraint(
        ["step_id", "run_id", "tenant_id", "user_id"],
        ["steps.id", "steps.run_id", "steps.tenant_id", "steps.user_id"],
        ondelete="CASCADE",
    ),
)
sa.Index(
    "memory_entries_scope_idx",
    memory_entries.c.tenant_id,
    memory_entries.c.user_id,
    memory_entries.c.kind,
    memory_entries.c.created_at,
    memory_entries.c.id,
)
sa.Index("memory_receipts_run_idx", memory_receipts.c.run_id)


def _asyncpg_url(database_url: str, schema: str):
    if not database_url:
        raise ValueError("DATABASE_URL is required")
    url = sa.make_url(database_url)
    if url.drivername in {"postgres", "postgresql"}:
        url = url.set(drivername="postgresql+asyncpg")
    if url.drivername != "postgresql+asyncpg":
        raise ValueError("DATABASE_URL must use PostgreSQL with asyncpg")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", schema):
        raise ValueError("Invalid database schema name")
    return url


def database_engine(
    database_url: str, schema: str = "public", *, quota_bytes: int = DEFAULT_FILE_QUOTA_BYTES
):
    url = _asyncpg_url(database_url, schema)
    return create_async_engine(
        url,
        pool_pre_ping=True,
        hide_parameters=True,
        pool_size=5,
        max_overflow=5,
        pool_timeout=10,
        connect_args={
            "timeout": 10,
            "command_timeout": 10,
            # The membership INSERT trigger snapshots the configured limit once per owner.
            "server_settings": {"search_path": schema, "chatrun.quota_bytes": str(quota_bytes)},
        },
    )


def scheduler_lock_engine(database_url: str, schema: str = "public", *, timeout: float = 10):
    """Dedicated NullPool AUTOCOMMIT engine for session-scoped scheduler advisory locks."""
    url = _asyncpg_url(database_url, schema)
    return create_async_engine(
        url,
        poolclass=sa.pool.NullPool,
        isolation_level="AUTOCOMMIT",
        hide_parameters=True,
        connect_args={
            "timeout": timeout,
            "command_timeout": timeout,
            "server_settings": {"search_path": schema},
        },
    )
