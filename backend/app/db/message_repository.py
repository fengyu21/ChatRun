"""Message submission, listing, chat input batching, and interrupted partial persistence."""

import hashlib

import sqlalchemy as sa

from app.auth import AuthContext
from app.contracts import TERMINAL_STATES, ExecutionError
from app.db import file_repository as attachments_db
from app.db.chat_history import ChatInputsChanged, next_history_seq
from app.db.primitives import (
    IdempotencyConflict,
    encode,
    new_id,
    run_origin,
    sql_constraint,
    timestamp,
)
from app.db.run_lease import MEMBERSHIP_INACTIVE
from app.db.schema import (
    appendable_chat,
    message_files,
    messages,
    run_events,
    run_files,
    runs,
    steps,
)


async def _reply_parts(db, run_ids):
    if not run_ids:
        return {}
    # IDs came from the scoped page. Keep private tool payloads out of this projection.
    query = (
        sa.select(
            messages.c.run_id,
            messages.c.id,
            messages.c.role,
            messages.c.content,
            steps.c.id.label("step_id"),
            steps.c.tool_name,
        )
        .join(steps, steps.c.id == messages.c.source_step_id)
        .where(messages.c.run_id.in_(run_ids), messages.c.history_seq.is_not(None))
        .order_by(messages.c.history_seq)
    )
    result = {run_id: [] for run_id in run_ids}
    for row in await db.execute(query):
        if row.role == "tool":
            result[row.run_id].append(
                dict(type="tool", message_id=row.id, step_id=row.step_id, name=row.tool_name)
            )
        elif row.content:
            result[row.run_id].append(dict(type="text", message_id=row.id, content=row.content))
    return result


class MessageRepositoryMixin:
    async def list_messages(self, auth, conversation_id, *, limit=None, after=None):
        scope = sa.and_(
            messages.c.conversation_id == conversation_id,
            self._scope(messages, auth),
            sa.or_(messages.c.role == "user", messages.c.published),
        )
        ordering = self.message_order()
        async with self.engine.connect() as db:
            await self._conversation(db, auth, conversation_id)
            query = (
                sa.select(
                    messages,
                    runs.c.trigger,
                    runs.c.task_id,
                    runs.c.schedule_id,
                    runs.c.scheduled_for,
                    runs.c.task_snapshot,
                    runs.c.state.label("run_state"),
                )
                .join(runs, runs.c.id == messages.c.run_id)
                .where(scope)
                .order_by(*ordering)
            )
            if after is not None:
                ranked = (
                    sa.select(
                        messages.c.id,
                        sa.func.row_number()
                        .over(
                            order_by=ordering,
                        )
                        .label("ordinal"),
                    )
                    .join(runs, runs.c.id == messages.c.run_id)
                    .where(scope)
                    .cte()
                )
                cursor = sa.select(ranked.c.ordinal).where(ranked.c.id == after).scalar_subquery()
                query = query.join(ranked, ranked.c.id == messages.c.id).where(
                    ranked.c.ordinal > cursor
                )
            if limit is not None:
                query = query.limit(limit)
            rows = (await db.execute(query)).mappings().all()
            parts = await _reply_parts(db, [row["run_id"] for row in rows if row["published"]])
            refs = await attachments_db.message_attachments(
                db, auth, conversation_id, [row["id"] for row in rows]
            )
            products = await attachments_db.artifacts(db, auth, [m["run_id"] for m in rows])
        attachments = {}
        for message_id, file_id in refs:
            attachments.setdefault(message_id, []).append(file_id)
        result = []
        for row in rows:
            message = {
                name: row[name]
                for name in (
                    "id",
                    "tenant_id",
                    "conversation_id",
                    "run_id",
                    "role",
                    "content",
                    "created_at",
                )
            }
            message["interrupted"] = row["interrupted"]
            if row["published"]:
                fragments = parts[row["run_id"]]
                message.update(
                    published=True,
                    parts=fragments,
                    content="".join(
                        part["content"] for part in fragments if part["type"] == "text"
                    ),
                )
            if row["role"] == "user":
                message["input_state"] = (
                    "consumed"
                    if row["consumed_step_id"]
                    else "unexecuted"
                    if row["run_state"] in TERMINAL_STATES
                    else "pending"
                )
            message.update(run_origin(row))
            if row["task_snapshot"] is not None:
                message["task_snapshot"] = row["task_snapshot"]
            if message["id"] in attachments:
                message["attachment_ids"] = attachments[message["id"]]
            if row["submitted_attachment_ids"] is not None:
                missing = set(row["submitted_attachment_ids"]) - set(
                    message.get("attachment_ids", ())
                )
                if missing:
                    message["unavailable_attachment_ids"] = sorted(missing)
            if message["role"] == "assistant" and message["run_id"] in products:
                message["artifacts"] = products[message["run_id"]]
            result.append(message)
        return result

    @staticmethod
    def message_order():
        return (
            sa.func.coalesce(messages.c.history_seq, runs.c.finalized_history_seq)
            .asc()
            .nulls_last(),
            messages.c.history_seq.is_(None),
            messages.c.position,
        )

    async def submit_message(self, auth, conversation_id, message, key, attachment_ids):
        explicit = sorted(set(attachment_ids))
        fingerprint = hashlib.sha256(
            encode(
                dict(
                    version=2,
                    conversation_id=conversation_id,
                    message=message,
                    attachment_ids=explicit,
                )
            ).encode()
        ).hexdigest()

        async def submit(db):
            owner = await self._conversation(db, auth, conversation_id, lock=True)
            await self.revalidate_chat_actor(db, auth)
            previous = (
                await db.execute(
                    sa.select(
                        messages.c.id,
                        messages.c.conversation_id,
                        messages.c.request_fingerprint,
                    ).where(self._scope(messages, auth), messages.c.idempotency_key == key)
                )
            ).first()
            if previous:
                if (
                    previous.conversation_id != conversation_id
                    or previous.request_fingerprint != fingerprint
                ):
                    raise IdempotencyConflict()
                return dict(message_id=previous.id, conversation_id=conversation_id)
            run_id = await db.scalar(
                sa.select(runs.c.id)
                .where(
                    appendable_chat(),
                    runs.c.conversation_id == conversation_id,
                )
                .with_for_update()
            )
            await attachments_db.lock_file_refs(db, auth, explicit)
            await attachments_db.resolve_files(db, auth, explicit, check_membership=False)
            message_id = new_id("msg")
            owner["conversation_id"] = conversation_id
            if run_id is None:
                run_id = new_id("run")
                await self.insert_queued_run(
                    db,
                    owner,
                    run_id,
                    "message",
                    fingerprint,
                    (),
                    input_message_id=message_id,
                )
            await db.execute(
                messages.insert().values(
                    id=message_id,
                    run_id=run_id,
                    conversation_id=conversation_id,
                    role="user",
                    tenant_id=auth.tenant_id,
                    user_id=auth.user_id,
                    created_at=timestamp(),
                    content=message,
                    idempotency_key=key,
                    request_fingerprint=fingerprint,
                    submitted_attachment_ids=explicit,
                )
            )
            await attachments_db.snapshot_files(db, owner, message_files, message_id, explicit)
            return dict(message_id=message_id, conversation_id=conversation_id)

        for conflict in range(3):
            try:
                return await self.run_retryable_transaction("submit_message", submit)
            except sa.exc.IntegrityError as exc:
                if conflict == 2 or sql_constraint(exc) not in {
                    "messages_submission_key",
                    "runs_one_appendable_chat",
                }:
                    raise

    async def resolve_messages(self, auth, conversation_id, keys):
        async with self.engine.connect() as connection:
            db = await connection.execution_options(isolation_level="REPEATABLE READ")
            async with db.begin():
                await self._conversation(db, auth, conversation_id)
                await self.revalidate_chat_actor(db, auth)
                found = dict(
                    (
                        await db.execute(
                            sa.select(
                                messages.c.idempotency_key,
                                messages.c.id,
                            ).where(
                                self._scope(messages, auth),
                                messages.c.conversation_id == conversation_id,
                                messages.c.idempotency_key.in_(keys),
                            )
                        )
                    ).all()
                )
        return [
            dict(key=key, state="submitted", message_id=found[key])
            if key in found
            else dict(key=key, state="missing")
            for key in keys
        ]

    @staticmethod
    def pending_chat_inputs(run_id):
        return (
            sa.select(messages)
            .where(
                messages.c.run_id == run_id,
                messages.c.role == "user",
                messages.c.consumed_step_id.is_(None),
            )
            .order_by(messages.c.position)
        )

    async def read_chat_inputs(self, db, run, *, limit=256):
        auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
        pending = [
            dict(row)
            for row in (
                await db.execute(
                    self.pending_chat_inputs(run["id"]).limit(limit),
                )
            ).mappings()
        ]
        refs = await attachments_db.pending_attachments(db, auth, pending)
        return [(message, refs[message["id"]]) for message in pending]

    async def prepare_chat_inputs(self, run):
        async with self.engine.connect() as connection:
            db = await connection.execution_options(isolation_level="REPEATABLE READ")
            async with db.begin():
                if not await self._execution_member_active(db, run):
                    raise ExecutionError(MEMBERSHIP_INACTIVE)
                pending = await self.read_chat_inputs(db, run)
                inherited = await attachments_db.inherited_chat_files(db, run)
                return pending, inherited

    async def consume_chat_inputs(self, db, run, step_id, expected, inherited, existing):
        if not await self._execution_member_active(db, run):
            raise ExecutionError(MEMBERSHIP_INACTIVE)
        selected = list(expected)
        locked_files = set(inherited).union(*expected.values())
        # 与撤权共用文件行。锁后用新语句读取权限，不持锁发送请求。
        auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
        await attachments_db.lock_file_refs(db, auth, locked_files | existing)
        actual = {
            message["id"]: {row["id"] for row in rows}
            for message, rows in await self.read_chat_inputs(db, run, limit=len(selected))
        }
        current = {row["id"] for row in await attachments_db.inherited_chat_files(db, run)}
        attached = await attachments_db.run_documents(db, run, check_membership=False)
        if (
            list(actual) != selected
            or actual != expected
            or current != inherited
            or {row["id"] for row in attached} != existing
        ):
            raise ChatInputsChanged()
        await attachments_db.snapshot_files(
            db, run, run_files, run["id"], sorted(locked_files), keep_existing=True
        )
        for message_id in selected:
            await db.execute(
                messages.update()
                .where(messages.c.id == message_id)
                .values(
                    consumed_step_id=step_id,
                    history_seq=await next_history_seq(db),
                )
            )
        if selected:
            await self._event(db, run["id"], "inputs.applied", {"message_ids": selected}, step_id)

    async def finish_chat_inputs(self, db, run, *, transfer):
        if run["trigger"] != "message" or not transfer:
            return None
        consumed = await db.scalar(
            sa.select(
                sa.exists().where(
                    messages.c.run_id == run["id"],
                    messages.c.consumed_step_id.is_not(None),
                )
            )
        )
        first = (await db.execute(self.pending_chat_inputs(run["id"]).limit(1))).mappings().first()
        if not consumed or first is None:
            return None
        followup = new_id("run")
        await self.insert_queued_run(
            db,
            run,
            followup,
            "message",
            first["request_fingerprint"],
            (),
            input_message_id=first["id"],
        )
        await db.execute(
            messages.update()
            .where(
                messages.c.run_id == run["id"],
                messages.c.role == "user",
                messages.c.consumed_step_id.is_(None),
            )
            .values(run_id=followup)
        )
        return followup

    async def _interrupted_message(self, db, run, now, prefix):
        # A saved final answer has a stable message but no history position yet.
        saved = await db.scalar(
            sa.select(messages.c.id)
            .join(steps, steps.c.output_message_id == messages.c.id)
            .where(
                messages.c.run_id == run["id"],
                messages.c.role == "assistant",
                messages.c.tool_calls.is_(None),
                messages.c.history_seq.is_(None),
                messages.c.content != "",
                steps.c.state == "running",
            )
        )
        if saved:
            await db.execute(
                messages.update()
                .where(messages.c.id == saved)
                .values(history_seq=await next_history_seq(db))
            )
        model_steps = (
            await db.execute(
                sa.select(
                    steps.c.id,
                    steps.c.state,
                    steps.c.attempt,
                    steps.c.attempt_token,
                )
                .where(
                    steps.c.run_id == run["id"],
                    steps.c.kind == "model",
                    ~sa.exists().where(messages.c.source_step_id == steps.c.id),
                )
                .order_by(steps.c.position)
            )
        ).all()
        deltas = {}
        for event in await db.scalars(
            sa.select(run_events.c.payload)
            .where(
                run_events.c.run_id == run["id"],
                run_events.c.payload["type"].astext == "message.delta",
            )
            .order_by(run_events.c.seq)
        ):
            deltas.setdefault(event["step_id"], []).append(event["data"]["text"])
        anchor = await db.scalar(
            sa.select(messages.c.id)
            .where(
                messages.c.run_id == run["id"],
                messages.c.role == "assistant",
                messages.c.history_seq.is_not(None),
                messages.c.content != "",
            )
            .order_by(messages.c.history_seq.desc())
            .limit(1)
        )
        for step in model_steps:
            durable = "".join(deltas.get(step.id, ()))
            if (
                prefix is not None
                and prefix.step_id == step.id
                and step.state == "running"
                and prefix.attempt == step.attempt
                and step.attempt_token == run["fencing_token"]
                and isinstance(prefix.text, str)
                and len(prefix.text)
                <= (run.get("execution_limits") or {}).get("max_output_chars", 8000)
                and prefix.text.startswith(durable)
            ):
                durable = prefix.text
            if durable:
                anchor = new_id("msg")
                await db.execute(
                    messages.insert().values(
                        id=anchor,
                        run_id=run["id"],
                        conversation_id=run["conversation_id"],
                        tenant_id=run["tenant_id"],
                        user_id=run["user_id"],
                        role="assistant",
                        source_step_id=step.id,
                        content=durable,
                        created_at=now,
                        history_seq=await next_history_seq(db),
                    )
                )
        if anchor:
            await db.execute(
                messages.update()
                .where(messages.c.id == anchor)
                .values(interrupted=True, published=True)
            )
        return anchor
