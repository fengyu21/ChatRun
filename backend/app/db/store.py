import asyncio
import hashlib
import json
import logging
import random
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from time import perf_counter
from uuid import uuid4
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, insert

from app.auth import (
    AuthContext,
    AuthenticationError,
    TenantChanged,
    active_member,
    can,
    live_login,
    subscription_active,
)
from app.contracts import TERMINAL_STATES, ExecutionError, ModelResponse, RunError, ToolResult
from app.db.authorization_audit import (
    WRITE_ERRORS,
    file_audit_id,
    log_access_write_error,
    write_event,
)
from app.db.chat_history import (
    ChatInputsChanged,
    ensure_chat_history,
    history_tip,
    next_history_seq,
)
from app.db.execution import frozen_run_limits, interrupted
from app.db.file_access import attachable_document, readable_file, shareable_pdf
from app.db.run_lease import (
    CANCEL_CHANNEL,
    EXECUTION_TIMEOUT,
    MEMBERSHIP_INACTIVE,
    LeaseLost,
    RunCancelled,
    RunDeadlineExceeded,
    RunLease,
    RunRecovery,
    active_run,
    database_now,
    execution_expired,
    execution_member_active,
    lock_expired_run,
    lock_next_conversation,
)
from app.db.schema import (
    SCHEMA_REVISION,
    appendable_chat,
    authorization_audit,
    context_checkpoints,
    conversations,
    database_engine,
    deleted_schedule_keys,
    file_cleanup,
    files,
    idempotency_keys,
    login_sessions,
    memberships,
    message_files,
    messages,
    run_events,
    run_files,
    runs,
    schedules,
    steps,
    task_files,
    task_proposals,
    tasks,
)
from app.redis_streams import CONTROL_EVENTS, WAKE_QUEUE, Wake
from app.run_publisher import active_publisher
from app.stream_protocol import WorkerEvent

logger = logging.getLogger(__name__)
FILE_SUMMARY_FIELDS = ("id", "name", "media_type", "size_bytes", "kind", "run_id")


class ResourceNotFound(Exception):
    pass


class AttachmentUnavailable(ResourceNotFound):
    def __init__(self, file_ids=()):
        super().__init__()
        self.file_ids = tuple(sorted(file_ids))


class IdempotencyConflict(Exception):
    def __init__(self, detail="Idempotency-Key already used with different request content"):
        super().__init__(detail)


class ConversationHasActiveRuns(Exception):
    pass


def sql_constraint(exc):
    return getattr(exc.orig.__cause__, "constraint_name", None)


def timestamp() -> str:
    return iso_utc(datetime.now(UTC))


def iso_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


def encode(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def file_summary(row):
    return {key: row.get(key) for key in FILE_SUMMARY_FIELDS}


def public_error(error):
    if error and error["code"] in {"worker_lease_expired", "worker_shutdown"}:
        return error | {"code": "worker_interrupted"}
    return error


def run_origin(row):
    if row["task_id"] is None:
        return {}
    origin = dict(trigger=row["trigger"], task_id=row["task_id"])
    if row["schedule_id"] is not None:
        origin.update(schedule_id=row["schedule_id"], scheduled_for=iso_utc(row["scheduled_for"]))
    if row.get("rerun_of_run_id") is not None:
        origin["rerun_of_run_id"] = row["rerun_of_run_id"]
    return origin


class Store:
    def __init__(self, database_url: str, schema: str = "public", *, execution_settings=None):
        self.engine = database_engine(database_url, schema)
        self.workspace = None
        self.streams = None
        self.execution_settings = execution_settings

    async def check_schema(self) -> None:
        async with self.transaction() as db:
            exists = await db.scalar(sa.text("SELECT to_regclass('alembic_version')"))
            if not exists:
                raise RuntimeError("Database schema is missing; run alembic upgrade head")
            revisions = (
                (await db.execute(sa.text("SELECT version_num FROM alembic_version")))
                .scalars()
                .all()
            )
            if revisions != [SCHEMA_REVISION]:
                raise RuntimeError("Database schema version mismatch; run alembic upgrade head")
            await ensure_chat_history(db)

    async def close(self) -> None:
        await self.engine.dispose()

    @asynccontextmanager
    async def transaction(self):
        streams = self.streams
        notices = {} if streams is not None else None
        publisher = active_publisher.get()
        display = []
        async with self.engine.begin() as db:
            if notices is not None:
                db.info["stream_notices"] = notices
            if publisher is not None and publisher.open:
                db.info["run_display"] = publisher.lease, display
            try:
                yield db
            finally:
                db.info.pop("stream_notices", None)
                db.info.pop("run_display", None)
        if notices:
            streams.committed(notices.values())
        if publisher is not None:
            if notices and (publisher.lease.run_id, "run.finished") in notices:
                publisher.terminal_committed()
            else:
                try:
                    for event in display:
                        await publisher.offer(event)
                except Exception:
                    # A presentation failure after COMMIT must never retry the transaction.
                    publisher.degrade()

    async def run_retryable_transaction(self, name, operation):
        started = perf_counter()
        for retry in range(3):
            try:
                async with self.transaction() as db:
                    result = await operation(db)
                if retry:
                    logger.info(
                        "Transaction retry completed name=%s retries=%d elapsed=%.3f",
                        name,
                        retry,
                        perf_counter() - started,
                    )
                return result
            except sa.exc.DBAPIError as exc:
                state = getattr(exc.orig, "sqlstate", None)
                if state not in {"40P01", "40001"} or retry == 2:
                    if retry:
                        logger.warning(
                            "Transaction retry failed name=%s retries=%d elapsed=%.3f",
                            name,
                            retry,
                            perf_counter() - started,
                        )
                    raise
                delay = random.uniform(0.01, 0.04) * (retry + 1)
                logger.info("Transaction retry name=%s sqlstate=%s delay=%.3f", name, state, delay)
                await asyncio.sleep(delay)

    async def resolve_auth(self, candidate: AuthContext) -> AuthContext:
        async with self.engine.connect() as db:
            tenant_ids = (
                (
                    await db.execute(
                        sa.select(memberships.c.tenant_id).where(
                            memberships.c.user_id == candidate.user_id,
                            memberships.c.status == "active",
                        )
                    )
                )
                .scalars()
                .all()
            )
        resolved = AuthContext(candidate.user_id, candidate.tenant_id, tuple(tenant_ids))
        resolved.require_membership()
        return resolved

    @staticmethod
    async def _active_membership(db, auth, *, lock=False):
        auth.require_membership()
        if lock and auth.login_digest is not None:
            session = (
                await db.execute(
                    sa.select(
                        login_sessions.c.tenant_id,
                        login_sessions.c.tenant_revision,
                    )
                    .where(login_sessions.c.token_digest == auth.login_digest, live_login())
                    .with_for_update()
                )
            ).one_or_none()
            if session is None:
                raise AuthenticationError()
            if session != (auth.tenant_id, auth.tenant_revision):
                raise TenantChanged()
        query = sa.select(memberships.c.status).where(
            memberships.c.tenant_id == auth.tenant_id,
            memberships.c.user_id == auth.user_id,
        )
        if lock:
            query = query.with_for_update()
        if await db.scalar(query) != "active":
            raise AuthenticationError("Identity does not have an active membership")

    @staticmethod
    async def revalidate_chat_actor(db, auth):
        auth.require_membership()
        member = sa.exists().where(active_member(auth.tenant_id, auth.user_id))
        if auth.login_digest is None:
            if not await db.scalar(sa.select(member)):
                raise AuthenticationError()
            return
        session = (
            await db.execute(
                sa.select(
                    login_sessions.c.tenant_id, login_sessions.c.tenant_revision, member
                ).where(
                    login_sessions.c.token_digest == auth.login_digest,
                    login_sessions.c.user_id == auth.user_id,
                    live_login(),
                )
            )
        ).one_or_none()
        if session is None:
            raise AuthenticationError()
        if session[:2] != (auth.tenant_id, auth.tenant_revision):
            raise TenantChanged()
        if not session[2]:
            raise AuthenticationError()

    @staticmethod
    async def lock_membership_key(db, auth):
        # 文件产物和草稿插入会锁住外键指向的成员行，保持成员行先于 Run 行。
        await db.scalar(
            sa.select(memberships.c.user_id)
            .where(memberships.c.tenant_id == auth.tenant_id, memberships.c.user_id == auth.user_id)
            .with_for_update(read=True, key_share=True)
        )

    @staticmethod
    def _scope(table, auth):
        auth.require_membership()
        return sa.and_(table.c.tenant_id == auth.tenant_id, table.c.user_id == auth.user_id)

    @staticmethod
    def _resource(row, auth=None):
        if row is None or (auth is not None and not can(auth, row)):
            raise ResourceNotFound()
        return dict(row)

    async def _conversation(self, db, auth, conversation_id, *, lock=False):
        query = sa.select(conversations).where(
            conversations.c.id == conversation_id, self._scope(conversations, auth)
        )
        if lock:
            query = query.with_for_update()
        return self._resource((await db.execute(query)).mappings().first(), auth)

    async def create_conversation(self, auth: AuthContext) -> dict:
        async with self.transaction() as db:
            await self._active_membership(db, auth, lock=True)
            return await self.insert_conversation(db, auth)

    @staticmethod
    async def insert_conversation(db, auth):
        result = dict(
            id=new_id("conv"),
            tenant_id=auth.tenant_id,
            user_id=auth.user_id,
            created_at=timestamp(),
        )
        await db.execute(conversations.insert().values(**result))
        return result

    async def get_conversation(self, auth, conversation_id):
        async with self.engine.connect() as db:
            return await self._conversation(db, auth, conversation_id)

    @staticmethod
    async def record_deleted_schedule_keys(db, where):
        columns = ["tenant_id", "user_id", "request_key"]
        keys = sa.select(*(schedules.c[name] for name in columns)).where(where)
        await db.execute(
            insert(deleted_schedule_keys).from_select(columns, keys).on_conflict_do_nothing()
        )

    async def delete_conversation(self, auth, conversation_id):
        def in_conversation(table):
            return sa.and_(self._scope(table, auth), table.c.conversation_id == conversation_id)

        async with self.transaction() as db:
            await self._active_membership(db, auth, lock=True)
            await self._conversation(db, auth, conversation_id, lock=True)
            active = await db.scalar(
                sa.select(runs.c.id)
                .where(
                    in_conversation(runs),
                    runs.c.state.in_(("queued", "running")),
                )
                .limit(1)
            )
            if active is not None:
                raise ConversationHasActiveRuns()

            source = sa.and_(
                self._scope(task_proposals, auth),
                task_proposals.c.source_conversation_id == conversation_id,
            )
            await db.execute(
                task_proposals.delete().where(source, task_proposals.c.status != "confirmed")
            )
            await db.execute(
                task_proposals.update()
                .where(source)
                .values(
                    source_conversation_id=None,
                    source_run_id=None,
                    source_step_id=None,
                    tool_call_id=None,
                )
            )
            run_ids = sa.select(runs.c.id).where(in_conversation(runs))
            source_files = sa.and_(self._scope(files, auth), files.c.run_id.in_(run_ids))
            report_ids = sa.select(files.c.id).where(source_files)
            for refs in (message_files, run_files, task_files):
                # 本会话的引用及其他会话对本会话报告的引用都随删除解除。
                await db.execute(
                    refs.delete().where(
                        self._scope(refs, auth),
                        sa.or_(
                            refs.c.conversation_id == conversation_id,
                            refs.c.file_id.in_(report_ids),
                        ),
                    )
                )
            deleted = await db.execute(
                files.delete()
                .where(source_files)
                .returning(
                    *(files.c[name] for name in file_cleanup.c.keys()),
                )
            )
            cleanup = [dict(row) for row in deleted.mappings()]
            if cleanup:
                await db.execute(file_cleanup.insert(), cleanup)
            await db.execute(messages.delete().where(in_conversation(messages)))
            for child in (run_events, idempotency_keys, steps):
                await db.execute(
                    child.delete().where(self._scope(child, auth), child.c.run_id.in_(run_ids))
                )
            # 输入消息与 Run 的相互引用在事务结束时统一校验。
            for table in (context_checkpoints, runs):
                await db.execute(table.delete().where(in_conversation(table)))
            await self.record_deleted_schedule_keys(db, in_conversation(schedules))
            for table in (schedules, tasks):
                await db.execute(table.delete().where(in_conversation(table)))
            await db.execute(
                conversations.delete().where(
                    self._scope(conversations, auth),
                    conversations.c.id == conversation_id,
                )
            )
        return [row["storage_key"] for row in cleanup]

    async def list_conversations(self, auth):
        own_messages = sa.and_(
            messages.c.conversation_id == conversations.c.id, self._scope(messages, auth)
        )
        first_user_message = (
            sa.select(messages.c.content)
            .where(own_messages, messages.c.role == "user")
            .order_by(messages.c.position)
            .limit(1)
            .scalar_subquery()
        )
        task_title = (
            sa.select(tasks.c.title)
            .where(
                tasks.c.conversation_id == conversations.c.id,
                self._scope(tasks, auth),
                tasks.c.title.is_not(None),
            )
            .order_by(tasks.c.created_at, tasks.c.id)
            .limit(1)
            .scalar_subquery()
        )
        datetime_type = sa.DateTime(timezone=True)
        last_message_at = (
            sa.select(sa.func.max(sa.cast(messages.c.created_at, datetime_type)))
            .where(own_messages)
            .scalar_subquery()
        )
        query = (
            sa.select(
                conversations.c.id,
                conversations.c.created_at,
                first_user_message.label("first_user_message"),
                task_title.label("task_title"),
                last_message_at.label("last_message_at"),
            )
            .where(self._scope(conversations, auth))
            .order_by(
                sa.func.coalesce(
                    last_message_at, sa.cast(conversations.c.created_at, datetime_type)
                ).desc(),
                conversations.c.id,
            )
        )
        async with self.engine.connect() as db:
            rows = (await db.execute(query)).mappings().all()
        summaries = []
        for row in rows:
            title = " ".join((row["task_title"] or row["first_user_message"] or "").split())
            if len(title) > 26:
                title = title[:26] + "…"
            summaries.append(
                dict(
                    id=row["id"],
                    created_at=row["created_at"],
                    title=title or "新对话",
                    last_message_at=iso_utc(row["last_message_at"])
                    if row["last_message_at"]
                    else None,
                )
            )
        return summaries

    async def list_messages(self, auth, conversation_id, *, limit=None, after=None):
        scope = sa.and_(messages.c.conversation_id == conversation_id, self._scope(messages, auth))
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
            refs = (
                await db.execute(
                    sa.select(message_files.c.message_id, files.c.id)
                    .join(files, files.c.id == message_files.c.file_id)
                    .where(
                        message_files.c.conversation_id == conversation_id,
                        self._scope(message_files, auth),
                        message_files.c.message_id.in_(row["id"] for row in rows),
                        readable_file(auth),
                    )
                    .order_by(files.c.created_at, files.c.id)
                )
            ).all()
            products = await self._artifacts(db, auth, [m["run_id"] for m in rows])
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
            await self.lock_file_refs(db, auth, explicit)
            await self.resolve_files(db, auth, explicit, check_membership=False)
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
            await self.snapshot_files(db, owner, message_files, message_id, explicit)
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

    async def conversation_status(self, auth, conversation_id):
        async with self.engine.connect() as connection:
            db = await connection.execution_options(isolation_level="REPEATABLE READ")
            async with db.begin():
                await self._conversation(db, auth, conversation_id)
                await self.revalidate_chat_actor(db, auth)
                active = await self.conversation_runs(db, auth, conversation_id)
                return await self.conversation_status_view(db, auth, conversation_id, active)

    @staticmethod
    def conversation_run_order(columns):
        return (
            columns.state != "running",
            columns.trigger == "schedule",
            columns.created_at,
            columns.id,
        )

    async def conversation_runs(
        self, db, auth, conversation_id, *, tracked=None, limit=None, subscription=False
    ):
        active = runs.c.state.in_(("queued", "running"))
        if tracked is not None:
            active = active | (runs.c.id == tracked)
        query = (
            sa.select(runs)
            .where(self._scope(runs, auth), runs.c.conversation_id == conversation_id, active)
            .order_by(*self.conversation_run_order(runs.c))
            .limit(limit)
        )
        if not subscription:
            return (await db.execute(query)).mappings().all()

        allowed = (
            subscription_active(auth)
            if auth.login_digest is not None
            else sa.exists().where(active_member(auth.tenant_id, auth.user_id))
        )
        actor = sa.select(allowed.label("authorized")).subquery()
        visible = query.lateral()
        rows = (
            (
                await db.execute(
                    sa.select(actor.c.authorized, visible)
                    .select_from(actor.outerjoin(visible, actor.c.authorized))
                    .order_by(*self.conversation_run_order(visible.c))
                )
            )
            .mappings()
            .all()
        )
        if not rows[0]["authorized"]:
            raise AuthenticationError()
        return [
            {key: value for key, value in row.items() if key != "authorized"}
            for row in rows
            if row["id"] is not None
        ]

    async def conversation_status_view(self, db, auth, conversation_id, active):
        latest = (
            await db.execute(
                sa.select(runs.c.id, messages.c.id.label("message_id"))
                .outerjoin(
                    messages,
                    sa.and_(messages.c.run_id == runs.c.id, messages.c.role == "assistant"),
                )
                .where(
                    self._scope(runs, auth),
                    runs.c.conversation_id == conversation_id,
                    runs.c.state.in_(TERMINAL_STATES),
                )
                .order_by(runs.c.finished_at.desc(), runs.c.id.desc())
                .limit(1)
            )
        ).first()
        return dict(
            active_runs=[self.public_run(row, None) for row in active],
            stream_run_id=active[0]["id"] if active else None,
            cancellable_run_ids=[row["id"] for row in active if row["cancel_requested_at"] is None],
            latest_finished_run_id=latest.id if latest else None,
            latest_message_id=latest.message_id if latest else None,
        )

    async def _artifacts(self, db, auth, run_ids):
        products = {}
        rows = (
            await db.execute(
                sa.select(*(files.c[key] for key in FILE_SUMMARY_FIELDS))
                .where(
                    self._scope(files, auth),
                    files.c.state == "ready",
                    files.c.run_id.in_(run_ids),
                )
                .order_by(files.c.created_at, files.c.id)
            )
        ).mappings()
        for row in rows:
            products.setdefault(row["run_id"], []).append(file_summary(row))
        return products

    async def resolve_files(self, db, auth, ids, *, check_membership=True):
        if not ids:
            return []
        rows = (
            await db.execute(
                sa.select(files).where(
                    readable_file(auth, check_membership=check_membership),
                    attachable_document(),
                    files.c.id.in_(ids),
                )
            )
        ).mappings()
        by_id = {row["id"]: row for row in rows}
        if missing := set(ids) - by_id.keys():
            raise AttachmentUnavailable(missing)
        return [dict(by_id[file_id]) for file_id in dict.fromkeys(ids)]

    @staticmethod
    async def snapshot_files(db, owner, table, parent_id, file_ids, *, keep_existing=False):
        if file_ids:
            statement = insert(table).on_conflict_do_nothing() if keep_existing else table.insert()
            await db.execute(
                statement,
                [
                    {key: owner[key] for key in ("tenant_id", "user_id", "conversation_id")}
                    | {"file_id": file_id, table.primary_key.columns.keys()[0]: parent_id}
                    for file_id in file_ids
                ],
            )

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
        refs = {message["id"]: [] for message in pending}
        if refs:
            read = (
                sa.select(files, message_files.c.message_id)
                .join(
                    message_files,
                    message_files.c.file_id == files.c.id,
                )
                .where(
                    self._scope(message_files, auth),
                    message_files.c.message_id.in_(refs),
                    readable_file(auth, check_membership=False),
                    attachable_document(),
                )
            )
            for row in (await db.execute(read)).mappings():
                refs[row["message_id"]].append(dict(row))
        return [(message, refs[message["id"]]) for message in pending]

    async def inherited_chat_files(self, db, run):
        auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
        conv = run["conversation_id"]
        already_attached = sa.select(run_files.c.file_id).where(run_files.c.run_id == run["id"])
        inherited = (
            sa.select(message_files.c.file_id)
            .join(
                messages,
                messages.c.id == message_files.c.message_id,
            )
            .where(
                self._scope(messages, auth),
                messages.c.conversation_id == conv,
                messages.c.history_seq <= run["history_cutoff"],
            )
        )
        dedicated = self._dedicated_task_ids(auth, conv)
        confirmed = sa.select(task_files.c.file_id).where(
            self._scope(task_files, auth),
            task_files.c.task_id.in_(dedicated),
        )
        completed = (
            sa.select(run_files.c.file_id)
            .join(runs, runs.c.id == run_files.c.run_id)
            .join(
                messages,
                sa.and_(messages.c.run_id == runs.c.id, messages.c.role == "assistant"),
            )
            .where(
                self._scope(run_files, auth),
                runs.c.task_id.in_(dedicated),
                runs.c.state == "succeeded",
                messages.c.history_seq <= run["history_cutoff"],
            )
        )
        matching = inherited.union_all(confirmed, completed)
        return [
            dict(row)
            for row in (
                await db.execute(
                    sa.select(files).where(
                        readable_file(auth, check_membership=False),
                        shareable_pdf(),
                        files.c.id.in_(matching),
                        files.c.id.not_in(already_attached),
                    )
                )
            ).mappings()
        ]

    async def prepare_chat_inputs(self, run):
        async with self.engine.connect() as connection:
            db = await connection.execution_options(isolation_level="REPEATABLE READ")
            async with db.begin():
                if not await execution_member_active(db, run):
                    raise ExecutionError(MEMBERSHIP_INACTIVE)
                return await self.read_chat_inputs(db, run), await self.inherited_chat_files(
                    db, run
                )

    @staticmethod
    async def lock_file_refs(db, auth, file_ids):
        if file_ids:
            await db.execute(
                sa.select(files.c.id)
                .where(files.c.id.in_(file_ids), readable_file(auth, check_membership=False))
                .order_by(files.c.id)
                .with_for_update(read=True)
            )

    async def consume_chat_inputs(self, db, run, step_id, expected, inherited, existing):
        if not await execution_member_active(db, run):
            raise ExecutionError(MEMBERSHIP_INACTIVE)
        selected = list(expected)
        locked_files = set(inherited).union(*expected.values())
        # 与撤权共用文件行。锁后用新语句读取权限，不持锁发送请求。
        auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
        await self.lock_file_refs(db, auth, locked_files | existing)
        actual = {
            message["id"]: {row["id"] for row in rows}
            for message, rows in await self.read_chat_inputs(db, run, limit=len(selected))
        }
        current = {row["id"] for row in await self.inherited_chat_files(db, run)}
        attached = await self.workspace.run_documents(run, check_membership=False, db=db)
        if (
            list(actual) != selected
            or actual != expected
            or current != inherited
            or {row["id"] for row in attached} != existing
        ):
            raise ChatInputsChanged()
        await self.snapshot_files(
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

    async def _input_files(self, db, message_ids):
        return (
            (
                await db.execute(
                    sa.select(message_files.c.file_id)
                    .where(message_files.c.message_id.in_(message_ids))
                    .distinct()
                )
            )
            .scalars()
            .all()
        )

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
        model_steps = (
            await db.execute(
                sa.select(
                    steps.c.id,
                    steps.c.output,
                    steps.c.state,
                    steps.c.first_output_at,
                    steps.c.attempt,
                    steps.c.attempt_token,
                )
                .where(
                    steps.c.run_id == run["id"],
                    steps.c.kind == "model",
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
        parts = []
        for step in model_steps:
            if step.output is not None:
                parts.append(ModelResponse.model_validate_json(step.output).text or "")
                continue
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
            parts.append(durable)
        text = "".join(parts)
        if not text:
            return None
        message_id = new_id("msg")
        await db.execute(
            messages.insert().values(
                id=message_id,
                run_id=run["id"],
                conversation_id=run["conversation_id"],
                tenant_id=run["tenant_id"],
                user_id=run["user_id"],
                role="assistant",
                content=text,
                created_at=now,
                interrupted=True,
                history_seq=await next_history_seq(db),
            )
        )
        return message_id

    async def insert_queued_run(
        self, db, owner, run_id, trigger, fingerprint, file_ids, *, created_at=None, **input_data
    ):
        if input_data.get("task_id") is not None:
            input_data["snapshot_attachment_ids"] = list(file_ids)
        row = (
            (
                await db.execute(
                    runs.insert()
                    .values(
                        id=run_id,
                        tenant_id=owner["tenant_id"],
                        user_id=owner["user_id"],
                        conversation_id=owner["conversation_id"],
                        trigger=trigger,
                        state="queued",
                        input_version=2,
                        request_fingerprint=fingerprint,
                        created_at=created_at or timestamp(),
                        active_schedule_id=input_data.get("schedule_id"),
                        **input_data,
                    )
                    .returning(runs)
                )
            )
            .mappings()
            .one()
        )
        await self.snapshot_files(db, owner, run_files, run_id, file_ids)
        data = dict(state="queued", trigger=trigger, message_id=row["input_message_id"])
        data.update(run_origin(row))
        if trigger in {"task", "rerun"}:
            data["task_snapshot"] = row["task_snapshot"]
        await self._event(db, run_id, "run.created", data)
        return dict(row)

    async def owned_run(self, db, auth, run_id):
        query = sa.select(runs).where(runs.c.id == run_id, self._scope(runs, auth))
        return self._resource((await db.execute(query)).mappings().first(), auth)

    @staticmethod
    def public_run(row, artifacts):
        private = {
            "request_fingerprint",
            "task_id",
            "schedule_id",
            "active_schedule_id",
            "scheduled_for",
            "task_snapshot",
            "history_cutoff",
            "input_version",
            "finalized_history_seq",
            "snapshot_attachment_ids",
            "rerun_of_run_id",
            "worker_id",
            "fencing_token",
            "lease_until",
            "execution_deadline",
            "execution_limits",
        }
        run = {field: value for field, value in row.items() if field not in private}
        run["error"] = public_error(run["error"])
        cancelled_at = run.get("cancel_requested_at")
        run["cancel_requested_at"] = iso_utc(cancelled_at) if cancelled_at else None
        run.update(run_origin(row))
        if row["task_snapshot"] is not None:
            run["task_snapshot"] = row["task_snapshot"]
        if row["trigger"] in {"task", "rerun"}:
            run["attachment_ids"] = row["snapshot_attachment_ids"]
        if artifacts:
            run["artifacts"] = artifacts
        return run

    async def get_run(self, auth, run_id):
        async with self.engine.connect() as db:
            row = await self.owned_run(db, auth, run_id)
            products = (
                await self._artifacts(db, auth, [run_id]) if row["state"] == "succeeded" else {}
            )
            return self.public_run(row, products.get(run_id))

    async def cancel_run(self, auth, run_id):
        async with self.transaction() as db:
            original = await self.owned_run(db, auth, run_id)
            await self._conversation(db, auth, original["conversation_id"], lock=True)
            await self.revalidate_chat_actor(db, auth)
            row = self._resource(await self._locked_run(db, run_id), auth)
            if row["state"] not in TERMINAL_STATES and row["cancel_requested_at"] is None:
                requested = await database_now(db)
                await db.execute(
                    runs.update().where(runs.c.id == run_id).values(cancel_requested_at=requested)
                )
                row = dict(row) | {"cancel_requested_at": requested}
                if row["state"] == "queued":
                    await self._fail_locked(db, row, None)
                    row = await self._locked_run(db, run_id)
                else:
                    await self._event(
                        db, run_id, "run.cancel_requested", {"requested_at": iso_utc(requested)}
                    )
                    await db.execute(sa.select(sa.func.pg_notify(CANCEL_CHANNEL, run_id)))
            products = (
                await self._artifacts(db, auth, [run_id]) if row["state"] == "succeeded" else {}
            )
            return self.public_run(row, products.get(run_id))

    async def cancellation_requested(self, lease: RunLease):
        async with self.engine.connect() as db:
            return await db.scalar(
                sa.select(
                    sa.select(runs.c.id)
                    .where(
                        runs.c.id == lease.run_id,
                        runs.c.state == "running",
                        runs.c.worker_id == lease.worker_id,
                        runs.c.fencing_token == lease.token,
                        runs.c.lease_until > sa.func.clock_timestamp(),
                        runs.c.cancel_requested_at.is_not(None),
                    )
                    .exists()
                )
            )

    async def list_task_runs(self, db, auth, **filters):
        query = (
            sa.select(runs)
            .filter_by(**filters)
            .where(self._scope(runs, auth), runs.c.task_id.is_not(None))
            .order_by(runs.c.created_at.desc(), runs.c.id)
        )
        rows = (await db.execute(query)).mappings().all()
        products = await self._artifacts(db, auth, [row["id"] for row in rows])
        return [self.public_run(row, products.get(row["id"])) for row in rows]

    async def read_events(self, auth, run_id, after, limit=100):
        async with self.engine.connect() as db:
            db = await db.execution_options(isolation_level="REPEATABLE READ")
            async with db.begin():
                row = (
                    (
                        await db.execute(
                            sa.select(runs).where(
                                runs.c.id == run_id,
                                self._scope(runs, auth),
                                subscription_active(auth),
                            )
                        )
                    )
                    .mappings()
                    .first()
                )
                run = self._resource(row, auth)
                payloads = (
                    (
                        await db.execute(
                            sa.select(run_events.c.payload)
                            .where(self.run_event_scope(auth, run_id), run_events.c.seq > after)
                            .order_by(run_events.c.seq)
                            .limit(limit)
                        )
                    )
                    .scalars()
                    .all()
                )
                return list(payloads), run["state"]

    def run_event_scope(self, auth, run_id):
        return sa.and_(run_events.c.run_id == run_id, self._scope(run_events, auth))

    @staticmethod
    async def _locked_run(db, run_id):
        return (
            (
                await db.execute(
                    sa.select(runs)
                    .where(
                        runs.c.id == run_id,
                    )
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )

    async def require_lease(self, db, lease: RunLease, *, allow_cancel=False, allow_expired=False):
        """调用方在本次写事务内持有 Run 行锁直至提交。"""
        row = await self._locked_run(db, lease.run_id)
        now = await database_now(db)
        if not lease.matches(row, now):
            raise LeaseLost(lease.run_id)
        if not allow_cancel and row["cancel_requested_at"] is not None:
            raise RunCancelled(lease.run_id)
        if not allow_expired and execution_expired(row, now):
            raise RunDeadlineExceeded(lease.run_id)
        return row

    async def execution_time_left(self, lease: RunLease):
        async with self.transaction() as db:
            row = await self.require_lease(db, lease)
            return (row["execution_deadline"] - await database_now(db)).total_seconds()

    async def claim_run(self, worker_id, lease_seconds, *, run_id=None):
        async with self.transaction() as db:
            conversation_id = await lock_next_conversation(db, run_id)
            if conversation_id is None:
                return None
            # READ COMMITTED 下在拿到会话锁后重读队列与 running 槽。
            candidate = (
                (
                    await db.execute(
                        sa.select(runs)
                        .where(
                            runs.c.conversation_id == conversation_id,
                            runs.c.state == "queued",
                            ~active_run(conversation_id),
                        )
                        .order_by(
                            sa.case((runs.c.trigger == "schedule", 1), else_=0),
                            runs.c.created_at,
                            runs.c.id,
                        )
                        .limit(1)
                        .with_for_update(of=runs)
                    )
                )
                .mappings()
                .first()
            )
            if candidate is None or (run_id is not None and candidate["id"] != run_id):
                return None
            if not await execution_member_active(db, candidate):
                await self._fail_locked(db, candidate, MEMBERSHIP_INACTIVE)
                return None
            next_id = candidate["id"]
            now = await database_now(db)
            cutoff = candidate["history_cutoff"]
            if cutoff is None:
                cutoff = await history_tip(db, conversation_id)
            settings = self.execution_settings
            execution_seconds = settings.run_execution_seconds if settings is not None else 900
            deadline = now + timedelta(seconds=execution_seconds)
            limits = frozen_run_limits(settings, has_deadline=True) if settings is not None else {}
            updated = await db.execute(
                runs.update()
                .where(runs.c.id == next_id, runs.c.state == "queued")
                .values(
                    state="running",
                    started_at=iso_utc(now),
                    worker_id=worker_id,
                    fencing_token=runs.c.fencing_token + 1,
                    lease_until=now + timedelta(seconds=lease_seconds),
                    execution_deadline=deadline,
                    execution_limits=limits,
                    history_cutoff=cutoff,
                )
                .returning(runs)
            )
            row = updated.mappings().first()
            if row is None:
                return None
            event = await self._event(db, next_id, "run.state", {"state": "running"})
            return dict(row) | {"claim_event": event}

    async def renew_lease(self, lease: RunLease, lease_seconds):
        async with self.transaction() as db:
            row = await self._locked_run(db, lease.run_id)
            now = await database_now(db)
            if not lease.matches(row, now):
                return False
            await db.execute(
                runs.update()
                .where(runs.c.id == lease.run_id)
                .values(
                    lease_until=now + timedelta(seconds=lease_seconds),
                )
            )
        return True

    async def relinquish_lease(self, lease: RunLease) -> bool:
        """Expire only this still-valid generation. Recovery owns the next transition."""
        async with self.transaction() as db:
            row = await self._locked_run(db, lease.run_id)
            now = await database_now(db)
            if not lease.matches(row, now):
                return False
            await db.execute(runs.update().where(runs.c.id == lease.run_id).values(lease_until=now))
            return True

    async def reap_expired(self, worker_id, lease_seconds):
        async with self.transaction() as db:
            candidate = await lock_expired_run(db)
            if candidate is None:
                return None
            row, now = candidate
            token = row["fencing_token"] + 1
            updated = await db.execute(
                runs.update()
                .where(runs.c.id == row["id"])
                .values(
                    worker_id=worker_id,
                    fencing_token=token,
                    lease_until=now + timedelta(seconds=lease_seconds),
                )
                .returning(runs)
            )
            recovered = dict(updated.mappings().one())
            event = await self._event(db, row["id"], "run.recovered", {"reason": "lease_expired"})
            recovered["recovery_seq"] = event["seq"]
            recovered["claim_event"] = event
            if row["cancel_requested_at"] is not None or row["execution_limits"] is None:
                await self._fail_locked(
                    db,
                    recovered,
                    RunError(
                        category="internal",
                        code="worker_lease_expired",
                        message="执行中断",
                        source="runtime",
                    ),
                )
                recovered = None
            elif execution_expired(row, now):
                await self._fail_locked(db, recovered, EXECUTION_TIMEOUT)
                recovered = None
        logger.info(
            "Reaped run_id=%s old_worker=%s old_token=%s worker_id=%s token=%s "
            "reason=worker_lease_expired action=%s",
            row["id"],
            row["worker_id"],
            row["fencing_token"],
            worker_id,
            token,
            "resume" if recovered else "finalize",
        )
        return RunRecovery(row["id"], recovered)

    @staticmethod
    def context_input(run):
        if run["input_message_id"] is not None:
            return None, run["history_cutoff"]
        snapshot = run["task_snapshot"]
        scheduled_for = run["scheduled_for"]
        if run["trigger"] == "rerun" and snapshot.get("scheduled_for"):
            scheduled_for = datetime.fromisoformat(snapshot["scheduled_for"])
        if scheduled_for is None:
            return snapshot["instruction"], run["history_cutoff"]
        zone = snapshot["timezone"]
        when = scheduled_for.astimezone(ZoneInfo(zone)).isoformat()
        return (
            f"[Scheduled task {run['task_id']}; scheduled for {when} ({zone}). "
            "Use the earlier conversation as background, including relevant preferences. "
            "Use the scheduled time to interpret relative dates. "
            "The saved instruction for this run follows.]\n"
            f"{snapshot['instruction']}",
            run["history_cutoff"],
        )

    def _dedicated_task_ids(self, auth, conversation_id):
        return sa.select(task_proposals.c.result["task_id"].astext).where(
            self._scope(task_proposals, auth),
            task_proposals.c.status == "confirmed",
            task_proposals.c.result["conversation_id"].astext == conversation_id,
        )

    async def latest_task_input(self, db, run, cutoff):
        auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
        # 取该轮截止位置之前已回复的最新任务快照，任务后续编辑不会改写它。
        order = messages.c.history_seq
        query = (
            sa.select(runs.c.task_snapshot["instruction"].astext)
            .join(messages, messages.c.run_id == runs.c.id)
            .where(
                self._scope(messages, auth),
                messages.c.conversation_id == run["conversation_id"],
                order <= cutoff,
                messages.c.role == "assistant",
                runs.c.task_id.in_(self._dedicated_task_ids(auth, run["conversation_id"])),
            )
            .order_by(order.desc())
            .limit(1)
        )
        return await db.scalar(query)

    async def _event(self, db, run_id, event_type, data, step_id=None):
        if event_type == "message.delta":
            raise ValueError("Model deltas belong to the Redis display stream")
        run = await self._locked_run(db, run_id)
        seq = await db.scalar(
            sa.select(sa.func.coalesce(sa.func.max(run_events.c.seq), 0) + 1).where(
                run_events.c.run_id == run_id,
            )
        )
        event = dict(v=1, run_id=run_id, seq=seq, ts=timestamp(), type=event_type, data=data)
        if step_id is not None:
            event["step_id"] = step_id
        await db.execute(
            run_events.insert().values(
                run_id=run_id,
                tenant_id=run["tenant_id"],
                user_id=run["user_id"],
                seq=seq,
                payload=event,
            )
        )
        if event_type in CONTROL_EVENTS and (notices := db.info.get("stream_notices")) is not None:
            if len(notices) < WAKE_QUEUE or (run_id, event_type) in notices:
                notices[(run_id, event_type)] = Wake(
                    run["conversation_id"], run_id, run["fencing_token"], event_type
                )
        if (display := db.info.get("run_display")) is not None:
            lease, events = display
            if run_id == lease.run_id and run["fencing_token"] == lease.token:
                projected = WorkerEvent.committed(event)
                if projected is not None:
                    events.append(projected)
        return event

    async def start_step(
        self,
        run,
        kind,
        iteration,
        *,
        tool_name=None,
        parent_step_id=None,
        tool_call_id=None,
        execution=None,
    ):
        async with self.transaction() as db:
            await self.require_lease(db, RunLease.from_run(run))
            return await self._insert_step(
                db,
                run,
                kind,
                iteration,
                tool_name=tool_name,
                parent_step_id=parent_step_id,
                tool_call_id=tool_call_id,
                execution=execution,
            )

    async def _insert_step(
        self,
        db,
        run,
        kind,
        iteration,
        *,
        tool_name=None,
        parent_step_id=None,
        tool_call_id=None,
        execution=None,
    ):
        step_id = new_id("step")
        await db.execute(
            steps.insert().values(
                id=step_id,
                run_id=run["id"],
                tenant_id=run["tenant_id"],
                user_id=run["user_id"],
                kind=kind,
                iteration=iteration,
                attempt=1,
                state="running",
                tool_name=tool_name,
                parent_step_id=parent_step_id,
                tool_call_id=tool_call_id,
                execution=execution if execution is not None else sa.null(),
                started_at=timestamp(),
            )
        )
        data = dict(kind=kind, iteration=iteration, attempt=1)
        if parent_step_id is not None:
            data["parent_step_id"] = parent_step_id
        if tool_name:
            data.update(tool=tool_name, tool_call_id=tool_call_id)
        await self._event(db, run["id"], "step.started", data, step_id)
        return step_id

    @staticmethod
    def _first_output_update(step_filter):
        return (
            steps.update()
            .where(step_filter, steps.c.first_output_at.is_(None))
            .values(first_output_at=sa.func.clock_timestamp())
            .returning(steps.c.first_output_at)
        )

    async def mark_first_output(self, lease: RunLease, step_id, attempt):
        current_attempt = sa.and_(
            steps.c.id == step_id,
            steps.c.run_id == lease.run_id,
            steps.c.kind == "model",
            steps.c.state == "running",
            steps.c.output.is_(None),
            steps.c.attempt == attempt,
            steps.c.attempt_token == lease.token,
        )
        verify = sa.select(steps.c.first_output_at).where(current_attempt)
        try:
            async with self.transaction() as db:
                await self.require_lease(db, lease)
                marked = await db.scalar(self._first_output_update(current_attempt))
                if marked is None and await db.scalar(verify) is None:
                    raise interrupted()
        except (sa.exc.DBAPIError, OSError, TimeoutError):
            # A lost commit acknowledgement must not authorize a publish by itself.
            async with self.transaction() as db:
                await self.require_lease(db, lease)
                if await db.scalar(verify) is None:
                    raise

    async def step_event(self, lease: RunLease, step_id, event_type, data):
        run_id = lease.run_id
        scope = sa.and_(steps.c.id == step_id, steps.c.run_id == run_id)
        async with self.transaction() as db:
            await self.require_lease(db, lease)
            step = (await db.execute(sa.select(steps.c.state).where(scope))).first()
            if step is None or step.state != "running":
                raise ValueError("Cannot emit an event for an inactive Step")
            return await self._event(db, run_id, event_type, data, step_id)

    async def stream_writer_degraded(self, db, run_id):
        return await db.scalar(
            sa.select(
                sa.exists().where(
                    run_events.c.run_id == run_id,
                    run_events.c.payload["type"].astext == "stream.writer_degraded",
                )
            )
        )

    async def is_stream_degraded(self, run_id):
        async with self.engine.connect() as db:
            return await self.stream_writer_degraded(db, run_id)

    async def mark_stream_degraded(self, lease):
        try:
            async with self.transaction() as db:
                await self.require_lease(db, lease, allow_cancel=True, allow_expired=True)
                if not await self.stream_writer_degraded(db, lease.run_id):
                    await self._event(db, lease.run_id, "stream.writer_degraded", {})
        except (sa.exc.DBAPIError, OSError, TimeoutError):
            if not await self.is_stream_degraded(lease.run_id):
                raise

    async def _finish_step(
        self,
        db,
        run_id,
        step_id,
        state,
        error=None,
        usage=None,
        observation=None,
        output=None,
        loop=None,
    ):
        error_data = error.model_dump() if error else None
        values = dict(state=state, finished_at=timestamp(), error=error_data, usage=usage)
        if output is not None:
            values["output"] = output.model_dump_json()
        if loop is not None:
            values["execution"] = steps.c.execution.op("||")(
                sa.literal({"loop": loop}, type_=JSONB)
            )
        step = (
            (
                await db.execute(
                    steps.update()
                    .where(
                        steps.c.id == step_id,
                        steps.c.run_id == run_id,
                        steps.c.state == "running",
                    )
                    .values(**values)
                    .returning(steps.c.tenant_id, steps.c.user_id, steps.c.attempt)
                )
            )
            .mappings()
            .first()
        )
        if step is not None:
            data = dict(state=state, error=public_error(error_data))
            if observation is not None:
                data["observation"] = observation
            if usage is not None and "ms" in usage:
                data["ms"] = usage["ms"]
                used = {key: value for key, value in usage.items() if key.endswith("_tokens")}
                if used:
                    data["usage"] = used
            effect = await self._event(db, run_id, "step.finished", data, step_id)
            if isinstance(output, ToolResult) and output.name == "read_document":
                await self._audit_document_result(db, step, effect, output.result)

    @staticmethod
    async def _audit_document_result(db, step, effect, result):
        warnings = result.get("warnings", [])
        reason = next(
            (
                warning
                for warning in warnings
                if warning
                in {
                    "file_not_available_to_this_run",
                    "unsupported_document_type",
                }
            ),
            None,
        )
        if reason is None or not result.get("file_id"):
            return
        event = dict(
            action="document_unreadable",
            resource_type="file",
            resource_id=file_audit_id(result["file_id"]),
            result="returned",
            reason=reason,
            run_id=effect["run_id"],
            step_id=effect["step_id"],
            attempt=step["attempt"],
            event_seq=effect["seq"],
        )
        try:
            async with db.begin_nested():
                audit = authorization_audit.c
                decision = await db.scalar(
                    sa.select(audit.id).where(
                        audit.run_id == event["run_id"],
                        audit.step_id == event["step_id"],
                        audit.attempt == event["attempt"],
                        audit.action == "document_read",
                        audit.resource_id == event["resource_id"],
                        audit.result == "denied",
                    )
                )
                await write_event(db, step, **event, decision_id=decision)
        except WRITE_ERRORS as exc:
            # 拒绝结果照常保存。审计故障只在内部记录。
            log_access_write_error(event, exc)

    async def finish_step(
        self, lease: RunLease, step_id, usage=None, observation=None, output=None, *, loop=None
    ):
        async with self.transaction() as db:
            await self.require_lease(db, lease)
            await self._finish_step(
                db,
                lease.run_id,
                step_id,
                "succeeded",
                usage=usage,
                observation=observation,
                output=output,
                loop=loop,
            )

    async def succeed_run(self, run, final_step_id, content, usage=None, step_usage=None):
        async with self.transaction() as db:
            # 和聊天提交、计划触发共用会话锁，只快照触发前已提交的消息。
            auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
            await self._conversation(db, auth, run["conversation_id"], lock=True)
            active = await self.require_lease(db, RunLease.from_run(run))
            message_id, now = new_id("msg"), timestamp()
            await db.execute(
                messages.insert().values(
                    id=message_id,
                    tenant_id=run["tenant_id"],
                    user_id=run["user_id"],
                    conversation_id=run["conversation_id"],
                    run_id=run["id"],
                    role="assistant",
                    content=content,
                    created_at=now,
                    history_seq=await next_history_seq(db),
                )
            )
            await self._finish_step(db, run["id"], final_step_id, "succeeded", usage=step_usage)
            await db.execute(
                runs.update()
                .where(runs.c.id == run["id"])
                .values(
                    state="succeeded",
                    finished_at=now,
                    usage=usage,
                    worker_id=None,
                    lease_until=None,
                    finalized_history_seq=await history_tip(db, run["conversation_id"]),
                )
            )
            staged = (
                await db.execute(
                    sa.select(files)
                    .where(files.c.run_id == run["id"], files.c.state == "staged")
                    .order_by(files.c.created_at, files.c.id)
                    .with_for_update()
                )
            ).mappings()
            for row in staged:
                try:
                    await self.workspace.publish_report(row)
                except OSError as exc:
                    if row["artifact_sha256"] is None:
                        raise
                    raise interrupted() from exc
                await db.execute(
                    files.update().where(files.c.id == row["id"]).values(state="ready")
                )
                await self._event(
                    db,
                    run["id"],
                    "artifact.created",
                    dict(
                        file_id=row["id"],
                        name=row["name"],
                        media_type=row["media_type"],
                        size_bytes=row["size_bytes"],
                    ),
                    row["step_id"],
                )
            followup = await self.finish_chat_inputs(db, active, transfer=True)
            data = dict(state="succeeded", message_id=message_id, error=None)
            if followup:
                data["followup_run_id"] = followup
            if recovery := run.get("recovery_seq"):
                await self._event(
                    db,
                    run["id"],
                    "run.recovery_result",
                    {"recovery_seq": recovery, "outcome": "completed"},
                    final_step_id,
                )
            await self._event(db, run["id"], "run.finished", data)
        return followup

    async def fail_run(self, lease: RunLease, error: RunError | None, prefix=None):
        async with self.transaction() as db:
            run = (
                (await db.execute(sa.select(runs).where(runs.c.id == lease.run_id)))
                .mappings()
                .first()
            )
            if run is None or run["state"] != "running":
                raise LeaseLost(lease.run_id)
            auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
            await self._conversation(db, auth, run["conversation_id"], lock=True)
            row = await self.require_lease(db, lease, allow_cancel=True, allow_expired=True)
            if error is None and row["cancel_requested_at"] is None:
                raise LeaseLost(lease.run_id)
            if row["cancel_requested_at"] is None:
                if execution_expired(row, await database_now(db)):
                    if error is None or error.code not in {
                        MEMBERSHIP_INACTIVE.code,
                        "context_file_access_revoked",
                    }:
                        error = EXECUTION_TIMEOUT
                elif error is not None and error.code == EXECUTION_TIMEOUT.code:
                    raise LeaseLost(lease.run_id)
            return await self._fail_locked(db, row, error, prefix)

    async def _deadline_effect_unresolved(self, db, run_id):
        active = steps.c.run_id == run_id, steps.c.state == "running"
        tool_unknown = sa.exists().where(
            *active,
            steps.c.kind == "tool",
            steps.c.attempt_token.is_not(None),
            steps.c.output.is_(None),
            steps.c.execution["read_only"].as_boolean().is_not(True),
        )
        publishing = sa.exists().where(
            *active,
            steps.c.kind == "model",
            steps.c.output.is_not(None),
        ) & sa.exists().where(files.c.run_id == run_id, files.c.state == "staged")
        return await db.scalar(sa.select(tool_unknown | publishing))

    async def _fail_locked(self, db, row, error: RunError | None, prefix=None):
        run_id = row["id"]
        state = "cancelled" if row["cancel_requested_at"] is not None else "failed"
        error = None if state == "cancelled" else error
        timed_out = error is not None and error.code == EXECUTION_TIMEOUT.code
        unresolved_effect = False
        if timed_out:
            if not await execution_member_active(db, row):
                error = MEMBERSHIP_INACTIVE
            else:
                unresolved_effect = await self._deadline_effect_unresolved(db, run_id)
        now = timestamp()
        partial = await self._interrupted_message(db, row, now, prefix)
        active_steps = (
            (
                await db.execute(
                    sa.select(steps.c.id)
                    .where(steps.c.run_id == run_id, steps.c.state == "running")
                    .order_by(steps.c.position)
                )
            )
            .scalars()
            .all()
        )
        for step_id in active_steps:
            await self._finish_step(db, run_id, step_id, state, error)
        if row["fencing_token"] > 1:
            recovery = await db.scalar(
                sa.select(sa.func.max(run_events.c.seq)).where(
                    run_events.c.run_id == run_id,
                    run_events.c.payload["type"].astext == "run.recovered",
                )
            )
            if recovery:
                await self._event(
                    db,
                    run_id,
                    "run.recovery_result",
                    {"recovery_seq": recovery, "outcome": state},
                    active_steps[-1] if active_steps else None,
                )
        await db.execute(
            files.update()
            .where(files.c.run_id == run_id, files.c.state == "staged")
            .values(state="cleanup")
        )
        await db.execute(
            runs.update()
            .where(runs.c.id == run_id)
            .values(
                state=state,
                finished_at=now,
                error=error.model_dump() if error else None,
                worker_id=None,
                lease_until=None,
                finalized_history_seq=await history_tip(db, row["conversation_id"]),
            )
        )
        transfer = (
            error is not None
            and (
                (error.code == EXECUTION_TIMEOUT.code and not unresolved_effect)
                or (
                    error.source == "model"
                    and error.category in {"upstream_transient", "upstream_permanent"}
                )
            )
            and await execution_member_active(db, row)
        )
        followup = await self.finish_chat_inputs(db, row, transfer=transfer)
        data = dict(state=state, error=public_error(error.model_dump() if error else None))
        if partial:
            data["message_id"] = partial
        if followup:
            data["followup_run_id"] = followup
        effect = await self._event(db, run_id, "run.finished", data)
        if error and error.code in {"membership_inactive", "context_file_access_revoked"}:
            await write_event(
                db,
                row,
                action="run_denied",
                resource_type="run",
                resource_id=run_id,
                result="failed",
                reason=error.code,
                run_id=run_id,
                step_id=active_steps[-1] if active_steps else None,
                event_seq=effect["seq"],
            )
        return followup

    async def list_steps(self, run_id):
        async with self.engine.connect() as db:
            return [
                dict(row)
                for row in (
                    await db.execute(
                        sa.select(steps)
                        .where(
                            steps.c.run_id == run_id,
                        )
                        .order_by(steps.c.position)
                    )
                ).mappings()
            ]
