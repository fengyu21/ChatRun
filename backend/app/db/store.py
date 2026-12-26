"""Slim database facade combining domain repositories, transaction management, and pure-DB hooks."""

import asyncio
import logging
import random
from contextlib import asynccontextmanager
from time import perf_counter

import sqlalchemy as sa

from app.auth import (
    AuthContext,
    AuthenticationError,
    TenantChanged,
    active_member,
    can,
    live_login,
)
from app.contracts import DEFAULT_FILE_QUOTA_BYTES
from app.db.chat_history import ensure_chat_history as ensure_chat_history
from app.db.conversation_repository import ConversationRepositoryMixin
from app.db.hooks import ReportPreflight, ReportPublisher, TransactionEventHook
from app.db.message_repository import MessageRepositoryMixin
from app.db.primitives import (
    ConversationHasActiveRuns as ConversationHasActiveRuns,
)
from app.db.primitives import (
    IdempotencyConflict as IdempotencyConflict,
)
from app.db.primitives import (
    encode as encode,
)
from app.db.primitives import (
    iso_utc as iso_utc,
)
from app.db.primitives import (
    new_id as new_id,
)
from app.db.primitives import (
    public_error as public_error,
)
from app.db.primitives import (
    run_origin as run_origin,
)
from app.db.primitives import (
    sql_constraint as sql_constraint,
)
from app.db.primitives import (
    timestamp as timestamp,
)
from app.db.resources import AttachmentUnavailable as AttachmentUnavailable
from app.db.resources import ResourceNotFound as ResourceNotFound
from app.db.resources import owner_scope
from app.db.run_lease import execution_member_active
from app.db.run_repository import RunRepositoryMixin
from app.db.schema import (
    SCHEMA_REVISION,
    conversations,
    database_engine,
    login_sessions,
    memberships,
)
from app.db.step_repository import StepRepositoryMixin

logger = logging.getLogger(__name__)
IDEMPOTENCY_LOCK_SEED = 0x43524944454D0001


class Store(
    ConversationRepositoryMixin,
    MessageRepositoryMixin,
    RunRepositoryMixin,
    StepRepositoryMixin,
):
    _scope = staticmethod(owner_scope)

    def __init__(self, database_url: str, schema: str = "public", *, execution_settings=None):
        self.database_url = database_url
        self.schema = schema
        self.engine = database_engine(
            database_url,
            schema,
            quota_bytes=execution_settings.file_quota_bytes
            if execution_settings
            else DEFAULT_FILE_QUOTA_BYTES,
        )
        self.workspace = None
        self.streams = None
        self.execution_settings = execution_settings
        self._transaction_hooks: list[TransactionEventHook] = []
        self._report_preflight: ReportPreflight | None = None
        self._report_publisher: ReportPublisher | None = None

    @property
    def transaction_hooks(self) -> tuple[TransactionEventHook, ...]:
        return tuple(self._transaction_hooks)

    def register_transaction_hook(self, hook: TransactionEventHook) -> None:
        if hook not in self._transaction_hooks:
            self._transaction_hooks.append(hook)

    def set_report_preflight(self, preflight: ReportPreflight | None) -> None:
        self._report_preflight = preflight

    def set_report_publisher(self, publisher: ReportPublisher | None) -> None:
        self._report_publisher = publisher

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
        observers = []
        async with self.engine.begin() as db:
            # Accessing db.info after invalidation can mask cancellation with PendingRollbackError.
            info = db.info
            try:
                for hook in self._transaction_hooks:
                    observer = hook.begin(db)
                    if observer is not None:
                        observers.append(observer)
                if observers:
                    info["tx_event_observers"] = observers
                yield db
            finally:
                info.pop("tx_event_observers", None)
                for observer in observers:
                    cleanup = getattr(observer, "cleanup", None)
                    if cleanup is not None:
                        cleanup()
        for observer in observers:
            await observer.after_commit()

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

    async def advisory_lock(self, db, key: str):
        # 同一幂等键的并发提交串行化；使用 64 位单参数 bigint 命名空间（与双 int4 调度锁物理正交），
        # 并与成员/会话锁保持先 advisory 后会话的顺序。
        scoped_key = f"{self.schema}:{key}"
        await db.execute(
            sa.select(
                sa.func.pg_advisory_xact_lock(
                    sa.func.hashtextextended(
                        scoped_key,
                        sa.cast(IDEMPOTENCY_LOCK_SEED, sa.BigInteger),
                    )
                )
            )
        )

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
                    .with_for_update(read=True)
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
            # FOR SHARE 仍与成员停用/会话吊销互斥，但不阻塞同用户的并发业务写。
            query = query.with_for_update(read=True)
        if await db.scalar(query) != "active":
            raise AuthenticationError("Identity does not have an active membership")

    async def active_membership(self, db, auth, *, lock=False):
        return await self._active_membership(db, auth, lock=lock)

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
    def _resource(row, auth=None):
        if row is None or (auth is not None and not can(auth, row)):
            raise ResourceNotFound()
        return dict(row)

    def require_resource(self, row, auth=None):
        return self._resource(row, auth)

    async def _conversation(self, db, auth, conversation_id, *, lock=False):
        query = sa.select(conversations).where(
            conversations.c.id == conversation_id, self._scope(conversations, auth)
        )
        if lock:
            query = query.with_for_update()
        return self._resource((await db.execute(query)).mappings().first(), auth)

    async def require_conversation(self, db, auth, conversation_id, *, lock=False):
        return await self._conversation(db, auth, conversation_id, lock=lock)

    async def _execution_member_active(self, db, row):
        return await execution_member_active(db, row)
