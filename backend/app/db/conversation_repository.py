"""Conversation lifecycle and status queries."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert

from app.auth import AuthContext, AuthenticationError, active_member, subscription_active
from app.contracts import TERMINAL_STATES
from app.db import file_repository as attachments_db
from app.db.primitives import ConversationHasActiveRuns, iso_utc, new_id, timestamp
from app.db.schema import (
    context_checkpoints,
    conversations,
    deleted_schedule_keys,
    idempotency_keys,
    messages,
    run_bases,
    run_events,
    runs,
    schedules,
    steps,
    task_proposals,
    tasks,
)


class ConversationRepositoryMixin:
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
            cleanup = await attachments_db.detach_conversation(db, auth, conversation_id, run_ids)
            await db.execute(messages.delete().where(in_conversation(messages)))
            for child in (run_events, idempotency_keys, steps):
                await db.execute(
                    child.delete().where(self._scope(child, auth), child.c.run_id.in_(run_ids))
                )
            # 输入消息与 Run 的相互引用在事务结束时统一校验。
            for table in (run_bases, context_checkpoints, runs):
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
        return cleanup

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
                    sa.and_(messages.c.run_id == runs.c.id, messages.c.published),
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
