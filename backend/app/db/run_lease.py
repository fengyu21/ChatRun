from dataclasses import dataclass

import sqlalchemy as sa

from app.auth import active_member
from app.contracts import RunError
from app.db.schema import conversations, runs

CANCEL_CHANNEL = "run_cancel_v1"
MEMBERSHIP_INACTIVE = RunError(
    category="limit", code="membership_inactive", message="成员资格已失效", source="runtime"
)
EXECUTION_TIMEOUT = RunError(
    category="limit", code="execution_timeout", message="本轮已达到执行时限", source="runtime"
)


class LeaseLost(Exception):
    pass


class RunCancelled(Exception):
    pass


class RunDeadlineExceeded(Exception):
    pass


def execution_expired(row, now):
    deadline = row["execution_deadline"]
    return deadline is not None and deadline <= now


@dataclass(frozen=True)
class RunRecovery:
    run_id: str
    run: dict | None


@dataclass(frozen=True)
class RunLease:
    run_id: str
    worker_id: str
    token: int

    @classmethod
    def from_run(cls, run):
        return cls(run["id"], run["worker_id"], run["fencing_token"])

    def matches(self, row, now):
        return (
            row is not None
            and row["state"] == "running"
            and row["worker_id"] == self.worker_id
            and row["fencing_token"] == self.token
            and row["lease_until"] > now
        )


async def database_now(db):
    return await db.scalar(sa.select(sa.func.clock_timestamp()))


async def execution_member_active(db, run):
    # 使用 READ COMMITTED 的语句快照。Run 行已锁定，不能再等待成员行。
    return await db.scalar(
        sa.select(sa.exists().where(active_member(run["tenant_id"], run["user_id"])))
    )


def active_run(conversation_id):
    active = runs.alias("active")
    return (
        sa.select(active.c.id)
        .where(active.c.conversation_id == conversation_id, active.c.state == "running")
        .exists()
    )


async def lock_next_conversation(db, run_id=None):
    first = (
        sa.select(runs.c.created_at, runs.c.id)
        .where(runs.c.conversation_id == conversations.c.id, runs.c.state == "queued")
        .order_by(runs.c.created_at, runs.c.id)
        .limit(1)
        .lateral("first_queued")
    )
    query = (
        sa.select(conversations.c.id)
        .join(first, sa.true())
        .where(~active_run(conversations.c.id))
        .order_by(first.c.created_at, first.c.id)
        .limit(1)
        .with_for_update(of=conversations, skip_locked=True)
    )
    if run_id is not None:
        query = query.where(
            conversations.c.id
            == sa.select(runs.c.conversation_id).where(runs.c.id == run_id).scalar_subquery()
        )
    return await db.scalar(query)


async def lock_expired_run(db):
    # A stable upper bound lets PostgreSQL seek in the lease index. A lease
    # expiring during this scan is eligible next poll. Recheck after locking.
    candidates = (
        sa.select(runs.c.id, runs.c.conversation_id)
        .where(runs.c.state == "running", runs.c.lease_until <= sa.func.statement_timestamp())
        .order_by(runs.c.lease_until, runs.c.id)
    )
    async with db.stream(candidates) as pending:
        async for run_id, conversation_id in pending:
            # 保持先会话后 Run 的顺序，跳过时用保存点释放本次取得的锁。
            async with db.begin_nested() as attempt:
                locked = await db.scalar(
                    sa.select(conversations.c.id)
                    .where(conversations.c.id == conversation_id)
                    .with_for_update(skip_locked=True)
                )
                if locked is None:
                    continue
                result = await db.execute(
                    sa.select(runs)
                    .where(runs.c.id == run_id, runs.c.state == "running")
                    .with_for_update(skip_locked=True)
                )
                row = result.mappings().first()
                if row is not None:
                    now = await database_now(db)
                    if row["lease_until"] <= now:
                        return row, now
                await attempt.rollback()
    return None
