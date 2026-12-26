import hashlib
from datetime import UTC, datetime, time, timedelta
from typing import Annotated
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import sqlalchemy as sa
from pydantic import AfterValidator, Field, model_validator

from app.auth import AuthContext, AuthenticationError
from app.contracts import FileId, StrictModel
from app.db import file_repository as attachments_db
from app.db.authorization_audit import write_best_effort_events
from app.db.schema import (
    deleted_schedule_keys,
    runs,
    schedule_scan_cursor,
    schedules,
    task_files,
    tasks,
)
from app.db.store import (
    IdempotencyConflict,
    ResourceNotFound,
    encode,
    iso_utc,
    new_id,
)


def nonblank(value):
    if not value.strip():
        raise ValueError("Instruction must not be blank")
    return value


def iana_zone(value):
    try:
        ZoneInfo(value)
    except (ValueError, ZoneInfoNotFoundError) as exc:
        raise ValueError("Expected an IANA timezone") from exc
    return value


Instruction = Annotated[str, Field(min_length=1, max_length=4000), AfterValidator(nonblank)]
Weekday = Annotated[int, Field(ge=1, le=7)]
LocalTime = Annotated[str, Field(pattern=r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")]
Timezone = Annotated[str, Field(min_length=1, max_length=100), AfterValidator(iana_zone)]


class ScheduleRequest(StrictModel):
    conversation_id: str = Field(min_length=1, max_length=100)
    instruction: Instruction
    attachment_ids: list[FileId] = Field(default_factory=list, max_length=12)
    weekday: Weekday
    local_time: LocalTime
    timezone: Timezone


class SchedulePatch(StrictModel):
    instruction: Instruction | None = None
    weekday: Weekday | None = None
    local_time: LocalTime | None = None
    timezone: Timezone | None = None
    enabled: bool | None = None

    @model_validator(mode="after")
    def check_fields(self):
        fields = self.model_fields_set
        if not fields or any(getattr(self, name) is None for name in fields):
            raise ValueError("Specify at least one non-null change")
        if self.enabled is True:
            raise ValueError("Enabled can only be set to false")
        return self


def utc_now():
    return datetime.now(UTC)


def occurrence(weekday, local_time, timezone, now, *, future):
    zone = ZoneInfo(timezone)
    local_date = now.astimezone(zone).date()
    week = timedelta(days=7)
    date = local_date - timedelta(days=(local_date.isoweekday() - weekday) % 7)
    clock = time.fromisoformat(local_time)
    while True:
        wall = datetime.combine(date, clock)
        candidate = wall.replace(tzinfo=zone, fold=0).astimezone(UTC)
        valid = candidate.astimezone(zone).replace(tzinfo=None) == wall
        if valid and ((candidate > now) if future else (candidate <= now)):
            return candidate
        date += week if future else -week


def schedule_summary(row):
    result = {
        key: row[key]
        for key in (
            "id",
            "task_id",
            "conversation_id",
            "weekday",
            "local_time",
            "timezone",
            "enabled",
            "disabled_reason",
        )
    }
    result["next_run_at"] = iso_utc(row["next_run_at"]) if row["next_run_at"] else None
    return result


def weekly_occurrence(row, now, *, future):
    return occurrence(row["weekday"], row["local_time"], row["timezone"], now, future=future)


class ScheduleStore:
    def __init__(self, store, clock=None):
        self.store, self.clock = store, clock

    async def now(self, db):
        if self.clock is not None:
            return self.clock()
        return await db.scalar(sa.select(sa.func.clock_timestamp()))

    async def create(self, auth, body, key):
        request = body.model_dump()
        request["attachment_ids"] = sorted(set(request["attachment_ids"]))
        fingerprint = hashlib.sha256(encode(request).encode()).hexdigest()
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            await self.store.advisory_lock(
                db, f"schedule_create:{auth.tenant_id}:{auth.user_id}:{key}"
            )
            await self.store._conversation(db, auth, body.conversation_id, lock=True)
            retired = await db.scalar(
                sa.select(deleted_schedule_keys.c.request_key).where(
                    self.store._scope(deleted_schedule_keys, auth),
                    deleted_schedule_keys.c.request_key == key,
                )
            )
            if retired is not None:
                raise IdempotencyConflict("Idempotency-Key belongs to a deleted schedule")
            existing = (
                (
                    await db.execute(
                        sa.select(schedules).where(
                            self.store._scope(schedules, auth), schedules.c.request_key == key
                        )
                    )
                )
                .mappings()
                .first()
            )
            if existing:
                if existing["request_fingerprint"] != fingerprint:
                    raise IdempotencyConflict()
                return await self._details(db, existing), False
            await attachments_db.resolve_files(db, auth, request["attachment_ids"])
            now = await self.now(db)
            owner = dict(
                tenant_id=auth.tenant_id, user_id=auth.user_id, conversation_id=body.conversation_id
            )
            task_id = new_id("task")
            await db.execute(
                tasks.insert().values(
                    **owner,
                    id=task_id,
                    instruction=body.instruction,
                    attachment_ids=request["attachment_ids"],
                    created_at=iso_utc(now),
                )
            )
            await attachments_db.snapshot_files(
                db, owner, task_files, task_id, request["attachment_ids"]
            )
            row = await self.insert_schedule(db, owner, task_id, request, key, fingerprint, now)
            return await self._details(db, row), True

    @staticmethod
    async def insert_schedule(db, owner, task_id, weekly, key, fingerprint, now):
        row = dict(
            **{field: owner[field] for field in ("tenant_id", "user_id", "conversation_id")},
            id=new_id("sched"),
            task_id=task_id,
            **{field: weekly[field] for field in ("weekday", "local_time", "timezone")},
            enabled=True,
            next_run_at=weekly_occurrence(weekly, now, future=True),
            disabled_reason=None,
            request_key=key,
            request_fingerprint=fingerprint,
            created_at=iso_utc(now),
        )
        await db.execute(schedules.insert().values(**row))
        return row

    async def list(self, auth):
        async with self.store.engine.connect() as connection:
            db = await connection.execution_options(isolation_level="REPEATABLE READ")
            await self.store._active_membership(db, auth)
            query = (
                sa.select(schedules)
                .where(self.store._scope(schedules, auth))
                .order_by(schedules.c.created_at, schedules.c.id)
            )
            return [await self._details(db, row) for row in (await db.execute(query)).mappings()]

    async def _lock_owned(self, db, auth, schedule_id):
        await self.store._active_membership(db, auth, lock=True)
        query = sa.select(schedules).where(
            self.store._scope(schedules, auth), schedules.c.id == schedule_id
        )
        row = self.store._resource((await db.execute(query)).mappings().first(), auth)
        await self.store._conversation(db, auth, row["conversation_id"], lock=True)
        return self.store._resource(
            (await db.execute(query.with_for_update())).mappings().first(), auth
        )

    async def edit(self, auth, schedule_id, body):
        async with self.store.transaction() as db:
            row = await self._lock_owned(db, auth, schedule_id)
            changes = body.model_dump(exclude_unset=True)
            instruction = changes.pop("instruction", None)
            if instruction is not None:
                await db.execute(
                    tasks.update()
                    .where(
                        tasks.c.id == row["task_id"],
                        self.store._scope(tasks, auth),
                    )
                    .values(instruction=instruction)
                )
            disable = changes.pop("enabled", None) is False
            changes = {name: value for name, value in changes.items() if value != row[name]}
            if disable and row["enabled"]:
                changes.update(enabled=False, next_run_at=None, disabled_reason="user_disabled")
            elif changes and row["enabled"]:
                changes["next_run_at"] = weekly_occurrence(
                    row | changes, await self.now(db), future=True
                )
            if changes:
                await db.execute(
                    schedules.update().where(schedules.c.id == schedule_id).values(**changes)
                )
                row.update(changes)
            return await self._details(db, row)

    async def delete(self, auth, schedule_id):
        async with self.store.transaction() as db:
            row = await self._lock_owned(db, auth, schedule_id)
            where = sa.and_(schedules.c.id == schedule_id, self.store._scope(schedules, auth))
            await self.store.record_deleted_schedule_keys(db, where)
            await db.execute(
                runs.update()
                .where(
                    runs.c.active_schedule_id == schedule_id,
                    runs.c.schedule_id == schedule_id,
                    self.store._scope(runs, auth),
                )
                .values(active_schedule_id=None)
            )
            await db.execute(schedules.delete().where(where))
            for table in (task_files, tasks):
                column = table.c.task_id if table is task_files else table.c.id
                await db.execute(
                    table.delete().where(
                        self.store._scope(table, auth),
                        column == row["task_id"],
                    )
                )

    @staticmethod
    async def _disable(db, row, reason):
        schedule_id = row["id"]
        await db.execute(
            schedules.update()
            .where(schedules.c.id == schedule_id)
            .values(enabled=False, next_run_at=None, disabled_reason=reason)
        )
        events = [
            dict(
                action="schedule_disabled",
                resource_type="schedule",
                resource_id=schedule_id,
                result="disabled",
                reason=reason,
                schedule_id=schedule_id,
            )
        ]
        await write_best_effort_events(db, row, events)

    async def attachment_ids(self, db, task):
        # 新任务保留用户确认的文件 ID，文件删除后仍能检测到授权失效。
        if task["attachment_ids"] is not None:
            return task["attachment_ids"]
        # A concurrent detach can have preserved the IDs since the task was loaded.
        selection = sa.func.coalesce(
            tasks.c.attachment_ids, attachments_db.legacy_task_attachment_ids()
        )
        return await db.scalar(sa.select(selection).where(tasks.c.id == task["id"])) or []

    async def _details(self, db, row):
        task = (
            (await db.execute(sa.select(tasks).where(tasks.c.id == row["task_id"])))
            .mappings()
            .one()
        )
        latest = (
            (
                await db.execute(
                    sa.select(runs.c.id, runs.c.state, runs.c.scheduled_for, runs.c.started_at)
                    .where(runs.c.schedule_id == row["id"])
                    .order_by(runs.c.scheduled_for.desc())
                    .limit(1)
                )
            )
            .mappings()
            .first()
        )
        return schedule_summary(row) | {
            "instruction": task["instruction"],
            "attachment_ids": await self.attachment_ids(db, task),
            "latest_run": (
                dict(latest) | {"scheduled_for": iso_utc(latest["scheduled_for"])}
                if latest
                else None
            ),
        }

    async def scan_page(self, limit):
        # The advisory lock serializes scans. This cursor only guides pagination.
        # Actual claiming rechecks the locked schedule in its own transaction.
        cursor = schedule_scan_cursor
        async with self.store.engine.begin() as db:
            stamp = sa.func.clock_timestamp() if self.clock is None else sa.literal(self.clock())
            now, at, sid = (
                await db.execute(sa.select(stamp, cursor.c.after_time, cursor.c.after_id))
            ).one()
            after = (at, sid) if at is not None else None
            rows = (await db.execute(self._due_query(now, limit, after))).all()
            if len(rows) == limit or after is not None:
                next_at, next_id = rows[-1] if len(rows) == limit else (None, None)
                await db.execute(cursor.update().values(after_time=next_at, after_id=next_id))
            return now, rows

    @staticmethod
    def _due_query(now, limit, after):
        query = (
            sa.select(schedules.c.next_run_at, schedules.c.id)
            .where(schedules.c.enabled, schedules.c.next_run_at <= now)
            .order_by(schedules.c.next_run_at, schedules.c.id)
            .limit(limit)
        )
        if after is not None:
            key = sa.tuple_(schedules.c.next_run_at, schedules.c.id)
            query = query.where(key > sa.tuple_(*after))
        return query

    async def due_candidates(self, now, *, limit, after=None):
        async with self.store.engine.connect() as db:
            return (await db.execute(self._due_query(now, limit, after))).all()

    async def claim_due(self, schedule_id, now):
        async with self.store.transaction() as db:
            due = sa.select(schedules).where(
                schedules.c.id == schedule_id,
                schedules.c.enabled,
                schedules.c.next_run_at <= now,
            )
            owner = (await db.execute(due)).mappings().first()
            if owner is None:
                return None
            auth = AuthContext(owner["user_id"], owner["tenant_id"], (owner["tenant_id"],))
            try:
                await self.store._active_membership(db, auth, lock=True)
            except AuthenticationError:
                row = (await db.execute(due.with_for_update())).mappings().first()
                if row is not None:
                    await self._disable(db, row, "membership_inactive")
                return None
            try:
                await self.store._conversation(db, auth, owner["conversation_id"], lock=True)
            except ResourceNotFound:
                return None
            # 编辑或删除可能在扫描读取候选后先提交，到期条件在锁内重读。
            row = (await db.execute(due.with_for_update())).mappings().first()
            if row is None:
                return None
            task = (
                (await db.execute(sa.select(tasks).where(tasks.c.id == row["task_id"])))
                .mappings()
                .one()
            )
            explicit = await self.attachment_ids(db, task)

            scheduled_for = weekly_occurrence(row, now, future=False)
            upcoming = weekly_occurrence(row, now, future=True)
            snapshot = {"instruction": task["instruction"], "timezone": row["timezone"]}
            if task["title"] is not None:
                snapshot["title"] = task["title"]
            run = await self.store.insert_queued_run(
                db,
                row,
                new_id("run"),
                "schedule",
                row["request_fingerprint"],
                explicit,
                task_id=row["task_id"],
                schedule_id=row["id"],
                scheduled_for=scheduled_for,
                task_snapshot=snapshot,
            )
            await db.execute(
                schedules.update().where(schedules.c.id == row["id"]).values(next_run_at=upcoming)
            )
            return run["id"]
