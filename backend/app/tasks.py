import hashlib
from typing import Annotated

import sqlalchemy as sa
from pydantic import Field, StringConstraints, model_validator

from app.contracts import TERMINAL_STATES, FileId, StrictModel
from app.db import file_repository as attachments_db
from app.db.file_access import PDF_TYPE
from app.db.schema import schedules, task_files, task_run_requests, tasks
from app.db.store import IdempotencyConflict, ResourceNotFound, encode, iso_utc, new_id
from app.schedules import Instruction, schedule_summary
from app.workspace.io import FileError

Title = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
Attachments = Annotated[list[FileId], Field(max_length=12)]


class TaskPatch(StrictModel):
    title: Title | None = None
    instruction: Instruction | None = None
    attachment_ids: Attachments | None = None

    @model_validator(mode="after")
    def check_fields(self):
        if not self.model_fields_set or any(
            getattr(self, field) is None for field in self.model_fields_set
        ):
            raise ValueError("Specify at least one non-null change")
        return self


class TaskConflict(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def fingerprint(request):
    return hashlib.sha256(encode(request).encode()).hexdigest()


class TaskService:
    def __init__(self, service):
        self.service, self.store, self.schedules = service, service.store, service.schedules

    async def validate_attachments(self, db, auth, ids, *, check_membership=True):
        try:
            attachments = await attachments_db.resolve_files(
                db, auth, ids, check_membership=check_membership
            )
        except ResourceNotFound as exc:
            raise TaskConflict("task_file_unavailable", "A selected file is unavailable") from exc
        if any(attachment["media_type"] != PDF_TYPE for attachment in attachments):
            raise FileError(422, "task_attachment_type", "Task attachments must be PDF documents")

    async def insert_task(self, db, target, title, instruction, attachment_ids):
        task = dict(
            tenant_id=target["tenant_id"],
            user_id=target["user_id"],
            conversation_id=target["id"],
            id=new_id("task"),
            title=title,
            instruction=instruction,
            attachment_ids=attachment_ids,
            created_at=target["created_at"],
        )
        await db.execute(tasks.insert().values(**task))
        await attachments_db.snapshot_files(db, task, task_files, task["id"], attachment_ids)
        return task

    async def _task(self, db, auth, task_id):
        query = sa.select(tasks).where(self.store._scope(tasks, auth), tasks.c.id == task_id)
        return self.store._resource((await db.execute(query)).mappings().first(), auth)

    async def _task_details(self, db, auth, task):
        plan = (
            (
                await db.execute(
                    sa.select(schedules).where(
                        self.store._scope(schedules, auth),
                        schedules.c.task_id == task["id"],
                    )
                )
            )
            .mappings()
            .first()
        )
        return {
            **{key: task[key] for key in ("id", "conversation_id", "instruction", "created_at")},
            "title": task["title"] or " ".join(task["instruction"].split())[:60],
            "attachment_ids": await self.schedules.attachment_ids(db, task),
            "schedule": schedule_summary(plan) if plan else None,
        }

    async def conversation_tasks(self, auth, conversation_id=None):
        async with self.store.engine.connect() as db:
            query = sa.select(tasks).where(self.store._scope(tasks, auth))
            if conversation_id is not None:
                query = query.where(tasks.c.conversation_id == conversation_id)
            rows = (
                await db.execute(query.order_by(tasks.c.created_at.desc(), tasks.c.id))
            ).mappings()
            return [await self._task_details(db, auth, row) for row in rows]

    async def get_task(self, auth, task_id):
        async with self.store.engine.connect() as connection:
            db = await connection.execution_options(isolation_level="REPEATABLE READ")
            task = await self._task(db, auth, task_id)
            detail = await self._task_details(db, auth, task)
            detail["runs"] = await self.store.list_task_runs(db, auth, task_id=task_id)
            return detail

    async def edit_task(self, auth, task_id, body):
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            task = await self._task(db, auth, task_id)
            await self.store._conversation(db, auth, task["conversation_id"], lock=True)
            # 计划删除同样先拿会话锁，拿到锁后重读，避免用已删除的任务继续写入。
            task = await self._task(db, auth, task_id)
            changes = body.model_dump(exclude_unset=True)
            if "attachment_ids" in changes:
                ids = changes["attachment_ids"] = sorted(set(changes["attachment_ids"]))
                await self.validate_attachments(db, auth, ids)
                await db.execute(
                    task_files.delete().where(
                        self.store._scope(task_files, auth), task_files.c.task_id == task_id
                    )
                )
                await attachments_db.snapshot_files(db, task, task_files, task_id, ids)
            await db.execute(tasks.update().where(tasks.c.id == task_id).values(**changes))
            return await self._task_details(db, auth, task | changes)

    async def queue_task(self, db, task, ids, digest):
        snapshot = {"instruction": task["instruction"]}
        if task["title"] is not None:
            snapshot["title"] = task["title"]
        return await self.store.insert_queued_run(
            db,
            task,
            new_id("run"),
            "task",
            digest,
            ids,
            task_id=task["id"],
            task_snapshot=snapshot,
        )

    async def submit_task_run(self, auth, source_id, key, *, rerun=False):
        operation = "rerun" if rerun else "task_run"
        digest = fingerprint({"source_id": source_id})
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            await self.store.advisory_lock(
                db, f"task_run:{auth.tenant_id}:{auth.user_id}:{operation}:{key}"
            )
            previous = (
                (
                    await db.execute(
                        sa.select(task_run_requests).where(
                            self.store._scope(task_run_requests, auth),
                            task_run_requests.c.operation == operation,
                            task_run_requests.c.key == key,
                        )
                    )
                )
                .mappings()
                .first()
            )
            if previous is not None:
                if previous["request_fingerprint"] != digest:
                    raise IdempotencyConflict()
                row = await self.store.owned_run(db, auth, previous["run_id"])
            else:
                row = await (
                    self._rerun(db, auth, source_id, digest)
                    if rerun
                    else self._run_now(db, auth, source_id, digest)
                )
                await db.execute(
                    task_run_requests.insert().values(
                        tenant_id=auth.tenant_id,
                        user_id=auth.user_id,
                        operation=operation,
                        key=key,
                        request_fingerprint=digest,
                        run_id=row["id"],
                    )
                )
        return {
            "run_id": row["id"],
            "state": row["state"],
            "conversation_id": row["conversation_id"],
        }

    async def _run_now(self, db, auth, task_id, digest):
        task = await self._task(db, auth, task_id)
        await self.store._conversation(db, auth, task["conversation_id"], lock=True)
        # 计划删除并发提交时，锁内重读确认任务仍然存在。
        task = await self._task(db, auth, task_id)
        ids = await self.schedules.attachment_ids(db, task)
        await self.validate_attachments(db, auth, ids)
        return await self.queue_task(db, task, ids, digest)

    async def _rerun(self, db, auth, run_id, digest):
        original = await self.store.owned_run(db, auth, run_id)
        await self.store._conversation(db, auth, original["conversation_id"], lock=True)
        if original["task_id"] is None or original["state"] not in TERMINAL_STATES:
            raise TaskConflict("task_rerun_unavailable", "Only completed task runs can be rerun")
        if original["history_cutoff"] is None:
            raise TaskConflict("task_rerun_unavailable", "The original run has no frozen history")
        ids = original["snapshot_attachment_ids"]
        await self.validate_attachments(db, auth, ids)
        snapshot = dict(original["task_snapshot"])
        if original["scheduled_for"] is not None:
            snapshot["scheduled_for"] = iso_utc(original["scheduled_for"])
        return await self.store.insert_queued_run(
            db,
            original,
            new_id("run"),
            "rerun",
            digest,
            ids,
            task_id=original["task_id"],
            task_snapshot=snapshot,
            history_cutoff=original["history_cutoff"],
            rerun_of_run_id=run_id,
        )
