from typing import Literal

import sqlalchemy as sa
from pydantic import Field, model_validator

from app.agent.tools import ToolDefinition
from app.auth import AuthContext
from app.contracts import StrictModel, failure
from app.db import file_repository as attachments_db
from app.db.execution import interrupted
from app.db.file_access import attachable_document, readable_file
from app.db.schema import conversations, files, run_files, schedules, steps, task_proposals
from app.db.store import IdempotencyConflict, iso_utc, new_id, timestamp
from app.schedules import Instruction, LocalTime, Timezone, Weekday, weekly_occurrence
from app.tasks import Attachments, TaskConflict, Title, fingerprint
from app.workspace.io import FileError

ProposalStatus = Literal["pending", "confirmed", "rejected"]


class Weekly(StrictModel):
    weekday: Weekday
    local_time: LocalTime
    timezone: Timezone


class ProposalParameters(StrictModel):
    title: Title
    instruction: Instruction
    attachment_ids: Attachments = Field(default_factory=list)
    mode: Literal["immediate", "weekly"]
    weekly: Weekly | None = None

    @model_validator(mode="after")
    def check_mode(self):
        if (self.mode == "weekly") != (self.weekly is not None):
            raise ValueError("Weekly parameters are required only in weekly mode")
        return self


class ProposalRevision(StrictModel):
    revision: int = Field(ge=1, le=2**31 - 1)


class ProposalEdit(ProposalRevision):
    parameters: ProposalParameters


class ProposalResult(StrictModel):
    proposal_id: str
    status: ProposalStatus
    parameters: ProposalParameters


def normalized(body):
    return body.model_dump(exclude_none=True) | {"attachment_ids": sorted(set(body.attachment_ids))}


class TaskProposalService:
    def __init__(self, service):
        self.service, self.store, self.schedules = service, service.store, service.schedules

    async def _files(self, db, auth, ids, source_run_id=None, *, check_membership=True):
        await self.service.tasks.validate_attachments(
            db, auth, ids, check_membership=check_membership
        )
        if source_run_id and ids:
            allowed = await db.scalars(
                sa.select(run_files.c.file_id).where(
                    self.store._scope(run_files, auth),
                    run_files.c.run_id == source_run_id,
                    run_files.c.file_id.in_(ids),
                )
            )
            if set(allowed) != set(ids):
                raise TaskConflict(
                    "task_file_unavailable", "A file is outside the source Run's attachments"
                )

    async def _insert_proposal(self, db, auth, parameters, digest, **source):
        row = dict(
            id=new_id("proposal"),
            tenant_id=auth.tenant_id,
            user_id=auth.user_id,
            parameters=parameters,
            request_fingerprint=digest,
            revision=1,
            status="pending",
            created_at=timestamp(),
            **source,
        )
        return (
            (await db.execute(task_proposals.insert().values(**row).returning(task_proposals)))
            .mappings()
            .one()
        )

    async def propose_from_tool(self, body, context, *, verify_only=False):
        auth = AuthContext(context.user_id, context.tenant_id, (context.tenant_id,))
        parameters = normalized(body)
        digest = fingerprint(parameters)
        async with self.store.transaction() as db:
            await self.store.lock_membership_key(db, auth)
            run = self.store._resource(
                await self.store.require_lease(db, context.require_lease()), auth
            )
            step = (
                (
                    await db.execute(
                        sa.select(steps).where(
                            self.store._scope(steps, auth),
                            steps.c.id == context.step_id,
                            steps.c.run_id == run["id"],
                            steps.c.kind == "tool",
                            steps.c.tool_name == "create_task",
                            steps.c.tool_call_id == context.tool_call_id,
                        )
                    )
                )
                .mappings()
                .first()
            )
            self.store._resource(step, auth)
            previous = (
                (
                    await db.execute(
                        sa.select(task_proposals).where(
                            self.store._scope(task_proposals, auth),
                            task_proposals.c.source_run_id == run["id"],
                            task_proposals.c.tool_call_id == context.tool_call_id,
                        )
                    )
                )
                .mappings()
                .first()
            )
            if previous is not None:
                if (
                    previous["request_fingerprint"] != digest
                    or previous["source_step_id"] != step["id"]
                ):
                    raise IdempotencyConflict()
                row = previous
            else:
                if verify_only:
                    return None
                if step["state"] != "running":
                    raise TaskConflict("task_source_inactive", "The source tool call is inactive")
                await self._files(
                    db, auth, parameters["attachment_ids"], run["id"], check_membership=False
                )
                row = await self._insert_proposal(
                    db,
                    auth,
                    parameters,
                    digest,
                    source_conversation_id=run["conversation_id"],
                    source_run_id=run["id"],
                    source_step_id=step["id"],
                    tool_call_id=context.tool_call_id,
                )
                await self.store._event(
                    db, run["id"], "task.proposed", {"proposal_id": row["id"]}, step["id"]
                )
            return ProposalResult(proposal_id=row["id"], status="pending", parameters=parameters)

    async def _proposal(self, db, auth, proposal_id, *, lock=False):
        query = sa.select(task_proposals).where(
            self.store._scope(task_proposals, auth),
            task_proposals.c.id == proposal_id,
        )
        if lock:
            query = query.with_for_update()
        return self.store._resource((await db.execute(query)).mappings().first(), auth)

    async def _proposal_details(self, db, auth, row, *, choices=False):
        parameters = row["parameters"]
        ids = parameters["attachment_ids"]
        query = sa.select(
            files.c.id, files.c.name, attachable_document().label("attachable")
        ).where(readable_file(auth), files.c.id.in_(ids))
        if row["status"] == "pending" and row["source_run_id"]:
            query = query.join(run_files, run_files.c.file_id == files.c.id).where(
                self.store._scope(run_files, auth), run_files.c.run_id == row["source_run_id"]
            )
        visible = (await db.execute(query)).all() if ids else []
        names = {item.id: item.name for item in visible}
        readable = {item.id for item in visible if item.attachable}
        detail = {
            key: row[key]
            for key in (
                "id",
                "status",
                "revision",
                "parameters",
                "created_at",
                "source_conversation_id",
                "source_run_id",
            )
        }
        detail["attachments"] = [
            {"id": file_id, "name": names.get(file_id), "available": file_id in readable}
            for file_id in ids
        ]
        if choices and row["status"] == "pending" and row["source_run_id"]:
            authorized = await attachments_db.run_inputs(db, auth, row["source_run_id"])
            detail["available_attachments"] = [
                {"id": item["id"], "name": item["name"]} for item in authorized
            ]
        detail["next_run_at"] = None
        if row["result"]:
            detail.update(row["result"])
            detail["target_available"] = bool(
                await db.scalar(
                    sa.select(conversations.c.id).where(
                        self.store._scope(conversations, auth),
                        conversations.c.id == detail["conversation_id"],
                    )
                )
            )
            if detail.get("schedule_id"):
                upcoming = await db.scalar(
                    sa.select(schedules.c.next_run_at).where(
                        self.store._scope(schedules, auth),
                        schedules.c.id == detail["schedule_id"],
                    )
                )
                detail["next_run_at"] = iso_utc(upcoming) if upcoming else None
        elif row["status"] == "pending" and parameters["mode"] == "weekly":
            detail["next_run_at"] = iso_utc(
                weekly_occurrence(parameters["weekly"], await self.schedules.now(db), future=True)
            )
        return detail

    async def get_proposal(self, auth, proposal_id):
        async with self.store.engine.connect() as db:
            return await self._proposal_details(
                db, auth, await self._proposal(db, auth, proposal_id), choices=True
            )

    async def list_proposals(self, auth, conversation_id, status):
        async with self.store.engine.connect() as db:
            query = sa.select(task_proposals).where(self.store._scope(task_proposals, auth))
            if conversation_id is not None:
                await self.store._conversation(db, auth, conversation_id)
                query = query.where(task_proposals.c.source_conversation_id == conversation_id)
            if status is not None:
                query = query.where(task_proposals.c.status == status)
            rows = (
                await db.execute(query.order_by(task_proposals.c.created_at, task_proposals.c.id))
            ).mappings()
            return [await self._proposal_details(db, auth, row) for row in rows]

    @staticmethod
    def _check_revision(row, revision):
        if row["revision"] != revision:
            raise TaskConflict(
                "task_proposal_revision", "The proposal was edited. Review its current revision"
            )

    async def edit_proposal(self, auth, proposal_id, body):
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            row = await self._proposal(db, auth, proposal_id, lock=True)
            self._check_revision(row, body.revision)
            if row["status"] != "pending":
                raise TaskConflict(
                    "task_proposal_resolved", "The proposal has already been handled"
                )
            parameters = normalized(body.parameters)
            await self._files(db, auth, parameters["attachment_ids"], row["source_run_id"])
            changes = dict(parameters=parameters, revision=row["revision"] + 1)
            await db.execute(
                task_proposals.update().where(task_proposals.c.id == proposal_id).values(**changes)
            )
            return await self._proposal_details(db, auth, row | changes, choices=True)

    async def resolve_proposal(self, auth, proposal_id, revision, status):
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            row = await self._proposal(db, auth, proposal_id, lock=True)
            self._check_revision(row, revision)
            if row["status"] != status:
                if row["status"] != "pending":
                    raise TaskConflict(
                        "task_proposal_resolved", "The proposal has already been handled"
                    )
                changes = {"status": status}
                if status == "confirmed":
                    changes["result"] = await self._confirm(db, auth, row)
                await db.execute(
                    task_proposals.update()
                    .where(task_proposals.c.id == proposal_id)
                    .values(**changes)
                )
                row = row | changes
            return await self._proposal_details(db, auth, row)

    async def _confirm(self, db, auth, row):
        body = ProposalParameters.model_validate(row["parameters"])
        await self._files(db, auth, body.attachment_ids, row["source_run_id"])
        target = await self.store.insert_conversation(db, auth)
        task = await self.service.tasks.insert_task(
            db, target, body.title, body.instruction, body.attachment_ids
        )
        result = dict(task_id=task["id"], conversation_id=target["id"])
        if body.weekly is not None:
            plan = await self.schedules.insert_schedule(
                db,
                task,
                task["id"],
                body.weekly.model_dump(),
                new_id("internal"),
                fingerprint(row["parameters"]),
                await self.schedules.now(db),
            )
            result["schedule_id"] = plan["id"]
        else:
            run = await self.service.tasks.queue_task(
                db,
                task,
                body.attachment_ids,
                fingerprint(row["parameters"]),
            )
            result["run_id"] = run["id"]
        return result


def register_create_task(registry, service):
    async def create_task(arguments, context):
        try:
            return await service.propose_from_tool(arguments, context)
        except (
            TaskConflict,
            FileError,
        ) as exc:
            raise failure(
                "tool_error",
                getattr(exc, "code", "task_proposal_unavailable"),
                "Could not save the task proposal with these inputs",
                "runtime",
                tool_result=getattr(exc, "code", None)
                not in {
                    "task_source_inactive",
                    "task_file_unavailable",
                },
            ) from exc

    async def verify_task(arguments, context):
        try:
            return await service.propose_from_tool(arguments, context, verify_only=True)
        except IdempotencyConflict as exc:
            raise interrupted() from exc

    registry.register(
        ToolDefinition(
            name="create_task",
            description=(
                "Propose a weekly schedule only when the user requests recurring work. "
                "Complete one-time work such as comparing documents in the current conversation. "
                "Write self-contained instructions and identify chosen Run documents "
                "(PDFs or published Markdown reports) by name and ID. Use weekly mode. "
                "Ask about missing timing or "
                "IANA timezone and explain unsupported frequencies. Tell the user that the "
                "draft awaits their confirmation in the UI. Answer ordinary questions in chat."
            ),
            input_model=ProposalParameters,
            output_model=ProposalResult,
            handler=create_task,
            metadata={"error_prefix": "task_proposal"},
            recover=verify_task,
            required_receipt=lambda args: ProposalResult(
                proposal_id="proposal_" + "0" * 32, status="pending", parameters=args
            ).model_dump(),
        )
    )
