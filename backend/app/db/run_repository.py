"""Run lifecycle, leasing, recovery, cancellation, and terminal transitions."""

import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import sqlalchemy as sa

from app.auth import AuthContext
from app.contracts import TERMINAL_STATES, ModelResponse, RunError
from app.db import file_repository as attachments_db
from app.db import report_repository
from app.db.authorization_audit import write_best_effort_events
from app.db.chat_history import history_tip, next_history_seq
from app.db.execution import frozen_run_limits, interrupted
from app.db.outputs import result_text, save_answer
from app.db.primitives import iso_utc, public_error, run_origin, timestamp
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
    lock_expired_run,
    lock_next_conversation,
)
from app.db.schema import messages, run_events, run_files, runs, steps
from app.db.tool_batches import close_interrupted_batches

logger = logging.getLogger(__name__)


class RunRepositoryMixin:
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
        await attachments_db.snapshot_files(
            db, owner, run_files, run_id, file_ids, scheduled=trigger == "schedule"
        )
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

    async def _public_run_with_artifacts(self, db, auth, row):
        if row["state"] != "succeeded":
            return self.public_run(row, None)
        run_id = row["id"]
        products = await attachments_db.artifacts(db, auth, [run_id])
        return self.public_run(row, products.get(run_id))

    async def get_run(self, auth, run_id):
        async with self.engine.connect() as db:
            row = await self.owned_run(db, auth, run_id)
            return await self._public_run_with_artifacts(db, auth, row)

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
            return await self._public_run_with_artifacts(db, auth, row)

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
        products = await attachments_db.artifacts(db, auth, [row["id"] for row in rows])
        return [self.public_run(row, products.get(row["id"])) for row in rows]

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
            if not await self._execution_member_active(db, candidate):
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
                messages.c.published,
                runs.c.task_id.in_(attachments_db.dedicated_task_ids(auth, run["conversation_id"])),
            )
            .order_by(order.desc())
            .limit(1)
        )
        return await db.scalar(query)

    async def succeed_run(
        self, run, final_step_id, content, usage=None, step_usage=None, *, preflight=None
    ):
        lease = RunLease.from_run(run)
        async with self.engine.connect() as db:
            await self.require_lease(db, lease)
            expected, _, _ = await report_repository.manifest(db, run["id"])
        if expected:
            check_preflight = preflight if preflight is not None else self._report_preflight
            if check_preflight is None:
                raise interrupted()
            await check_preflight(expected)
        async with self.transaction() as db:
            # 和聊天提交、计划触发共用会话锁，只快照触发前已提交的消息。
            auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
            await self._conversation(db, auth, run["conversation_id"], lock=True)
            active = await self.require_lease(db, RunLease.from_run(run))
            final = (
                await db.execute(
                    sa.select(result_text(), steps.c.output_message_id).where(
                        steps.c.run_id == run["id"],
                        steps.c.id == final_step_id,
                        steps.c.kind == "model",
                        steps.c.state == "running",
                        ~sa.exists().where(
                            messages.c.run_id == run["id"],
                            messages.c.tool_calls.is_not(None),
                            messages.c.history_seq.is_(None),
                        ),
                    )
                )
            ).one_or_none()
            if final is None or not content or not content.strip():
                raise interrupted()
            if final.output is not None:
                saved = ModelResponse.model_validate_json(final.output)
                if saved.tool_calls or saved.text != content:
                    raise interrupted()
            now = timestamp()
            message_id = final.output_message_id or await save_answer(
                db, active, final_step_id, ModelResponse(text=content), step_usage
            )
            changed = await db.execute(
                messages.update()
                .where(
                    messages.c.id == message_id,
                    messages.c.source_step_id == final_step_id,
                    messages.c.history_seq.is_(None),
                    messages.c.role == "assistant",
                    messages.c.tool_calls.is_(None),
                )
                .values(published=True, history_seq=await next_history_seq(db))
            )
            if not changed.rowcount:
                raise interrupted()
            await self._finish_step(db, run["id"], final_step_id, "succeeded", usage=step_usage)
            selected, publish, leftovers = await report_repository.manifest(
                db, run["id"], lock=True
            )
            if expected != selected:
                raise interrupted()
            await attachments_db.delete_reports(db, leftovers)
            publish_report = self._report_publisher or report_repository.publish_locked
            for row in publish:
                await publish_report(db, row)
            await self.require_lease(db, lease)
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
            for row in sorted(publish, key=lambda r: (r["created_at"], r["id"])):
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
            steps.c.output_message_id.is_(None),
            steps.c.execution["read_only"].as_boolean().is_not(True),
        )
        publishing = sa.exists().where(
            *active,
            steps.c.kind == "model",
            steps.c.output_message_id.is_not(None),
        ) & attachments_db.has_staged_report(run_id)
        return await db.scalar(sa.select(tool_unknown | publishing))

    async def _fail_locked(self, db, row, error: RunError | None, prefix=None):
        run_id = row["id"]
        state = "cancelled" if row["cancel_requested_at"] is not None else "failed"
        error = None if state == "cancelled" else error
        timed_out = error is not None and error.code == EXECUTION_TIMEOUT.code
        unresolved_effect = False
        if timed_out:
            if not await self._execution_member_active(db, row):
                error = MEMBERSHIP_INACTIVE
            else:
                unresolved_effect = await self._deadline_effect_unresolved(db, run_id)
        now = timestamp()
        # Batch closure finalizes pending tools. Capture their declaration order
        # first, so a denial before dispatch can name the next unstarted tool.
        unfinished = (
            await db.execute(
                sa.select(steps.c.id, steps.c.state)
                .where(steps.c.run_id == run_id, steps.c.state.in_(("running", "pending")))
                .order_by(steps.c.position)
            )
        ).all()
        active_steps = [sid for sid, status in unfinished if status == "running"]
        await close_interrupted_batches(db, row, state, error)
        partial = await self._interrupted_message(db, row, now, prefix)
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
        await attachments_db.discard_run_reports(db, run_id)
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
            and await self._execution_member_active(db, row)
        )
        followup = await self.finish_chat_inputs(db, row, transfer=transfer)
        data = dict(state=state, error=public_error(error.model_dump() if error else None))
        if partial:
            data["message_id"] = partial
        if followup:
            data["followup_run_id"] = followup
        effect = await self._event(db, run_id, "run.finished", data)
        if error and error.code in {"membership_inactive", "context_file_access_revoked"}:
            denied_step = (
                active_steps[-1]
                if active_steps
                else next((sid for sid, status in unfinished if status == "pending"), None)
            )
            await write_best_effort_events(
                db,
                row,
                [
                    dict(
                        action="run_denied",
                        resource_type="run",
                        resource_id=run_id,
                        result="failed",
                        reason=error.code,
                        run_id=run_id,
                        step_id=denied_step,
                        event_seq=effect["seq"],
                    )
                ],
            )
        return followup
