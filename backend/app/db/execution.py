import json
import logging
from datetime import datetime, timedelta

import sqlalchemy as sa

from app.agent.tool_loop import LOOP_VERSION, LOOP_WINDOW, MAX_PERIOD
from app.auth import AuthContext
from app.contracts import (
    ExecutionError,
    ModelResponse,
    failure,
)
from app.db import snapshots
from app.db.authorization_audit import file_audit_id, write_best_effort_events, write_event
from app.db.outputs import result_text, save_answer
from app.db.run_lease import MEMBERSHIP_INACTIVE, RunLease, database_now, execution_member_active
from app.db.schema import messages, run_events, runs, steps

logger = logging.getLogger(__name__)


def interrupted():
    return failure("internal", "worker_interrupted", "执行中断", "runtime")


def current_attempt_error(step):
    errors = step["retry_errors"] if step else None
    if errors and errors[-1]["attempt"] == step["attempt"]:
        return errors[-1]
    return None


def frozen_run_limits(settings, *, has_deadline):
    names = (
        "max_iterations",
        "max_tool_calls",
        "max_output_chars",
        "step_attempts",
        "retry_base",
        "retry_cap",
        "retry_wait",
    )
    limits = {name: getattr(settings, name) for name in names}
    if not has_deadline or settings.loop_mode == "observe":
        limits["max_iterations"] = limits["max_iterations"] or 8
        limits["max_tool_calls"] = limits["max_tool_calls"] or 4
    if has_deadline:
        limits["loop_policy"] = dict(
            version=LOOP_VERSION,
            mode=settings.loop_mode,
            window=LOOP_WINDOW,
            max_period=MAX_PERIOD,
        )
    return limits


class RunExecution:
    def __init__(self, store, run):
        self.store, self.run = store, run
        self.lease = RunLease.from_run(run)
        self.auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))

    async def initialize(self, settings):
        async with self.store.transaction() as db:
            run = await self.store.require_lease(db, self.lease)
            if run["execution_limits"]:
                return run["execution_limits"]
            limits = frozen_run_limits(settings, has_deadline=run["execution_deadline"] is not None)
            await db.execute(
                runs.update().where(runs.c.id == self.lease.run_id).values(execution_limits=limits)
            )
            return limits

    async def load_steps(self):
        async with self.store.engine.connect() as db:
            rows = await db.execute(
                sa.select(steps, result_text())
                .where(steps.c.run_id == self.lease.run_id, self.store._scope(steps, self.auth))
                .order_by(steps.c.position)
            )
            return [dict(row) for row in rows.mappings()]

    async def check_current(self):
        async with self.store.transaction() as db:
            await self.store.require_lease(db, self.lease)

    async def authorize_summary(self):
        async with self.store.transaction() as db:
            run = await self.store.require_lease(db, self.lease)
            if not await execution_member_active(db, run):
                raise ExecutionError(MEMBERSHIP_INACTIVE)

    async def note_recovery(self, step_id, outcome):
        if not self.run.get("recovery_seq"):
            return
        async with self.store.transaction() as db:
            await self.store.require_lease(db, self.lease)
            await self._recovery_event(db, step_id, outcome)

    async def _recovery_event(self, db, step_id, outcome):
        await self.store._event(
            db,
            self.lease.run_id,
            "run.recovery_result",
            {"recovery_seq": self.run["recovery_seq"], "outcome": outcome},
            step_id,
        )

    def _step(self, step_id, *, pending=False):
        return sa.and_(
            steps.c.id == step_id,
            steps.c.run_id == self.lease.run_id,
            self.store._scope(steps, self.auth),
            steps.c.state.in_(("running", "pending")) if pending else steps.c.state == "running",
        )

    async def accept_model(self, context, iteration):
        return await snapshots.accept(self, context, iteration)

    async def restore_admission(self, context, step_id):
        async with self.store.engine.connect() as db:
            step = (await db.execute(sa.select(steps).where(self._step(step_id)))).mappings().one()
            if not step["inputs_accepted"] or step["execution"] is not None:
                raise interrupted()
            context.history.repository.step_id = step_id
            admission = step["input_state"]
            base = context.history.repository.base
            if not base or step["base_version"] != base["version"]:
                raise interrupted()
            context.resumed_compaction = step["base_version"] != admission["start_version"]
            parts = await snapshots.read_parts(
                db, self.run["id"], [admission["current_state"], admission.get("summary_state")]
            )
            state = parts[admission["current_state"]]
            summary = parts.get(admission.get("summary_state"), {"summary_attempted": []})
            items = await snapshots.read_current(db, self.run, step, state)
            context.restore_batch(None, items, dict(state, **summary))
        await context._refresh_inventory()

    async def checkpoint_model(self, step_id, request, context, *, replaces=None):
        parts = snapshots.Parts()
        manifest = snapshots.freeze_view(request, context, parts)
        if replaces:
            manifest["replaces_step_id"] = replaces

        async def freeze(db):
            run = await self.store.require_lease(db, self.lease)
            if not await execution_member_active(db, run):
                raise ExecutionError(MEMBERSHIP_INACTIVE)
            await parts.save(db, run)
            changed = await db.execute(
                steps.update()
                .where(
                    self._step(step_id),
                    steps.c.kind == "model",
                    steps.c.inputs_accepted,
                    steps.c.base_version == context.history.repository.base["version"],
                    steps.c.execution.is_(None),
                    steps.c.parent_step_id.is_not_distinct_from(replaces),
                )
                .values(execution=manifest)
            )
            if not changed.rowcount:
                raise interrupted()
            await self.store.require_lease(db, self.lease)

        try:
            await self.store.run_retryable_transaction("checkpoint_model", freeze)
        except (sa.exc.DBAPIError, OSError, TimeoutError):
            async with self.store.engine.connect() as db:
                await self.store.require_lease(db, self.lease)
                saved = await db.scalar(sa.select(steps.c.execution).where(self._step(step_id)))
            if saved != json.loads(json.dumps(manifest)):
                raise

    async def record_context_stats(
        self, step_id, stats, redactions, *, allowed, missing_schedule_files=()
    ):
        async with self.store.transaction() as db:
            await self.store.require_lease(db, self.lease)
            previous = (
                await db.execute(
                    sa.select(run_events.c.seq, run_events.c.payload["data"].label("data"))
                    .where(
                        run_events.c.run_id == self.lease.run_id,
                        run_events.c.payload["step_id"].astext == step_id,
                        run_events.c.payload["type"].astext == "context.stats",
                    )
                    .order_by(run_events.c.seq.desc())
                    .limit(1)
                )
            ).first()
            seq = (
                previous.seq
                if previous and previous.data == stats
                else (
                    await self.store._event(db, self.lease.run_id, "context.stats", stats, step_id)
                )["seq"]
            )
            attempt, registrations, frozen_files = (
                await db.execute(
                    sa.select(
                        steps.c.attempt, steps.c.attempt_registrations, steps.c.execution["files"]
                    ).where(self._step(step_id))
                )
            ).one()
            if registrations:
                delta = dict(
                    stats_seq=seq,
                    removed_files=sorted(set(frozen_files or []) - allowed),
                    redacted=[mid or source or call for mid, source, call, _ in redactions],
                    missing_schedule_files=sorted(missing_schedule_files),
                )
                await db.execute(
                    steps.update()
                    .where(self._step(step_id))
                    .values(
                        attempt_registrations=[
                            *registrations[:-1],
                            dict(registrations[-1], send=delta),
                        ]
                    )
                )
            if missing_schedule_files:
                await write_best_effort_events(
                    db,
                    self.run,
                    [
                        dict(
                            action="context_redacted",
                            resource_type="file",
                            resource_id=file_audit_id(file_id),
                            result="replaced",
                            reason="schedule_attachment_unavailable",
                            schedule_id=self.run["schedule_id"],
                            run_id=self.lease.run_id,
                            step_id=step_id,
                            attempt=attempt,
                            event_seq=seq,
                        )
                        for file_id in sorted(missing_schedule_files)
                    ],
                )
            if redactions:
                await self._record_redactions(db, step_id, attempt, seq, redactions)

    async def record_summary_redactions(self, step_id, attempt, redactions):
        async with self.store.transaction() as db:
            await self.store.require_lease(db, self.lease)
            if not await db.scalar(sa.select(steps.c.id).where(self._step(step_id))):
                raise interrupted()
            event = await self.store._event(
                db,
                self.lease.run_id,
                "context.summary_redacted",
                {"attempt": attempt, "count": len(redactions)},
                step_id,
            )
            await self._record_redactions(db, step_id, attempt, event["seq"], redactions)

    async def _record_redactions(self, db, step_id, attempt, seq, redactions):
        # Historical ids travel with the frozen request. Only a current-Run
        # result can be resolved by its Run-local call id.
        current = {call for mid, _, call, _ in redactions if mid is None}
        sources = {}
        if current:
            rows = await db.execute(
                sa.select(steps.c.tool_call_id, messages.c.id, steps.c.id)
                .join(messages, messages.c.source_step_id == steps.c.id)
                .where(
                    steps.c.run_id == self.lease.run_id,
                    steps.c.tool_call_id.in_(current),
                    messages.c.role == "tool",
                    self.store._scope(messages, self.auth),
                )
            )
            sources = {call: (mid, source) for call, mid, source in rows}
        for mid, source, call, file_id in redactions:
            if mid is None:
                if call not in sources:
                    raise interrupted()
                mid, source = sources[call]
            await write_event(
                db,
                self.run,
                action="context_redacted",
                resource_type="file",
                resource_id=file_id,
                result="replaced",
                reason="file_access_revoked",
                run_id=self.lease.run_id,
                step_id=step_id,
                attempt=attempt,
                source_message_id=mid,
                change_id=source,
                event_seq=seq,
            )

    async def restore_model(self, step, rows, *, context=None):
        try:
            async with self.store.engine.connect() as db:
                request, current, manifest = await snapshots.restore_view(db, self.run, step)
            if context is not None:
                context.restore_batch(request, current, manifest)
            return request, current
        except (KeyError, ValueError, TypeError) as exc:
            raise interrupted() from exc

    async def reserve_context_replacement(self, step_id, error):
        async with self.store.transaction() as db:
            run = await self.store.require_lease(db, self.lease)
            if not await execution_member_active(db, run):
                raise ExecutionError(MEMBERSHIP_INACTIVE)
            source = (
                (await db.execute(sa.select(steps).where(self._step(step_id)))).mappings().first()
            )
            if (
                source is None
                or source["kind"] != "model"
                or source["parent_step_id"] is not None
                or source["output_message_id"] is not None
                or source["execution"] is None
                or source["first_output_at"] is not None
                or await db.scalar(sa.select(self._step_event_exists(step_id, "message.delta")))
                or await db.scalar(sa.select(sa.exists().where(steps.c.parent_step_id == step_id)))
            ):
                return False
            await self.store._finish_step(db, self.lease.run_id, step_id, "failed", error)
            replacement = await self.store._insert_step(
                db,
                run,
                "model",
                source["iteration"] + 1,
                parent_step_id=step_id,
            )
            await db.execute(
                steps.update()
                .where(steps.c.id == replacement)
                .values(
                    base_version=source["base_version"],
                    inputs_accepted=True,
                    input_message_ids=[],
                    increment_through=source["increment_through"],
                    input_state=source["input_state"],
                )
            )
            return True

    def _step_event_exists(self, step_id, event_type):
        return sa.exists().where(
            run_events.c.run_id == self.lease.run_id,
            self.store._scope(run_events, self.auth),
            run_events.c.payload["step_id"].astext == step_id,
            run_events.c.payload["type"].astext == event_type,
        )

    async def reflow_was_started(self, step_id):
        async with self.store.engine.connect() as db:
            return await db.scalar(
                sa.select(self._step_event_exists(step_id, "context.reflow_started"))
            )

    async def sent_input_estimate(self, step_id):
        async with self.store.engine.connect() as db:
            return await db.scalar(
                sa.select(run_events.c.payload["data"]["estimated_input_tokens"].as_integer())
                .where(
                    run_events.c.run_id == self.lease.run_id,
                    run_events.c.payload["step_id"].astext == step_id,
                    run_events.c.payload["type"].astext == "context.stats",
                )
                .order_by(run_events.c.seq.desc())
                .limit(1)
            )

    async def output_attempted(self, step_id):
        async with self.store.engine.connect() as db:
            return await db.scalar(
                sa.select(
                    sa.case(
                        (steps.c.first_output_at.is_not(None), True),
                        else_=self._step_event_exists(step_id, "message.delta"),
                    ),
                ).where(self._step(step_id))
            )

    async def begin_attempt(self, step_id, max_attempts):
        async with self.store.transaction() as db:
            run = await self.store.require_lease(db, self.lease)
            step = (
                (await db.execute(sa.select(steps).where(self._step(step_id, pending=True))))
                .mappings()
                .one()
            )
            if (
                step["execution"] is None
                or step["output_message_id"] is not None
                or step["first_output_at"] is not None
            ):
                raise interrupted()
            if step["attempt_token"] is not None:
                if step["not_before"] is None and current_attempt_error(step) is not None:
                    return None, 0
                if step["attempt"] >= max_attempts:
                    return None, 0
            now = await database_now(db)
            if step["not_before"] is not None:
                remaining = (step["not_before"] - now).total_seconds()
                if remaining > 0:
                    return None, remaining
            if not await execution_member_active(db, run):
                raise ExecutionError(MEMBERSHIP_INACTIVE)
            starting = step["state"] == "pending"
            attempt = 1 if starting else step["attempt"] + int(step["attempt_token"] is not None)
            await db.execute(
                steps.update()
                .where(self._step(step_id, pending=True))
                .values(
                    state="running",
                    started_at=now.isoformat() if starting else step["started_at"],
                    attempt=attempt,
                    attempt_token=self.lease.token,
                    not_before=None,
                    attempt_registrations=[
                        *(step["attempt_registrations"] or []),
                        {"attempt": attempt, "registered_at": now.isoformat()},
                    ],
                )
            )
            if starting:
                await self.store._event(
                    db,
                    self.lease.run_id,
                    "step.started",
                    dict(
                        kind="tool",
                        iteration=step["iteration"],
                        attempt=attempt,
                        parent_step_id=step["parent_step_id"],
                        tool=step["tool_name"],
                        tool_call_id=step["tool_call_id"],
                    ),
                    step_id,
                )
            if self.run.get("recovery_seq") and step["attempt_token"] not in (
                None,
                self.lease.token,
            ):
                await self._recovery_event(db, step_id, "retry_registered")
        logger.info(
            "Attempt run_id=%s step_id=%s attempt=%d token=%d",
            self.lease.run_id,
            step_id,
            attempt,
            self.lease.token,
        )
        return attempt, 0

    async def record_error(self, step_id, error, limits, *, retry):
        async with self.store.transaction() as db:
            await self.store.require_lease(db, self.lease)
            step = (await db.execute(sa.select(steps).where(self._step(step_id)))).mappings().one()
            if step["attempt_token"] != self.lease.token:
                raise interrupted()
            if current_attempt_error(step) is not None:
                return step["not_before"] is not None
            # 本地指数退避封顶，上游 Retry-After 仍是最短等待。
            now = await database_now(db)
            minimum = error.retry_after or 0
            if isinstance(minimum, datetime):
                minimum = (minimum - now).total_seconds()
            delay = max(
                min(limits["retry_cap"], limits["retry_base"] * 2 ** min(step["attempt"] - 1, 30)),
                minimum,
            )
            authorized = (
                retry
                and step["attempt"] < limits["step_attempts"]
                and step["retry_wait"] + delay <= limits["retry_wait"]
            )
            deadline = now + timedelta(seconds=delay) if authorized else None
            saved = {
                "attempt": step["attempt"],
                "token": self.lease.token,
                "error": error.error.model_dump(),
                "tool_result": error.tool_result,
                "outcome_unknown": error.outcome_unknown,
                "recorded_at": now.isoformat(),
                "not_before": deadline.isoformat() if deadline is not None else None,
            }
            values = {"retry_errors": [*(step["retry_errors"] or []), saved]}
            if authorized:
                values.update(
                    not_before=deadline,
                    retry_wait=step["retry_wait"] + delay,
                )
            await db.execute(steps.update().where(self._step(step_id)).values(**values))
        logger.info(
            "Attempt failed run_id=%s step_id=%s attempt=%d token=%d code=%s retry_delay=%s",
            self.lease.run_id,
            step_id,
            step["attempt"],
            self.lease.token,
            error.error.code,
            delay if authorized else None,
        )
        return authorized

    async def save_final_response(self, step_id, output, usage):
        scope = sa.and_(self._step(step_id), steps.c.kind == "model")
        query = sa.select(result_text()).select_from(steps).where(scope)
        try:
            async with self.store.transaction() as db:
                run = await self.store.require_lease(db, self.lease)
                saved = await db.scalar(query)
                if saved is None:
                    await save_answer(db, run, step_id, output, usage)
                    return
                if ModelResponse.model_validate_json(saved) != output:
                    raise interrupted()
        except (sa.exc.DBAPIError, OSError, TimeoutError):
            async with self.store.transaction() as db:
                await self.store.require_lease(db, self.lease)
                saved = await db.scalar(query)
                if not saved or ModelResponse.model_validate_json(saved) != output:
                    raise
