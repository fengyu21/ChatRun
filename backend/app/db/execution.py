import hashlib
import json
import logging
from datetime import datetime, timedelta

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert

from app.agent.tool_loop import LOOP_VERSION, LOOP_WINDOW, MAX_PERIOD
from app.auth import AuthContext
from app.contracts import (
    ContextMessage,
    ExecutionError,
    ModelRequest,
    ModelResponse,
    ToolResult,
    failure,
)
from app.db.authorization_audit import file_audit_id, write_best_effort_events, write_event
from app.db.run_lease import MEMBERSHIP_INACTIVE, RunLease, database_now, execution_member_active
from app.db.schema import execution_parts, messages, run_events, runs, steps

logger = logging.getLogger(__name__)


def interrupted():
    return failure("internal", "worker_interrupted", "执行中断", "runtime")


def current_attempt_error(step):
    errors = step["retry_errors"] if step else None
    if errors and errors[-1]["attempt"] == step["attempt"]:
        return errors[-1]
    return None


def output_message(row):
    if row["kind"] == "tool":
        return ContextMessage(
            role="tool", tool_result=ToolResult.model_validate_json(row["output"])
        )
    response = ModelResponse.model_validate_json(row["output"])
    return ContextMessage(role="assistant", content=response.text, tool_calls=response.tool_calls)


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
                sa.select(steps)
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

    def _step(self, step_id):
        return sa.and_(
            steps.c.id == step_id,
            steps.c.run_id == self.lease.run_id,
            self.store._scope(steps, self.auth),
            steps.c.state == "running",
        )

    async def checkpoint_model(self, step_id, request, context, references, *, replaces=None):
        parts = {}

        def part(text):
            digest = hashlib.sha256(text.encode()).hexdigest()
            parts[digest] = text
            return digest

        def message_ref(message):
            body = message.model_dump_json()
            return references.get(body) or ["part", part(body)]

        manifest = {
            "version": 2 if context.new_chat else 1,
            "messages": [message_ref(message) for message in request.messages],
            "current": [message_ref(message) for message in context.current],
            "config": part(request.config.model_dump_json()),
            "system": part(request.system_instruction),
            "tools": part(
                json.dumps([tool.model_dump() for tool in request.tools], ensure_ascii=False)
            ),
            "stats": request.context_stats,
            "inventory": context.inventory,
            "base_inventory": context.base_inventory,
            "announced_file_ids": sorted(context.announced_file_ids),
            "metadata_anchored": context.metadata_anchored,
            "files": sorted(context.allowed),
            "metadata_index": context.metadata_index,
            "accepted_count": context.accepted_count,
            "summary_attempted": sorted(
                context.history.attempted, key=lambda value: (value[0] or "", value[1])
            ),
            "summary_failed_snapshots": sorted(
                context.history.failed_snapshots, key=lambda value: (value[0] or "", value[1])
            ),
            "input_budget": context.batch_input_budget,
            "input_meter_version": context.batch_meter_version,
            "memory_versions": context.memory_versions,
            "memory_write_allowed": context.memory_write_allowed,
        }
        if context.new_chat:
            manifest["input_message_ids"] = [] if replaces else list(context.prepared_inputs)
        if replaces:
            manifest["replaces_step_id"] = replaces

        async def freeze(db):
            if context.new_chat:
                await self.store._conversation(
                    db, self.auth, self.run["conversation_id"], lock=True
                )
            run = await self.store.require_lease(db, self.lease)
            await db.execute(
                insert(execution_parts).on_conflict_do_nothing(),
                [
                    dict(
                        run_id=self.lease.run_id,
                        digest=digest,
                        body=body,
                        user_id=self.auth.user_id,
                        tenant_id=self.auth.tenant_id,
                    )
                    for digest, body in parts.items()
                ],
            )
            changed = await db.execute(
                steps.update()
                .where(
                    self._step(step_id),
                    steps.c.kind == "model",
                    steps.c.execution.is_(None),
                    steps.c.parent_step_id.is_not_distinct_from(replaces),
                )
                .values(execution=manifest)
            )
            if not changed.rowcount:
                raise interrupted()
            if context.new_chat and replaces is None:
                await self.store.consume_chat_inputs(
                    db,
                    run,
                    step_id,
                    context.prepared_inputs,
                    context.prepared_inherited,
                    context.prepared_existing,
                )

        if not context.new_chat:
            async with self.store.transaction() as db:
                await freeze(db)
            return
        try:
            await self.store.run_retryable_transaction("checkpoint_model", freeze)
        except (sa.exc.DBAPIError, OSError, TimeoutError):
            async with self.store.engine.connect() as db:
                saved = await db.scalar(sa.select(steps.c.execution).where(self._step(step_id)))
            if saved != json.loads(json.dumps(manifest)):
                raise

    async def record_context_stats(self, step_id, stats, redactions, *, missing_schedule_files=()):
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
            if redactions or missing_schedule_files:
                attempt = await db.scalar(sa.select(steps.c.attempt).where(self._step(step_id)))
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
                source_steps = dict(
                    (
                        await db.execute(
                            sa.select(steps.c.tool_call_id, steps.c.id).where(
                                steps.c.run_id == self.lease.run_id,
                                steps.c.tool_call_id.in_(redactions),
                            )
                        )
                    )
                    .tuples()
                    .all()
                )
                for call, file_id in redactions.items():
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
                        change_id=source_steps.get(call),
                        event_seq=seq,
                    )

    async def restore_model(self, step, rows):
        manifest = step["execution"]
        if (
            manifest["version"] not in {1, 2}
            or manifest.get("replaces_step_id") != step["parent_step_id"]
        ):
            raise interrupted()
        parts = {manifest[key] for key in ("config", "system", "tools")}
        parts.update(
            digest for kind, digest in manifest["messages"] + manifest["current"] if kind == "part"
        )
        async with self.store.engine.connect() as db:
            if manifest["version"] == 2:
                consumed = list(
                    await db.scalars(
                        sa.select(messages.c.id)
                        .where(
                            messages.c.consumed_step_id == step["id"],
                            messages.c.run_id == self.lease.run_id,
                            self.store._scope(messages, self.auth),
                        )
                        .order_by(messages.c.position)
                    )
                )
                if consumed != manifest.get("input_message_ids"):
                    raise interrupted()
            result = await db.execute(
                sa.select(execution_parts.c.digest, execution_parts.c.body).where(
                    execution_parts.c.run_id == self.lease.run_id,
                    self.store._scope(execution_parts, self.auth),
                    execution_parts.c.digest.in_(parts),
                )
            )
            content = dict(result.tuples().all())
        output_rows = {row["id"]: row for row in rows if row["position"] < step["position"]}

        def restore(kind, identifier):
            if kind == "part":
                return ContextMessage.model_validate_json(content[identifier])
            row = output_rows[identifier]
            if kind != row["kind"] or row["state"] != "succeeded":
                raise interrupted()
            return output_message(row)

        try:
            request = ModelRequest.model_validate(
                dict(
                    messages=[restore(*ref) for ref in manifest["messages"]],
                    system_instruction=content[manifest["system"]],
                    tools=json.loads(content[manifest["tools"]]),
                    config=json.loads(content[manifest["config"]]),
                    context_stats=manifest["stats"],
                )
            )
            return request, [restore(*ref) for ref in manifest["current"]]
        except (KeyError, ValueError) as exc:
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
                or source["output"] is not None
                or source["execution"] is None
                or source["first_output_at"] is not None
                or await db.scalar(sa.select(self._step_event_exists(step_id, "message.delta")))
                or await db.scalar(sa.select(sa.exists().where(steps.c.parent_step_id == step_id)))
            ):
                return False
            await self.store._finish_step(db, self.lease.run_id, step_id, "failed", error)
            await self.store._insert_step(
                db,
                run,
                "model",
                source["iteration"] + 1,
                parent_step_id=step_id,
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
            step = (await db.execute(sa.select(steps).where(self._step(step_id)))).mappings().one()
            if (
                step["execution"] is None
                or step["output"] is not None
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
            attempt = step["attempt"] + int(step["attempt_token"] is not None)
            await db.execute(
                steps.update()
                .where(self._step(step_id))
                .values(
                    attempt=attempt,
                    attempt_token=self.lease.token,
                    not_before=None,
                    attempt_registrations=[
                        *(step["attempt_registrations"] or []),
                        {"attempt": attempt, "registered_at": now.isoformat()},
                    ],
                )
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
        async with self.store.transaction() as db:
            await self.store.require_lease(db, self.lease)
            changed = await db.execute(
                steps.update()
                .where(self._step(step_id), steps.c.output.is_(None))
                .values(output=output.model_dump_json(), usage=usage)
            )
            if not changed.rowcount:
                raise interrupted()
