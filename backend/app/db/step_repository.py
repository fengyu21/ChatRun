"""Step lifecycle, run events, first-output boundary, and stream degradation state."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from app.auth import subscription_active
from app.contracts import ModelResponse, ToolResult
from app.db import report_repository, tool_batches
from app.db.authorization_audit import audit_document_result
from app.db.execution import interrupted
from app.db.outputs import metadata, result_text
from app.db.primitives import new_id, public_error, timestamp
from app.db.run_lease import RunLease
from app.db.schema import run_events, runs, steps


class StepRepositoryMixin:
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
        for observer in db.info.get("tx_event_observers", ()):
            observer.on_event(run, event)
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
            if kind == "tool" and parent_step_id is not None:
                pending = (
                    await db.execute(
                        steps.update()
                        .where(
                            steps.c.run_id == run["id"],
                            steps.c.kind == "tool",
                            steps.c.parent_step_id == parent_step_id,
                            steps.c.iteration == iteration,
                            steps.c.tool_call_id == tool_call_id,
                            steps.c.tool_name == tool_name,
                            steps.c.state == "pending",
                            steps.c.execution.is_(None),
                        )
                        .values(execution=execution)
                        .returning(steps.c.id)
                    )
                ).scalar_one_or_none()
                if pending is None:
                    raise interrupted()
                return pending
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
        step_id=None,
    ):
        step_id = step_id or new_id("step")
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
            steps.c.output_message_id.is_(None),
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
        output_id=None,
        loop=None,
    ):
        error_data = error.model_dump() if error else None
        values = dict(state=state, finished_at=timestamp(), error=error_data, usage=usage)
        if output is not None:
            values.update(output_message_id=output_id, output_meta=metadata(output))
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
                        steps.c.state.in_(("running", "pending"))
                        if isinstance(output, ToolResult)
                        else steps.c.state == "running",
                    )
                    .values(**values)
                    .returning(
                        steps.c.tenant_id, steps.c.user_id, steps.c.attempt, steps.c.tool_name
                    )
                )
            )
            .mappings()
            .first()
        )
        if (
            isinstance(output, ToolResult)
            and output.name == "create_report"
            and (step is None or step["tool_name"] != "create_report")
        ):
            raise interrupted()
        if step is not None:
            if step["tool_name"] == "create_report" and state == "succeeded":
                await report_repository.confirm_step(db, run_id, step_id)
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
                await audit_document_result(db, step, effect, output.result)

    async def finish_step(
        self, lease: RunLease, step_id, usage=None, observation=None, output=None, *, loop=None
    ):
        scope = sa.and_(steps.c.id == step_id, steps.c.run_id == lease.run_id)
        try:
            async with self.transaction() as db:
                run = await self.require_lease(db, lease)
                output_id = None
                if output is not None:
                    step = (
                        (await db.execute(sa.select(steps, result_text()).where(scope)))
                        .mappings()
                        .one()
                    )
                    if (
                        step["state"] == "succeeded"
                        and step["output"]
                        and type(output).model_validate_json(step["output"]) == output
                    ):
                        return
                    if step["state"] not in ("running", "pending") or step["output"] is not None:
                        raise interrupted()
                    if isinstance(output, ModelResponse) and step["kind"] == "model":
                        output_id = await tool_batches.declare(db, run, step, output)
                    elif isinstance(output, ToolResult) and step["kind"] == "tool":
                        output_id = await tool_batches.record_receipt(db, run, step, output)
                    else:
                        raise interrupted()
                await self._finish_step(
                    db,
                    lease.run_id,
                    step_id,
                    "succeeded",
                    usage=usage,
                    observation=observation,
                    output=output,
                    output_id=output_id,
                    loop=loop,
                )
                if isinstance(output, ToolResult):
                    await tool_batches.close_if_ready(db, run, step)
        except (sa.exc.DBAPIError, OSError, TimeoutError):
            if output is None:
                raise
            async with self.transaction() as db:
                await self.require_lease(db, lease)
                saved = await db.scalar(
                    sa.select(result_text())
                    .select_from(steps)
                    .where(scope, steps.c.state == "succeeded")
                )
                if not saved or type(output).model_validate_json(saved) != output:
                    raise

    async def list_steps(self, run_id):
        async with self.engine.connect() as db:
            return [
                dict(row)
                for row in (
                    await db.execute(
                        sa.select(steps, result_text())
                        .where(
                            steps.c.run_id == run_id,
                        )
                        .order_by(steps.c.position)
                    )
                ).mappings()
            ]
