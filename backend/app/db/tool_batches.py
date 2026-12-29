"""Persist and close model exchanges under the caller's Run lock."""

import sqlalchemy as sa

from app.contracts import ModelResponse, ToolResult, failure
from app.db.chat_history import next_history_seq
from app.db.execution import interrupted
from app.db.primitives import new_id, timestamp
from app.db.schema import messages, steps


def _scope(run):
    return dict(
        run_id=run["id"],
        tenant_id=run["tenant_id"],
        user_id=run["user_id"],
    )


def _message(run, role, content="", **values):
    return messages.insert().values(
        **_scope(run),
        conversation_id=run["conversation_id"],
        id=new_id("msg"),
        created_at=timestamp(),
        role=role,
        content=content,
        **values,
    )


async def declare(db, run, step, response):
    calls = response.tool_calls
    ids = {call.id for call in calls}
    if len(ids) != len(calls) or (
        ids
        and await db.scalar(
            sa.select(
                sa.exists().where(
                    steps.c.run_id == run["id"],
                    steps.c.kind == "tool",
                    steps.c.tool_call_id.in_(ids),
                )
            )
        )
    ):
        raise failure("tool_error", "duplicate_tool_call", "Model repeated a tool call id", "model")
    mid = await db.scalar(
        _message(
            run,
            "assistant",
            response.text or "",
            source_step_id=step["id"],
            tool_calls=[call.model_dump(mode="json") for call in calls] if calls else sa.null(),
            history_seq=None if calls else await next_history_seq(db),
        ).returning(messages.c.id)
    )
    if calls:
        # Position serializes declaration order even before execution is frozen.
        await db.execute(
            steps.insert(),
            [
                dict(
                    **_scope(run),
                    id=new_id("step"),
                    kind="tool",
                    parent_step_id=step["id"],
                    iteration=step["iteration"],
                    tool_name=call.name,
                    tool_call_id=call.id,
                    state="pending",
                    attempt=0,
                )
                for call in calls
            ],
        )
    return mid


async def _exchange(db, run, parent_id):
    declaration = (
        await db.execute(
            sa.select(messages.c.id, messages.c.tool_calls, steps.c.output_message_id)
            .join(steps, messages.c.source_step_id == steps.c.id)
            .where(
                messages.c.run_id == run["id"],
                messages.c.source_step_id == parent_id,
                messages.c.role == "assistant",
                steps.c.state == "succeeded",
                steps.c.kind == "model",
                messages.c.history_seq.is_(None),
            )
        )
    ).one_or_none()
    if not declaration or not declaration.tool_calls:
        raise interrupted()
    response = ModelResponse(tool_calls=declaration.tool_calls)
    if declaration.id != declaration.output_message_id:
        raise interrupted()
    children = (
        (
            await db.execute(
                sa.select(
                    steps,
                    messages.c.id.label("receipt_id"),
                    messages.c.tool_result,
                    messages.c.history_seq,
                    messages.c.role,
                )
                .outerjoin(messages, messages.c.source_step_id == steps.c.id)
                .where(
                    steps.c.run_id == run["id"],
                    steps.c.kind == "tool",
                    steps.c.parent_step_id == parent_id,
                )
                .order_by(steps.c.position)
            )
        )
        .mappings()
        .all()
    )
    if len(children) != len(response.tool_calls):
        raise interrupted()
    for index, (child, call) in enumerate(zip(children, response.tool_calls, strict=True)):
        if (
            child["tool_call_id"] != call.id
            or child["tool_name"] != call.name
            or (child["execution"] or {}).get("index", index) != index
            or child["history_seq"] is not None
        ):
            raise interrupted()
        if child["receipt_id"] is not None:
            receipt = ToolResult.model_validate(child["tool_result"])
            if (
                child["role"] != "tool"
                or receipt.name != call.name
                or receipt.tool_call_id != call.id
                or child["state"] != "succeeded"
                or child["output_message_id"] != child["receipt_id"]
            ):
                raise interrupted()
        elif child["state"] not in ("pending", "running") or child["output_message_id"] is not None:
            raise interrupted()
    return declaration.id, children


async def _publish(db, ids):
    for mid in ids:
        await db.execute(
            messages.update()
            .where(messages.c.id == mid)
            .values(history_seq=await next_history_seq(db))
        )


async def record_receipt(db, run, step, output):
    if (step["tool_name"], step["tool_call_id"]) != (output.name, output.tool_call_id):
        raise interrupted()
    return await db.scalar(
        _message(
            run, "tool", source_step_id=step["id"], tool_result=output.model_dump(mode="json")
        ).returning(messages.c.id)
    )


async def close_if_ready(db, run, step):
    parent = step["parent_step_id"]
    if await db.scalar(
        sa.select(
            sa.exists().where(
                steps.c.run_id == run["id"],
                steps.c.parent_step_id == parent,
                steps.c.kind == "tool",
                steps.c.state.in_(("pending", "running")),
            )
        )
    ):
        return
    declaration, children = await _exchange(db, run, parent)
    await _publish(db, [declaration, *(child["receipt_id"] for child in children)])


async def close_interrupted_batches(db, run, state, error):
    declarations = (
        await db.execute(
            sa.select(messages.c.source_step_id, messages.c.history_seq)
            .where(messages.c.run_id == run["id"], messages.c.tool_calls.is_not(None))
            .order_by(messages.c.position)
        )
    ).all()
    if not declarations:
        return
    for parent, seq in declarations:
        if seq is not None:
            continue
        declaration, children = await _exchange(db, run, parent)
        ids = [declaration]
        for child in children:
            if child["receipt_id"] is not None:
                ids.append(child["receipt_id"])
                continue
            if child["state"] == "pending":
                code = "tool_not_started"
                await db.execute(
                    steps.update()
                    .where(steps.c.id == child["id"])
                    .values(
                        state=state,
                        finished_at=timestamp(),
                        error=error.model_dump() if error else None,
                    )
                )
            elif (child["execution"] or {}).get("read_only"):
                code = "tool_interrupted"
            else:
                code = "tool_outcome_unknown"
            result = ToolResult(
                name=child["tool_name"],
                tool_call_id=child["tool_call_id"],
                result={"error": {"code": code}, "interrupted": True},
            )
            ids.append(
                await db.scalar(
                    _message(
                        run,
                        "tool",
                        source_step_id=child["id"],
                        tool_result=result.model_dump(mode="json"),
                    ).returning(messages.c.id)
                )
            )
        await _publish(db, ids)
    await db.execute(
        _message(
            run,
            "runtime",
            f"Run {state}. Any staged reports were not published. "
            "Do not assume interrupted writes succeeded or repeat unknown effects.",
            history_seq=await next_history_seq(db),
        )
    )
