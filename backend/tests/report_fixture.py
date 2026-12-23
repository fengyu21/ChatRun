import sqlalchemy as sa
from app.agent.tools import ToolExecutionContext
from app.contracts import ModelResponse, ToolCall, ToolResult
from app.db.execution import RunExecution
from app.db.run_lease import RunLease
from app.db.schema import file_objects


async def start_report(store, run, title, markdown):
    lease = RunLease.from_run(run)
    parent = await store.start_step(run, "model", 1)
    call = ToolCall(
        id="call", name="create_report", arguments={"title": title, "markdown": markdown}
    )
    await store.finish_step(lease, parent, output=ModelResponse(tool_calls=[call]))
    sid = await store.start_step(
        run,
        "tool",
        1,
        tool_name=call.name,
        parent_step_id=parent,
        tool_call_id=call.id,
        execution={"index": 0},
    )
    await RunExecution(store, run).begin_attempt(sid, 3)
    return ToolExecutionContext(
        run["id"], sid, call.id, run["tenant_id"], run["user_id"], lease=lease
    )


async def finish_report(store, ctx, row):
    result = ToolResult(
        tool_call_id=ctx.tool_call_id,
        name="create_report",
        result={"file_id": row["id"], "name": row["name"], "state": "staged"},
    )
    await store.finish_step(ctx.lease, ctx.step_id, output=result)


async def selected_key(store, fid):
    async with store.engine.connect() as db:
        return (
            await db.scalars(
                sa.select(file_objects.c.storage_key).where(
                    file_objects.c.file_id == fid, file_objects.c.state == "active"
                )
            )
        ).one()
