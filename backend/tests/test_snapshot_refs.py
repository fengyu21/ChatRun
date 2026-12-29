"""Exercise semantic identities and compact exception slots through the PG v3 reader."""

import pytest
import sqlalchemy as sa
from app.agent.context import REVOKED_DOCUMENT
from app.agent.context_budget import omitted_tool_result
from app.agent.model_wire import model_input
from app.contracts import ExecutionError
from app.db.execution import RunExecution
from app.db.schema import execution_parts
from app.db.snapshots import Parts, extra_slots, materialize
from conftest import conversation, running_app
from test_chat_history import receipt
from test_run_snapshots import load
from test_tool_batches import begin, response, result


@pytest.mark.parametrize("text", [None, ""])
async def test_clipped_receipt_uses_step_identity_without_leaking_payload(tmp_path, text):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        await receipt(client, room, "same", "a")
        run = await store.claim_run("first", 60)
        context = await load(store, run, api.state.settings)
        execution = RunExecution(store, run)
        parent, request = await context.prepare_model_step(1, 3)
        await execution.checkpoint_model(parent, request, context)
        declaration = response("c1", "c2").model_copy(update={"text": text})
        await store.finish_step(execution.lease, parent, output=declaration)
        context.append_calls(declaration, parent)
        children = []
        for i, cid in enumerate(("c1", "c2")):
            sid = await begin(store, run, parent, cid, i)
            item = result(cid).model_copy(update={"result": {"text": "private original"}})
            await store.finish_step(execution.lease, sid, output=item)
            context.append_result(item, sid)
            children.append(sid)
        next_id, req = await context.prepare_model_step(2, 1)
        first = next(m for m in req.messages if m.source_step_id == children[0])
        req = req.model_copy(deep=True)
        clipped = next(m for m in req.messages if m.source_step_id == children[0])
        clipped.tool_result = omitted_tool_result(first.tool_result)
        await execution.checkpoint_model(next_id, req, context)
        rows = await execution.load_steps()
        step = rows[-1]
        assert set(step["execution"]["view"]["overrides"]) == {children[0]}
        restored, current = await execution.restore_model(step, rows)
        assert restored.messages == req.messages
        assert next(m for m in current if m.source_step_id == parent).content == text
        assert [m.source_step_id for m in current if m.role == "tool"] == children
        wire = [m for m in model_input(restored)["messages"] if m["role"] == "tool"]
        assert "private original" not in str(wire[0]) and "private original" in str(wire[1])
        assert "tool_result_omitted_due_to_context_budget" in wire[0]["content"]
        assert not any(key in str(wire) for key in children)
        async with store.engine.connect() as db:
            bodies = await db.scalars(sa.select(execution_parts.c.body))
            assert all("private original" not in body for body in bodies)
        with pytest.raises(ExecutionError):
            await execution.restore_model(dict(step, increment_through=0), rows)


def test_revoked_historical_receipt_does_not_replace_another_runs_same_call():
    from app.contracts import ContextMessage, ToolResult

    tool = ToolResult(name="read_document", tool_call_id="same", result={"text": "private"})
    old = ContextMessage(role="tool", source_step_id="old", message_id="m", tool_result=tool)
    now = old.model_copy(update={"source_step_id": "new", "message_id": None})
    revoked = old.model_copy(
        update={
            "tool_result": tool.model_copy(
                update={"result": {"file_id": "file", "warning": REVOKED_DOCUMENT}}
            )
        }
    )
    state = extra_slots([revoked, now], Parts())
    assert "private" not in str(state)
    assert materialize([old, now], state, {}) == [revoked, now]
    assert now.tool_result.result == {"text": "private"}
