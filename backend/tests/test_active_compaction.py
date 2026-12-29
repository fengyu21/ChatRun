"""Compaction at durable Step boundaries inside a Run."""

from dataclasses import replace

import pytest
import sqlalchemy as sa
from app.agent.model_wire import model_input
from app.contracts import ModelResponse
from app.db.execution import RunExecution
from app.db.schema import messages
from conftest import StubModel, conversation, running_app
from test_chat_history import receipt
from test_run_snapshots import load, takeover
from test_tool_batches import response, result


@pytest.mark.parametrize("last", [3, 4])
async def test_active_prefix_survives_cutover_and_recovery(tmp_path, last):
    summaries = []

    class Model(StubModel):
        async def complete(self, request):
            summaries.append(request)
            return ModelResponse(text="Merged evidence " + str(len(summaries)))

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        settings = replace(
            api.state.settings,
            model_context_tokens=7000,
            model_max_tokens=256,
            context_margin_tokens=128,
        )
        room = await conversation(client)
        await receipt(client, room, "Keep this goal", "a")
        run = await store.claim_run("worker", 60)
        ctx = await load(store, run, settings, Model())
        execution = RunExecution(store, run)
        original = []
        for n in range(1, last + 1):
            sid, request = await ctx.prepare_model_step(n, 8)
            if n == 4:
                # Crash after the second publication but before freezing the business request.
                run = await takeover(store, run)
                execution = RunExecution(store, run)
                ctx = await load(store, run, settings, Model())
                _, resumed = await ctx.prepare_model_step(n, 8, step_id=sid)
                assert model_input(resumed) == model_input(request)
                request = resumed
            await execution.checkpoint_model(sid, request, ctx)
            original.append(request)
            if n == last:
                break
            calls = response(f"x{n}", f"y{n}")
            await store.finish_step(execution.lease, sid, output=calls)
            ctx.append_calls(calls, sid)
            for index, call in enumerate(calls.tool_calls):
                tool = await store.start_step(
                    run,
                    "tool",
                    n,
                    tool_name="synthetic",
                    parent_step_id=sid,
                    tool_call_id=call.id,
                    execution=dict(index=index, read_only=True),
                )
                await execution.begin_attempt(tool, 3)
                receipt_body = result(call.id).model_copy(
                    update={"result": {"text": call.id + "!" * 1450}}
                )
                await store.finish_step(execution.lease, tool, output=receipt_body)
                ctx.append_result(receipt_body, tool)
        assert len(summaries) == last - 2
        if last == 4:
            assert summaries[1].messages[0].content.endswith("Merged evidence 1")
            assert [t.tool_call_id for t in summaries[1].tool_results][:2] == ["x2", "y2"]
            assert not any(t.tool_call_id == "x1" for t in summaries[1].tool_results)
        summary = summaries[0]
        assert summary.system_instruction == original[0].system_instruction
        assert [item.tool_call_id for item in summary.tool_results][:2] == ["x1", "y1"]
        assert len(summary.tool_results) in (2, 4)
        assert summary.config.loop_closing
        assert [item.tool_call_id for item in request.tool_results] == [
            f"x{last - 1}",
            f"y{last - 1}",
        ]
        assert sum(m.content == "Keep this goal" for m in request.messages) == 1
        assert sum("Merged evidence" in (m.content or "") for m in request.messages) == 1
        async with store.engine.connect() as db:
            seq = list(
                await db.scalars(
                    sa.select(messages.c.history_seq)
                    .where(messages.c.run_id == run["id"])
                    .order_by(messages.c.history_seq)
                )
            )
        assert (
            request.context_stats["checkpoint_covered_through"]
            == seq[3 * (last - 2)]
            > run["history_cutoff"]
        )
        assert request.context_stats["checkpoint_uncovered_ranges"] == [[seq[0], seq[0]]]
        recovered = await takeover(store, run)
        new = RunExecution(store, recovered)
        rows = await new.load_steps()
        for step, expected in zip((r for r in rows if r["kind"] == "model"), original, strict=True):
            actual, _ = await new.restore_model(step, rows)
            assert model_input(actual) == model_input(expected)
        context = await load(store, recovered, settings, Model())
        await context.history.refresh()
        assert context.history.snapshot.checkpoint["id"] == request.context_stats["checkpoint_id"]
        await new.save_final_response(sid, ModelResponse(text="Final answer"), {})
        await store.succeed_run(recovered, sid, "Final answer")
        await receipt(client, room, "Continue", "b")
        follow = await store.claim_run("next", 60)
        ctx = await load(store, follow, api.state.settings, Model())
        _, next_request = await ctx.prepare_model_step(1, 8)
        assert [t.tool_call_id for t in next_request.tool_results] == [
            f"x{last - 1}",
            f"y{last - 1}",
        ]
        assert sum(m.content == "Keep this goal" for m in next_request.messages) == 1
        assert next_request.context_stats["checkpoint_id"] == request.context_stats["checkpoint_id"]


async def test_clipping_does_not_mutate_receipt_or_expand_after_recovery(tmp_path):
    from app.contracts import ToolResult

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        await receipt(client, room, "Latest question", "a")
        run = await store.claim_run("worker", 60)
        settings = replace(
            api.state.settings,
            model_context_tokens=4000,
            model_max_tokens=256,
            context_margin_tokens=128,
        )
        ctx = await load(store, run, settings)
        execution = RunExecution(store, run)
        sid, req = await ctx.prepare_model_step(1, 2)
        await execution.checkpoint_model(sid, req, ctx)
        calls = response("huge")
        await store.finish_step(execution.lease, sid, output=calls)
        ctx.append_calls(calls, sid)
        tool = await store.start_step(
            run,
            "tool",
            1,
            tool_name="synthetic",
            parent_step_id=sid,
            tool_call_id="huge",
            execution=dict(index=0, read_only=True),
        )
        await execution.begin_attempt(tool, 3)
        item = ToolResult(
            tool_call_id="huge", name="synthetic", result={"text": "!" * 6000, "status": "ok"}
        )
        await store.finish_step(execution.lease, tool, output=item)
        ctx.append_result(item, tool)
        second, request = await ctx.prepare_model_step(2, 1)
        await execution.checkpoint_model(second, request, ctx)
        view = request.tool_results[0].result
        assert view["truncated"] and view["status"] == "ok" and 0 < len(view["text"]) < 6000
        rows = await execution.load_steps()
        assert ToolResult.model_validate_json(rows[1]["output"]) == item
        assert "!" * 100 not in str(rows[-1]["execution"])
        restored, current = await execution.restore_model(rows[-1], rows)
        assert model_input(restored) == model_input(request)
        assert next(m.tool_result.result for m in current if m.role == "tool") == view


def test_structured_receipts_preserve_continuation_and_required_evidence():
    from app.agent.context_budget import clip_result
    from app.contracts import ToolResult

    def trim(name, body, size=3):
        return clip_result(ToolResult(name=name, tool_call_id="x", result=body), size).result

    report = {"file_id": "r", "name": "proof", "status": "ok"}
    assert trim("create_report", report) == report
    error = {"error": {"code": "denied", "message": "cannot read"}}
    assert trim("read_document", error) == error
    markdown = trim(
        "read_document",
        dict(
            file_id="f",
            text="abcdef",
            char_range={"start": 15, "end": 21},
            total_chars=21,
            next_char=None,
            eof=True,
            warnings=[],
        ),
    )
    assert markdown["text"] == "abc" and markdown["next_char"] == 18 and not markdown["eof"]
    assert markdown["char_range"] == {"start": 15, "end": 18}
    page = trim(
        "read_document", dict(file_id="f", pages=[dict(page=2, text="abcdef")], warnings=[])
    )
    assert page["pages"] == [dict(page=2, text="abc")] and page["next_page"] == 2
    search = trim("web_search", dict(hits=[dict(title="a", url="https://a", snippet="abcdef")]))
    assert (
        search["hits"] == [dict(title="a", url="https://a", snippet="abc")] and search["truncated"]
    )


@pytest.mark.parametrize("mode", ["blank", "length", "tool", "timeout", "bounded", "large"])
async def test_summary_outcomes_use_independent_output_limits(tmp_path, mode):
    import asyncio

    from test_context_replacement import seed_history

    calls = []

    class Model(StubModel):
        async def complete(self, request):
            calls.append(request)
            assert request.context_stats["summary"]
            if mode == "timeout":
                await asyncio.sleep(1)
            if mode == "tool":
                return response("forbidden")
            if mode == "length":
                return ModelResponse(text="partial", finish_reason="length")
            if mode == "blank":
                return ModelResponse(text="  ")
            return ModelResponse(text="summary " * 1100)

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        await seed_history(client, room, store, api.state.settings)
        await receipt(client, room, "Question", "a")
        run = await store.claim_run("worker", 60)
        settings = replace(
            api.state.settings,
            model_context_tokens=16500 if mode == "large" else 12100,
            model_input_tokens=9700 if mode == "large" else 200000,
            model_max_tokens=256,
            summary_max_tokens=5100,
            context_margin_tokens=128,
            summary_timeout=0.015 if mode == "timeout" else 10,
        )
        ctx = await load(store, run, settings, Model())
        _, req = await ctx.prepare_model_step(1, 3)
        assert len(calls) == (3 if mode == "timeout" else 1)
        assert 0 < calls[0].config.max_output_tokens <= 5100
        assert req.config.max_output_tokens == 256
        assert req.context_stats["checkpoint_committed"] == (mode == "large"), (
            req.context_stats["compression_reason"],
            calls[0].config,
        )
        assert len(await store.list_steps(run["id"])) == 1
        if mode == "large":
            assert calls[0].config.max_output_tokens == 5100
            assert len(ctx.history.snapshot.checkpoint["summary"]) > settings.max_output_chars
        else:
            assert ctx.history.snapshot.checkpoint is None
            if mode == "bounded":
                assert calls[0].config.max_output_tokens < 5100
                assert req.context_stats["compression_reason"] == "model_output_invalid"


def test_complete_units_allow_sequence_gaps_and_reject_open_batches():
    from app.contracts import ExecutionError
    from app.db.context_history import HistoryBlock

    rows = [
        dict(position=100, role="user", tool_calls=None),
        dict(position=105, role="assistant", tool_calls=[{"id": "x"}, {"id": "y"}]),
        dict(position=107, role="tool", tool_result={"tool_call_id": "x"}),
        dict(position=111, role="tool", tool_result={"tool_call_id": "y"}),
    ]
    units = HistoryBlock(rows, set(), True).units()
    assert [(u.first, u.last) for u in units] == [(100, 100), (105, 111)]
    with pytest.raises(ExecutionError):
        HistoryBlock(rows[:-1], set(), True).units()
