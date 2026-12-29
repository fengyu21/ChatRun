"""Real PG admission, base publication, reference identity and fencing."""

from dataclasses import replace

import pytest
import sqlalchemy as sa
from app.agent.context import RunContext
from app.agent.model_wire import model_input
from app.agent.tools import ToolRegistry
from app.contracts import ExecutionError, ModelResponse
from app.db.execution import RunExecution
from app.db.run_lease import LeaseLost, RunLease
from app.db.schema import execution_parts, run_bases, runs, steps
from conftest import StubModel, auth, conversation, headers, running_app
from test_chat_history import inspect_message, receipt
from test_context_replacement import seed_history
from test_tool_batches import begin, response, result


async def takeover(store, run):
    async with store.transaction() as db:
        await db.execute(
            runs.update()
            .where(runs.c.id == run["id"])
            .values(lease_until=sa.func.clock_timestamp())
        )
    return (await store.reap_expired("new", 60)).run


async def load(store, run, settings, model=None):
    return await RunContext.load(store, model or StubModel(), ToolRegistry(), settings, run)


@pytest.mark.parametrize(
    "empty,cancel", [(False, False), (True, False), (False, True), (True, True)]
)
async def test_selected_batch_survives_before_freeze(tmp_path, monkeypatch, empty, cancel):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store, settings = api.state.store, api.state.settings
        room = await conversation(client)
        a = await receipt(client, room, "identical-body", "A")
        first = await receipt(client, room, "identical-body", "duplicate")
        run = await store.claim_run("first", 60)
        execution = RunExecution(store, run)
        context = await load(store, run, settings)
        original = store.run_retryable_transaction
        losses = []

        async def lost(name, operation):
            value = await original(name, operation)
            if name in ("accept_model", "checkpoint_model"):
                losses.append(name)
                raise OSError("synthetic COMMIT ack loss")
            return value

        monkeypatch.setattr(store, "run_retryable_transaction", lost)
        parent, request = await context.prepare_model_step(1, 3)
        sid = parent
        if empty:
            await execution.checkpoint_model(parent, request, context)
            declaration = response("call")
            await store.finish_step(execution.lease, parent, output=declaration)
            child = await begin(store, run, parent, "call", 0)
            await store.finish_step(execution.lease, child, output=result("call"))
            context.append_calls(declaration, parent)
            context.append_result(result("call"), child)
            sid, request = await context.prepare_model_step(2, 2)
        accepted = (await store.list_steps(run["id"]))[-1]
        assert accepted["inputs_accepted"] and accepted["execution"] is None
        assert accepted["input_message_ids"] == ([] if empty else [a, first])
        assert accepted["attempt_token"] is None and not accepted["attempt_registrations"]
        before = await inspect_message(store, a)
        assert before["consumed_step_id"] == parent
        b = await receipt(client, room, "late B", "B")
        recovered = await takeover(store, run)
        with pytest.raises(LeaseLost):
            await execution.checkpoint_model(sid, request, context)
        if cancel:
            await store.cancel_run(auth(), run["id"])
            await store.fail_run(RunLease.from_run(recovered), None)
            assert (await inspect_message(store, b))["consumed_step_id"] is None
            assert (await inspect_message(store, b))["run_id"] == run["id"]
        else:
            context = await load(store, recovered, replace(settings, model_max_tokens=400))
            new = RunExecution(store, recovered)
            _, frozen = await context.prepare_model_step(
                2 if empty else 1, 2 if empty else 3, step_id=sid
            )
            assert model_input(frozen) == model_input(request)
            assert frozen.config == request.config
            await new.checkpoint_model(sid, frozen, context)
            rows = await new.load_steps()
            assert "input_message_ids" not in rows[-1]["execution"]
            assert (
                accepted["input_state"]["current_state"] == rows[-1]["execution"]["current_state"]
            )
            restored, current = await new.restore_model(rows[-1], rows)
            assert (restored, current) == await new.restore_model(rows[-1], rows)
            assert model_input(restored) == model_input(request)
            assert [m.content for m in current if m.role == "user"] == ["identical-body"] * 2
            assert "late B" not in str(model_input(restored))
            async with store.engine.connect() as db:
                bodies = await db.scalars(
                    sa.select(execution_parts.c.body).where(execution_parts.c.run_id == run["id"])
                )
                assert not any("identical-body" in value for value in bodies)
            assert (
                "messages" not in rows[-1]["execution"] and "current" not in rows[-1]["execution"]
            )
            assert losses.count("accept_model") == 1 + int(empty)
            assert losses.count("checkpoint_model") == 1 + int(empty)
            await new.save_final_response(sid, ModelResponse(text="done"), {})
            successor = await store.succeed_run(recovered, sid, "done")
            assert successor and (await inspect_message(store, b))["run_id"] == successor
        assert (await inspect_message(store, a)) == before


async def test_summary_publication_is_atomic_with_base_and_admission(tmp_path, monkeypatch):
    calls = []

    class Summary(StubModel):
        async def complete(self, request):
            assert request.context_stats.get("summary")
            calls.append(request)
            return ModelResponse(text="Frozen summary")

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store, settings = api.state.store, api.state.settings
        room = await conversation(client)
        await seed_history(client, room, store, settings)
        a = await receipt(client, room, "selected A", "a")
        run = await store.claim_run("first", 60)
        small = replace(
            settings,
            model_context_tokens=8000,
            model_max_tokens=256,
            context_margin_tokens=128,
            compaction_trigger_ratio=0.75,
            compaction_target_ratio=0.29,
        )
        ctx = await load(store, run, small, Summary())
        repo = ctx.history.repository
        commit = repo.commit
        arrivals = []

        async def lose_ack(values, head):
            if not arrivals:
                arrivals.append(await receipt(client, room, "late B", "b"))
                assert (await inspect_message(store, a))["consumed_step_id"]
                assert await commit(values, head) == "committed"
                raise OSError("lost summary commit ack")
            return await commit(values, head)

        monkeypatch.setattr(repo, "commit", lose_ack)
        sid, request = await ctx.prepare_model_step(1, 0)
        assert len(calls) == 1 and arrivals
        async with store.engine.connect() as db:
            versions = (
                (
                    await db.execute(
                        sa.select(run_bases)
                        .where(run_bases.c.run_id == run["id"])
                        .order_by(run_bases.c.version)
                    )
                )
                .mappings()
                .all()
            )
            assert [v["version"] for v in versions] == [0, 1]
            assert versions[1]["checkpoint_id"] == request.context_stats["checkpoint_id"]
            assert versions[1]["parent_version"] == 0
        recovered = await takeover(store, run)
        ctx = await load(store, recovered, settings, Summary())
        _, restored = await ctx.prepare_model_step(1, 0, step_id=sid)
        assert ctx.history.waterline == restored.context_stats["waterline_tokens"] == 6000
        assert ctx.history.settings.compaction_target_input == 1936
        assert model_input(request) == model_input(restored) and len(calls) == 1
        assert "late B" not in str(model_input(restored))
        runner = RunExecution(store, recovered)
        await runner.checkpoint_model(sid, restored, ctx)
        rows = await runner.load_steps()
        frozen, _ = await runner.restore_model(rows[-1], rows)
        assert model_input(frozen) == model_input(request)
        await store.cancel_run(auth(), run["id"])
        await store.fail_run(runner.lease, None)
        assert (await client.delete(f"/conversations/{room}", headers=headers())).status_code == 204
        async with store.engine.connect() as db:
            assert not await db.scalar(sa.select(run_bases.c.run_id).limit(1))


async def test_cross_step_output_and_cross_conversation_base_are_rejected(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        other = await conversation(client)
        await receipt(client, room, "test", "a")
        run = await store.claim_run("first", 60)
        ctx = await load(store, run, api.state.settings)
        sid, req = await ctx.prepare_model_step(1, 2)
        execution = RunExecution(store, run)
        await execution.checkpoint_model(sid, req, ctx)
        await store.finish_step(execution.lease, sid, output=response("call"))
        model, tool = await store.list_steps(run["id"])
        assert model["output_message_id"] and not tool["output_message_id"]
        for stmt in (
            steps.update()
            .where(steps.c.id == tool["id"])
            .values(output_message_id=model["output_message_id"]),
            run_bases.update().where(run_bases.c.run_id == run["id"]).values(conversation_id=other),
        ):
            with pytest.raises(sa.exc.IntegrityError):
                async with store.transaction() as db:
                    await db.execute(stmt)


@pytest.mark.parametrize("failure", ["definition", "digest"])
async def test_admission_fails_closed_on_changed_definitions_or_tampered_parts(tmp_path, failure):
    from app.workspace.document_tools import register_document_tools

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store, settings = api.state.store, api.state.settings
        room = await conversation(client)
        await receipt(client, room, "accepted", "a")
        run = await store.claim_run("first", 60)
        registry = ToolRegistry()
        register_document_tools(registry, store.workspace)
        ctx = await RunContext.load(store, StubModel(), registry, settings, run)
        sid, _ = await ctx.prepare_model_step(1, 3)
        recovered = await takeover(store, run)
        if failure == "digest":
            (step,) = await store.list_steps(run["id"])
            async with store.transaction() as db:
                await db.execute(
                    execution_parts.update()
                    .where(
                        execution_parts.c.run_id == run["id"],
                        execution_parts.c.digest == step["input_state"]["current_state"],
                    )
                    .values(body="{}")
                )
        with pytest.raises(ExecutionError) as exc:
            if failure == "definition":
                await load(store, recovered, settings)
            else:
                loaded = await RunContext.load(store, StubModel(), registry, settings, recovered)
                await loaded.prepare_model_step(1, 3, step_id=sid)
        assert exc.value.error.code == "worker_interrupted"
        (step,) = await store.list_steps(run["id"])
        assert step["execution"] is None and not step["attempt_registrations"]


@pytest.mark.parametrize("upgrade", [True, False])
async def test_migration_preserves_user_only_queue_and_refuses_active_execution(tmp_path, upgrade):
    from conftest import migrate
    from test_object_schema import downgrade

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        room = await conversation(client)
        mid = await receipt(client, room, "queued", "a")
        original = await inspect_message(store, mid)
        async with store.transaction() as db:
            await db.run_sync(downgrade)
        async with store.transaction() as db:
            await db.run_sync(migrate)
        assert await inspect_message(store, mid) == original
        if upgrade:
            async with store.transaction() as db:
                await db.run_sync(downgrade)
            assert await store.claim_run("first", 60)
            with pytest.raises(sa.exc.DBAPIError, match="offline conversion"):
                async with store.transaction() as db:
                    await db.run_sync(migrate)
            async with store.engine.connect() as db:
                revision = await db.scalar(sa.text("SELECT version_num FROM alembic_version"))
                assert revision == "0028_message_batches"
            return
        assert await store.claim_run("first", 60)
        with pytest.raises(sa.exc.DBAPIError, match="Cannot discard"):
            async with store.transaction() as db:
                await db.run_sync(downgrade)
        await store.check_schema()
