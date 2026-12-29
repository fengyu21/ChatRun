import json
import os
from collections import defaultdict

import pytest
from app.agent.model_wire import model_input
from app.db.execution import RunExecution
from app.db.schema import conversation_memory, memory_entries, memory_receipts, runs, steps
from app.memory import MEMORY_TOOL
from conftest import chat_chunk, conversation, database_settings
from fastapi import Request
from fastapi.responses import StreamingResponse
from test_memory import NEW, OLD, memory_text, results, rows
from test_step_recovery import execution, tool
from test_worker_processes import (
    ProcessHarness,
    Upstream,
    expire_stopped_lease,
    upstream_server,
    wait_marker,
)

BUDGET_MEMORY = "x" * 450

pytestmark = pytest.mark.skipif(
    os.getenv("P45_PROCESS_ACCEPTANCE") != "1", reason="Requires independent API and workers"
)


class MemoryUpstream(Upstream):
    def __init__(self):
        super().__init__()
        self.requests = defaultdict(list)
        self.entry_id = None

    async def complete(self, request: Request):
        body = await request.json()
        marker = next(
            item["content"].removeprefix("P32 ")
            for item in reversed(body["messages"])
            if item["role"] == "user" and (item["content"] or "").startswith("P32 ")
        )
        self.requests[marker].append(body)
        arguments = {
            "seed": {"operation": "add", "kind": "user", "content": OLD},
            "seed-budget": {"operation": "add", "kind": "user", "content": BUDGET_MEMORY},
            "budget": {"operation": "list"},
            "add": {"operation": "add", "kind": "user", "content": OLD},
            "update": {"operation": "update", "id": self.entry_id, "content": NEW},
            "remove": {"operation": "remove", "id": self.entry_id},
        }.get(marker)
        calls = (
            []
            if not arguments or results(body)
            else [tool(f"memory-{marker}", MEMORY_TOOL, **arguments)]
        )

        async def stream():
            def frame(**chunk):
                return "data: " + json.dumps(chat_chunk(**chunk)) + "\n\n"

            if calls:
                yield frame(delta={"tool_calls": [{"index": 0, **calls[0]}]})
                yield frame(finish="tool_calls")
            else:
                yield frame(delta={"content": "Completed."})
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")


class MemoryHarness(ProcessHarness):
    probe_file = "p45_worker_probe.py"

    def __init__(self, settings, directory, upstream_url):
        super().__init__(settings, directory, upstream_url)
        self.env.update(P45_MEMORY_ENABLED="1", P32_LEASE_SECONDS="12")


async def seed_memory(h, upstream, marker="seed"):
    seed = await h.worker("seed")
    initial = await h.send(await conversation(h.client), marker)
    await execution(h, initial)
    (entry,) = await rows(h.store, memory_entries)
    upstream.entry_id = entry["id"]
    await seed.kill()


@pytest.mark.parametrize("operation", ["add", "update", "remove"])
async def test_takeover_reuses_committed_memory_receipt(tmp_path, operation):
    upstream = MemoryUpstream()
    async with upstream_server(upstream) as base:
        h = MemoryHarness(await database_settings(tmp_path), tmp_path, base)
        try:
            await h.start_api()
            if operation != "add":
                await seed_memory(h, upstream)
            room = await conversation(h.client)
            a = await h.worker("a", "memory-effect")
            run_id = await h.send(room, operation)
            hold = await wait_marker(h, "p45-held")
            assert hold["run_id"] == run_id
            (receipt,) = await rows(h.store, memory_receipts, run_id=run_id)
            assert receipt["operation"] == operation and receipt["step_id"] == hold["step_id"]
            committed = await rows(h.store, memory_entries)
            pending = await h.store.list_steps(run_id)
            assert pending[-1]["output"] is None and pending[-1]["state"] == "running"
            basis = pending[0]["execution"]["memory_versions"]
            assert basis == ({} if operation == "add" else {upstream.entry_id: 1})
            await a.kill()
            await expire_stopped_lease(h, run_id, 1)
            await h.worker("b")
            _, trace, finished = await execution(h, run_id)
            assert await rows(h.store, memory_receipts, run_id=run_id) == [receipt]
            assert await rows(h.store, memory_entries) == committed
            assert (await h.row(runs, run_id))["fencing_token"] == 2
            assert finished[1]["attempt"] == 1
            recovery = [
                item["data"]["outcome"] for item in trace if item["type"] == "run.recovery_result"
            ]
            assert "verified_effect" in recovery
            original, actual = upstream.requests[operation]
            assert results(actual)[0]["result"] == receipt["result"]
            assert memory_text(actual) == memory_text(original)
            if operation == "remove":
                assert not committed and receipt["versions"] == {upstream.entry_id: None}
            else:
                (entry,) = committed
                assert entry["revision"] == (1 if operation == "add" else 2)
                assert entry["content"] == (OLD if operation == "add" else NEW)
        finally:
            await h.close()


async def test_takeover_budgets_unregistered_tool_with_frozen_memory(tmp_path):
    upstream = MemoryUpstream()
    async with upstream_server(upstream) as base:
        h = MemoryHarness(await database_settings(tmp_path), tmp_path, base)
        try:
            await h.start_api()
            await seed_memory(h, upstream, "seed-budget")
            room = await conversation(h.client)
            a = await h.worker("a", "tool-unregistered")
            run_id = await h.send(room, "budget")
            hold = await wait_marker(h, "p45-held")
            assert hold["run_id"] == run_id and hold["budget"] > 0
            model, pending = await h.store.list_steps(run_id)
            assert model["kind"] == "model" and model["output"] is not None
            assert pending["state"] == "pending" and pending["attempt"] == 0
            assert pending["started_at"] is pending["execution"] is None
            assert pending["parent_step_id"] == model["id"]
            (original,) = upstream.requests["budget"]
            assert BUDGET_MEMORY in memory_text(original)

            await a.kill()
            await expire_stopped_lease(h, run_id, 1)
            await h.worker("b")
            _, _, finished = await execution(h, run_id)
            assert (await h.row(runs, run_id))["fencing_token"] == 2
            (tool_step,) = [step for step in finished if step["kind"] == "tool"]
            assert tool_step["id"] == pending["id"]
            assert tool_step["parent_step_id"] == model["id"]
            assert tool_step["execution"]["budget"] == hold["budget"]
            _, continued = upstream.requests["budget"]
            assert memory_text(continued) == memory_text(original)
        finally:
            await h.close()


async def test_legacy_frozen_request_recovers_before_memory_initialization(tmp_path):
    upstream = MemoryUpstream()
    async with upstream_server(upstream) as base:
        h = MemoryHarness(await database_settings(tmp_path), tmp_path, base)
        try:
            await h.start_api()
            await seed_memory(h, upstream)
            room = await conversation(h.client)
            a = await h.worker("legacy", "legacy-manifest", P45_MEMORY_ENABLED="0")
            run_id = await h.send(room, "legacy")
            hold = await wait_marker(h, "p45-held")
            assert hold["run_id"] == run_id
            (model,) = await h.store.list_steps(run_id)
            original = {
                key: val
                for key, val in model["execution"].items()
                if key not in {"memory_versions", "memory_write_allowed"}
            }
            async with h.store.transaction() as db:
                await db.execute(
                    steps.update().where(steps.c.id == model["id"]).values(execution=original)
                )
            prior = await h.row(runs, run_id)
            (model,) = await h.store.list_steps(run_id)
            saved, _ = await RunExecution(h.store, prior).restore_model(model, [model])
            await a.kill()
            await expire_stopped_lease(h, run_id, 1)
            await h.worker("current")
            await execution(h, run_id)
            (sent,) = upstream.requests["legacy"]
            assert model_input(saved) == {key: sent[key] for key in ("messages", "tools")}
            assert not await rows(h.store, conversation_memory, conversation_id=room)
            next_run = await h.send(room, "post-upgrade")
            await execution(h, next_run)
            assert OLD in memory_text(upstream.requests["post-upgrade"][0])
        finally:
            await h.close()
