import asyncio

import pytest
from app.agent.model_wire import model_input
from app.contracts import ModelResponse, ToolCall, failure
from conftest import (
    StubModel,
    conversation,
    headers,
    message_run_id,
    persisted_events,
    post_message,
    running_app,
    submit,
    wait_run,
)
from test_file_upload_http import paper, pdf_upload


class GatedModel(StubModel):
    def __init__(self, *, first_response=None, first_error=None):
        self.started, self.release = asyncio.Event(), asyncio.Event()
        self.contexts = []
        self.first_response = first_response
        self.first_error = first_error

    async def complete(self, context):
        self.contexts.append(context.model_copy(deep=True))
        if len(self.contexts) == 1:
            self.started.set()
            await self.release.wait()
            if self.first_error:
                raise self.first_error
            return self.first_response
        return ModelResponse(text="Next answer")


async def supplement(client, conv, text, key, *, file_ids=(), user="user-a"):
    return await post_message(client, conv, text, headers(user, key), attachment_ids=file_ids)


@pytest.mark.parametrize("policy", ["p1", "rolling"])
@pytest.mark.parametrize("loop_mode", ["observe", "enforce"])
async def test_supplement_enters_next_model_request_after_tool_result(tmp_path, policy, loop_mode):
    model = GatedModel(
        first_response=ModelResponse(
            tool_calls=[ToolCall(id="search", name="web_search", arguments={"query": "example"})]
        )
    )
    async with running_app(tmp_path, model=model, context_policy=policy, loop_mode=loop_mode) as (
        api,
        client,
    ):
        conv = await conversation(client)
        upload = await pdf_upload(client, paper("Example evidence"))
        assert upload.status_code == 201
        file_id = upload.json()["id"]
        run_id = (await submit(client, conv, "Initial question")).json()["run_id"]
        await asyncio.wait_for(model.started.wait(), 3)
        cross = await supplement(client, conv, "Foreign", "foreign", user="user-b")
        assert cross.status_code == 404
        wrong = await client.post(
            f"/conversations/{conv}/messages",
            json={"message": "Wrong target", "target_run_id": run_id},
            headers=headers(key="cross"),
        )
        assert wrong.status_code == 422
        first, retry = await asyncio.gather(
            *[
                supplement(client, conv, "Use the new PDF", "same", file_ids=[file_id])
                for _ in range(2)
            ]
        )
        assert first.status_code == retry.status_code == 202
        assert first.json() == retry.json()
        assert first.json()["conversation_id"] == conv
        assert await message_run_id(client, conv, first.json()["message_id"], headers()) == run_id
        conflict = await supplement(client, conv, "Different", "same")
        assert conflict.status_code == 409
        pending = (await client.get(f"/conversations/{conv}/messages", headers=headers())).json()[
            "messages"
        ]
        assert [(m["content"], m["input_state"]) for m in pending] == [
            ("Initial question", "consumed"),
            ("Use the new PDF", "pending"),
        ]
        assert pending[1]["attachment_ids"] == [file_id]
        model.release.set()
        assert (await wait_run(client, run_id))["state"] == "succeeded"
        first, second = [model_input(request) for request in model.contexts]
        roles = [m["role"] for m in second["messages"]]
        assert file_id not in str(first["messages"])
        assert first["messages"][-1]["content"] == "Initial question"
        assert second["messages"][-1]["content"] == "Use the new PDF"
        if loop_mode == "observe":
            assert roles == ["system", "user", "user", "assistant", "tool", "user", "user"]
            runtime_meta, initial, assistant, tool, metadata = second["messages"][1:6]
            assert "Tool calls remaining in this run" in runtime_meta["content"]
            assert initial["content"] == "Initial question"
        else:
            assert roles == ["system", "user", "assistant", "tool", "user", "user"]
            initial, assistant, tool, metadata = second["messages"][1:5]
            assert initial["content"] == "Initial question"
            assert "Tool calls remaining" not in metadata["content"]
            assert first["messages"] == second["messages"][: len(first["messages"])]
        assert file_id in metadata["content"]
        assert file_id not in second["messages"][0]["content"]
        assert assistant["tool_calls"][0]["id"] == tool["tool_call_id"]
        assert [step["kind"] for step in await api.state.store.list_steps(run_id)] == [
            "model",
            "tool",
            "model",
        ]
        events = await persisted_events(api.state.store, run_id)
        applied = [e for e in events if e["type"] == "inputs.applied"]
        assert [e["data"]["message_ids"] for e in applied] == [[m["id"]] for m in pending]
        model_starts = [
            event
            for event in events
            if event["type"] == "step.started" and event["data"]["kind"] == "model"
        ]
        context_events = [event for event in events if event["type"] == "context.stats"]
        assert [event["step_id"] for event in context_events] == [
            event["step_id"] for event in model_starts
        ]
        for start, consumed, stats in zip(model_starts, applied, context_events, strict=True):
            assert start["step_id"] == consumed["step_id"]
            assert start["seq"] < consumed["seq"] < stats["seq"]
        assert "followup_run_id" not in events[-1]["data"]
        history = (await client.get(f"/conversations/{conv}/messages", headers=headers())).json()[
            "messages"
        ]
        assert [m["content"] for m in history] == [
            "Initial question",
            "Use the new PDF",
            "Next answer",
        ]
        assert all("pending_input" not in m for m in history)


@pytest.mark.parametrize("fails", [False, True])
async def test_unread_supplements_start_one_followup_run(tmp_path, fails):
    model = GatedModel(
        first_response=ModelResponse(text="First answer"),
        first_error=failure("upstream_transient", "test_error", "Model failed", "model")
        if fails
        else None,
    )
    async with running_app(tmp_path, model=model) as (api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv, "Initial question")).json()["run_id"]
        await asyncio.wait_for(model.started.wait(), 3)
        submitted = []
        for i in (1, 2):
            response = await supplement(client, conv, f"Supplement {i}", f"supplement-{i}")
            assert response.status_code == 202
            submitted.append(response.json()["message_id"])
            assert await message_run_id(client, conv, submitted[-1], headers()) == run_id
        model.release.set()
        assert (await wait_run(client, run_id))["state"] == ("failed" if fails else "succeeded")
        terminal = (await persisted_events(api.state.store, run_id, after=2))[-1]
        assert terminal["type"] == "run.finished"
        followup = terminal["data"]["followup_run_id"]
        assert (await wait_run(client, followup))["state"] == "succeeded"
        expected = [("user", "Initial question")]
        if not fails:
            expected.append(("assistant", "First answer"))
        expected.extend([("user", "Supplement 1"), ("user", "Supplement 2")])
        assert [
            (m.role, m.content) for m in model.contexts[1].messages if m.role != "reference"
        ] == (expected)
        retry = await supplement(client, conv, "Supplement 1", "supplement-1")
        assert retry.json()["message_id"] == submitted[0]
        for mid in submitted:
            assert await message_run_id(client, conv, mid, headers()) == followup
        assert len(model.contexts) == 2
        after = await submit(client, conv, "After completion", key="after")
        assert after.status_code == 202 and "supplement" not in after.json()
        assert await wait_run(client, after.json()["run_id"])
        assert [m.content for m in model.contexts[2].messages if m.role != "reference"][-2:] == [
            "Next answer",
            "After completion",
        ]


async def test_supplement_that_exceeds_remaining_input_budget_is_forwarded(tmp_path):
    model = GatedModel(
        first_response=ModelResponse(
            tool_calls=[ToolCall(id="search", name="web_search", arguments={"query": "example"})]
        )
    )
    async with running_app(tmp_path, model=model, model_input_tokens=9_000) as (api, client):
        conv = await conversation(client)
        run_id = (await submit(client, conv, "甲" * 2900)).json()["run_id"]
        await asyncio.wait_for(model.started.wait(), 3)
        text = "乙" * 2900
        response = await supplement(client, conv, text, "over-budget")
        assert response.status_code == 202
        assert (
            await message_run_id(client, conv, response.json()["message_id"], headers()) == run_id
        )
        model.release.set()
        assert (await wait_run(client, run_id))["state"] == "succeeded"
        followup = (await persisted_events(api.state.store, run_id))[-1]["data"]["followup_run_id"]
        assert (await wait_run(client, followup))["state"] == "succeeded"
        business = [
            context for context in model.contexts if not context.context_stats.get("summary")
        ]
        assert len(business) == 3
        assert all(m.content != text for m in business[1].messages)
        assert business[2].messages[-1].content == text
        summaries = [context for context in model.contexts if context.context_stats.get("summary")]
        # Only the successor may include this newly admitted question as a reference.
        for summary in summaries:
            assert summary.config.loop_closing
            assert summary.tools == business[2].tools
            assert model.contexts.index(summary) > model.contexts.index(business[1])
