import asyncio

import pytest
import sqlalchemy as sa
from app.agent.context import LOOP_CLOSE
from app.agent.model_wire import model_input
from app.agent.runtime import AgentLoop
from app.agent.tool_loop import LOOP_VERSION, ToolLoop
from app.agent.tools import ToolRegistry
from app.agent.web_search import register_web_search
from app.contracts import ModelResponse, ToolCall
from app.db.schema import runs
from conftest import FakeWebSearch, StubModel, auth, conversation, running_app, wait_run
from test_chat_history import inspect_message, receipt


def test_detector_matches_periods_without_mistaking_new_results_or_inputs_for_repeats():
    loop = ToolLoop(dict(version=LOOP_VERSION, mode="enforce", max_period=5, window=30))
    for number, value in enumerate("ABAB"):
        loop.record([(str(number), {"epoch": 1, "input": value, "result": value.lower()})])
    planned = loop.decisions(1, ["A", "B", "other"])
    assert [item.get("action") for item in planned] == ["warn", "warn", None]
    assert planned[0]["steps"] == ["2", "3"] and planned[0]["period"] == 2
    loop.record([("warn-a", planned[0]), ("warn-b", planned[1])])
    assert loop.decisions(1, ["A"])[0]["action"] == "repeat"
    assert "action" not in loop.decisions(2, ["A"])[0]
    loop.record([("updated", {"epoch": 1, "input": "A", "result": "new version"})])
    assert "action" not in loop.decisions(1, ["B"])[0]


def look(index, query="same query"):
    return ModelResponse(
        tool_calls=[
            ToolCall(
                id=f"search-{index}",
                name="web_search",
                arguments={"query": query},
            )
        ]
    )


class RecordingSearch(FakeWebSearch):
    def __init__(self):
        self.queries = []

    async def search(self, query):
        self.queries.append(query)
        return await super().search(query)


@pytest.mark.parametrize("behavior", ["observe", "correct", "finish", "refuse"])
async def test_loop_warns_once_and_closes_once(tmp_path, behavior):
    requests, search = [], RecordingSearch()

    class RepeatedSearch(StubModel):
        async def complete(self, request):
            requests.append(request)
            if request.config.loop_closing:
                previous = requests[-2]
                assert request.tools == previous.tools and request.tools
                assert request.system_instruction == previous.system_instruction
                assert request.messages[-1].role == "reference"
                assert request.messages[-1].content == LOOP_CLOSE.strip()
                assert model_input(request)["tool_choice"] == "none"
                return look(99) if behavior == "refuse" else ModelResponse(text="Partial answer")
            if behavior == "observe" and len(requests) == 4:
                return ModelResponse(text="Observed answer")
            if behavior == "correct" and len(requests) >= 4:
                return look(4, "new query") if len(requests) == 4 else ModelResponse(text="Answer")
            return look(len(requests))

    async with running_app(
        tmp_path,
        model=RepeatedSearch(),
        search=search,
        loop_mode="observe" if behavior == "observe" else "enforce",
    ) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Hello", "first")
        rid = (await inspect_message(api.state.store, mid))["run_id"]
        public = await wait_run(client, rid)
        if behavior == "refuse":
            assert public["state"] == "failed" and public["error"]["code"] == "loop_detected"
        else:
            assert public["state"] == "succeeded", public
        events, _ = await api.state.store.read_events(auth(), rid, 0)
        detected = [
            event["data"]["observation"]["loop"]["action"]
            for event in events
            if event["type"] == "step.finished" and "loop" in event["data"].get("observation", {})
        ]
        expected = {
            "observe": ["observe"],
            "correct": ["warn"],
            "finish": ["warn", "repeat"],
            "refuse": ["warn", "repeat"],
        }
        assert detected == expected[behavior]
        assert (
            search.queries
            == ["same query", "same query"]
            + {
                "observe": ["same query"],
                "correct": ["new query"],
                "finish": [],
                "refuse": [],
            }[behavior]
        )
        assert sum(request.config.loop_closing for request in requests) == (
            behavior in {"finish", "refuse"}
        )


async def test_consumed_supplement_resets_loop_correction(tmp_path):
    at_warning, proceed = asyncio.Event(), asyncio.Event()
    requests, search = [], RecordingSearch()

    class WithSupplement(StubModel):
        async def complete(self, request):
            requests.append(request)
            index = len(requests)
            if index == 4:
                at_warning.set()
                await proceed.wait()
            if index in {5, 6}:
                assert not request.config.loop_closing
                assert any(item.content == "new instructions" for item in request.messages)
            return look(index) if index < 6 else ModelResponse(text="Answer after supplement")

    async with running_app(
        tmp_path,
        model=WithSupplement(),
        search=search,
        loop_mode="enforce",
        max_tool_calls=8,
    ) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Initial input", "first")
        try:
            async with asyncio.timeout(5):
                await at_warning.wait()
            follow = await receipt(client, room, "new instructions", "supplement")
        finally:
            proceed.set()
        rid = (await inspect_message(api.state.store, mid))["run_id"]
        assert (await wait_run(client, rid))["state"] == "succeeded"
        assert (await inspect_message(api.state.store, follow))["consumed_step_id"] is not None
        assert search.queries == ["same query"] * 3


async def test_repeated_invalid_arguments_get_corrective_reply_without_dispatch(tmp_path):
    search, replies = RecordingSearch(), []

    class InvalidArguments(StubModel):
        async def complete(self, request):
            replies[:] = [result.result for result in request.tool_results]
            count = len(replies)
            if count == 3:
                return ModelResponse(text="I could not formulate a valid query.")
            return ModelResponse(
                tool_calls=[
                    ToolCall(
                        id=f"invalid-{count}",
                        name="web_search",
                        arguments={"query": " "},
                    )
                ]
            )

    async with running_app(tmp_path, model=InvalidArguments(), search=search) as (
        api,
        client,
    ):
        room = await conversation(client)
        mid = await receipt(client, room, "Hello", "first")
        rid = (await inspect_message(api.state.store, mid))["run_id"]
        assert (await wait_run(client, rid))["state"] == "succeeded"
        assert [result["error"]["code"] for result in replies[:2]] == [
            "search_arguments_invalid"
        ] * 2
        assert replies[2]["warning"] == "tool_loop_detected"
        assert search.queries == []
        tool_steps = [
            step for step in await api.state.store.list_steps(rid) if step["kind"] == "tool"
        ]
        assert [step["attempt_token"] for step in tool_steps] == [None, None, None]


@pytest.mark.parametrize("cut_after", ["warn", "repeat"])
async def test_recovery_does_not_repeat_warning_or_final_request(tmp_path, monkeypatch, cut_after):
    search, requests = RecordingSearch(), []

    class Repeating(StubModel):
        async def complete(self, request):
            requests.append(request)
            if request.config.loop_closing:
                return ModelResponse(text="Recovered answer")
            return look(len(requests))

    async def allowed():
        return None

    async with running_app(tmp_path, embedded_worker=False, loop_mode="enforce") as (
        api,
        client,
    ):
        room = await conversation(client)
        store = api.state.store
        mid = await receipt(client, room, "Hello", "first")
        rid = (await inspect_message(store, mid))["run_id"]
        first = await store.claim_run("first", 30)
        tools = ToolRegistry()
        register_web_search(tools, search)
        agent = AgentLoop(store, Repeating(), tools, api.state.settings)
        finish = store.finish_step
        committed = asyncio.Event()

        async def stop_after_commit(*args, **kwargs):
            await finish(*args, **kwargs)
            observation = kwargs.get("observation") or {}
            if observation.get("loop", {}).get("action") == cut_after and not committed.is_set():
                committed.set()
                await asyncio.Future()

        monkeypatch.setattr(store, "finish_step", stop_after_commit)
        driving = asyncio.create_task(agent.execute(first, allowed))
        try:
            async with asyncio.timeout(5):
                await committed.wait()
        finally:
            driving.cancel()
            with pytest.raises(asyncio.CancelledError):
                await driving
        async with store.transaction() as db:
            await db.execute(
                runs.update().where(runs.c.id == rid).values(lease_until=sa.func.clock_timestamp())
            )
        second = (await store.reap_expired("second", 30)).run
        await agent.execute(second, allowed)
        assert (await wait_run(client, rid))["state"] == "succeeded"
        trace, _ = await store.read_events(auth(), rid, 0)
        assert [
            event["data"]["observation"]["loop"]["action"]
            for event in trace
            if "loop" in event["data"].get("observation", {})
        ] == ["warn", "repeat"]
        assert sum(request.config.loop_closing for request in requests) == 1
        assert search.queries == ["same query", "same query"]
