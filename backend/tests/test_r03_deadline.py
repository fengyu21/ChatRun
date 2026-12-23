import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from app.agent.visible_output import VisibleOutput
from app.config import Settings
from app.contracts import ModelResponse, ToolCall
from app.db.execution import RunExecution
from app.db.run_lease import (
    EXECUTION_TIMEOUT,
    LeaseLost,
    RunCancelled,
    RunDeadlineExceeded,
    RunLease,
)
from app.db.schema import runs
from app.worker import Worker
from app.workspace.reports import Reports
from conftest import (
    FakeWebSearch,
    StubModel,
    auth,
    conversation,
    headers,
    running_app,
    wait_run,
)
from test_r02_chat_history import inspect_message, receipt, transcript


@pytest.mark.parametrize("cause", ["deadline", "handoff", "unrelated"])
async def test_pending_rollback_during_agent_exit(tmp_path, cause):
    started = asyncio.Event()
    checks, failures = [], []

    async def execute(*args):
        started.set()
        if cause != "unrelated":
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                raise sa.exc.PendingRollbackError("interrupted rollback") from None
        raise sa.exc.PendingRollbackError("ordinary failure")

    async def remaining(lease):
        checks.append(lease)
        if len(checks) > 1:
            raise RunDeadlineExceeded(lease.run_id)
        return 0.01 if cause == "deadline" else 60

    async def fail(lease, error):
        failures.append(error.code)

    store = SimpleNamespace(execution_time_left=remaining, fail_run=fail)
    worker = Worker(store, SimpleNamespace(execute=execute), Settings(file_root=tmp_path))
    lease = RunLease("run", worker.id, 1)
    task = asyncio.create_task(
        worker._run_agent({"execution_deadline": True}, lease, asyncio.Event(), VisibleOutput())
    )
    await started.wait()
    if cause == "handoff":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not failures
    else:
        await task
        assert failures == ["execution_timeout" if cause == "deadline" else "internal_error"]
    assert checks == [lease] * (2 if cause == "deadline" else 1)


@pytest.mark.parametrize("early_alarm", [False, True])
async def test_whole_run_timeout_stops_model_and_transfers_supplement(
    tmp_path, monkeypatch, early_alarm
):
    started, interrupted = asyncio.Event(), asyncio.Event()
    clock = asyncio.get_running_loop()
    timer_ready, early_remaining = clock.create_future(), clock.create_future()
    release_clock = asyncio.Event()

    class WaitingModel(StubModel):
        async def complete(self, request):
            latest = [item.content for item in request.messages if item.role == "user"][-1]
            if latest != "First input":
                return ModelResponse(text="Follow-up reply")
            started.set()
            try:
                await asyncio.Future()
            finally:
                interrupted.set()

    async with running_app(
        tmp_path,
        model=WaitingModel(),
        run_execution_seconds=60,
        model_timeout=30,
    ) as (api, client):
        room = await conversation(client)
        store = api.state.store
        get_time_left = store.execution_time_left
        reschedule = asyncio.Timeout.reschedule
        agent = None

        async def observe_database_clock(lease):
            nonlocal agent
            remaining = await get_time_left(lease)
            if agent is None:
                agent = asyncio.current_task()
            elif early_alarm and not early_remaining.done():
                early_remaining.set_result(remaining)
                await release_clock.wait()
                return min(remaining, 0.001)
            return remaining

        def observe_timer(timer, when):
            if agent is not None and asyncio.current_task() is agent and not timer_ready.done():
                timer_ready.set_result(timer)
            return reschedule(timer, when)

        monkeypatch.setattr(store, "execution_time_left", observe_database_clock)
        monkeypatch.setattr(asyncio.Timeout, "reschedule", observe_timer)
        first = await receipt(client, room, "First input", "first")
        async with asyncio.timeout(5):
            await started.wait()
        rid = (await inspect_message(store, first))["run_id"]
        late = await receipt(client, room, "Supplement", "late")
        assert (await inspect_message(store, late))["run_id"] == rid
        async with asyncio.timeout(5):
            timer = await timer_ready
            try:
                if early_alarm:
                    timer.reschedule(clock.time())
                    assert await early_remaining > 0
                    active = await client.get(f"/runs/{rid}", headers=headers())
                    assert active.json()["state"] == "running"
                async with store.transaction() as db:
                    await db.execute(
                        runs.update()
                        .where(runs.c.id == rid)
                        .values(execution_deadline=sa.func.clock_timestamp())
                    )
                if not early_alarm:
                    timer.reschedule(clock.time())
            finally:
                release_clock.set()
        run = await wait_run(client, rid)
        assert run["state"] == "failed" and run["error"]["code"] == "execution_timeout"
        assert interrupted.is_set()
        events, _ = await store.read_events(auth(), rid, 0)
        (terminal,) = [event for event in events if event["type"] == "run.finished"]
        successor = terminal["data"]["followup_run_id"]
        assert (await wait_run(client, successor))["state"] == "succeeded"
        assert [row["content"] for row in await transcript(client, room)] == [
            "First input",
            "Supplement",
            "Follow-up reply",
        ]


@pytest.mark.parametrize("cancel", [False, True])
async def test_claim_deadline_survives_renewal_and_takeover_without_a_step(tmp_path, cancel):
    async with running_app(tmp_path, embedded_worker=False, run_execution_seconds=123) as (
        api,
        client,
    ):
        room = await conversation(client)
        store = api.state.store
        mid = await receipt(client, room, "Hello", "first")
        rid = (await inspect_message(store, mid))["run_id"]
        run = await store.claim_run("first", 30)
        deadline = run["execution_deadline"]
        assert deadline - datetime.fromisoformat(run["started_at"]) == timedelta(seconds=123)
        lease = RunLease.from_run(run)
        assert await store.renew_lease(lease, 30)
        async with store.transaction() as db:
            await db.execute(
                runs.update().where(runs.c.id == rid).values(lease_until=sa.func.clock_timestamp())
            )
        recovery = await store.reap_expired("replacement", 30)
        assert recovery.run["execution_deadline"] == deadline
        assert recovery.run["execution_limits"] == run["execution_limits"]
        with pytest.raises(LeaseLost):
            await store.fail_run(lease, EXECUTION_TIMEOUT)
        if cancel:
            response = await client.post(f"/runs/{rid}/cancel", headers=headers())
            assert response.status_code == 202
        async with store.transaction() as db:
            await db.execute(
                runs.update()
                .where(runs.c.id == rid)
                .values(execution_deadline=sa.func.clock_timestamp())
            )
        with pytest.raises(RunCancelled if cancel else RunDeadlineExceeded):
            await RunExecution(store, recovery.run).initialize(api.state.settings)
        await store.fail_run(RunLease.from_run(recovery.run), EXECUTION_TIMEOUT)
        public = await wait_run(client, rid)
        assert public["state"] == ("cancelled" if cancel else "failed")
        assert public["error"] is None if cancel else public["error"]["code"] == "execution_timeout"


async def test_expired_takeover_never_sends_new_work(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        room = await conversation(client)
        store = api.state.store
        mid = await receipt(client, room, "Hello", "first")
        rid = (await inspect_message(store, mid))["run_id"]
        run = await store.claim_run("first", 30)
        async with store.transaction() as db:
            await db.execute(
                runs.update()
                .where(runs.c.id == rid)
                .values(
                    execution_deadline=sa.func.clock_timestamp(),
                    lease_until=sa.func.clock_timestamp(),
                )
            )
        recovered = await store.reap_expired("replacement", 30)
        assert recovered.run_id == rid and recovered.run is None
        with pytest.raises(LeaseLost):
            await store.start_step(run, "model", 1)
        assert (await wait_run(client, rid))["error"]["code"] == "execution_timeout"


async def test_changing_search_queries_end_at_whole_run_deadline(tmp_path):
    searches = []

    class DistinctSearch(FakeWebSearch):
        async def search(self, query):
            searches.append(query)
            return await super().search(query)

    class KeepsSearching(StubModel):
        async def complete(self, context):
            await asyncio.sleep(0.05)
            index = len(context.tool_results)
            return ModelResponse(
                tool_calls=[
                    ToolCall(
                        id=f"search-{index}",
                        name="web_search",
                        arguments={"query": f"query-{index}"},
                    )
                ]
            )

    async with running_app(
        tmp_path,
        model=KeepsSearching(),
        search=DistinctSearch(),
        run_execution_seconds=2,
    ) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Hello", "first")
        rid = (await inspect_message(api.state.store, mid))["run_id"]
        public = await wait_run(client, rid)
        assert public["state"] == "failed" and public["error"]["code"] == "execution_timeout"
        assert len(searches) >= 2 and len(set(searches)) == len(searches)
        trace, _ = await api.state.store.read_events(auth(), rid, 0)
        assert all("loop" not in event["data"].get("observation", {}) for event in trace)


async def test_timeout_during_unacknowledged_report_does_not_transfer(tmp_path, monkeypatch):
    staged = asyncio.Event()
    write_report = Reports.stage_report

    async def lose_result(workspace, context, name, body):
        await write_report(workspace, context, name, body)
        staged.set()
        await asyncio.Future()

    monkeypatch.setattr(Reports, "stage_report", lose_result)

    class ReportModel(StubModel):
        async def complete(self, context):
            return ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="report",
                        name="create_report",
                        arguments={"title": "Test", "markdown": "A report"},
                    )
                ]
            )

    async with running_app(
        tmp_path,
        model=ReportModel(),
        run_execution_seconds=2.5,
    ) as (api, client):
        room = await conversation(client)
        first = await receipt(client, room, "Create a report", "write")
        async with asyncio.timeout(5):
            await staged.wait()
        supplement = await receipt(client, room, "Another request", "late")
        store = api.state.store
        rid = (await inspect_message(store, first))["run_id"]
        run = await wait_run(client, rid)
        assert run["state"] == "failed" and run["error"]["code"] == "execution_timeout"
        events, _ = await store.read_events(auth(), rid, 0)
        (terminal,) = [event for event in events if event["type"] == "run.finished"]
        assert "followup_run_id" not in terminal["data"]
        assert (await inspect_message(store, supplement))["run_id"] == rid
        assert [
            row["input_state"] for row in await transcript(client, room) if row["id"] == supplement
        ] == ["unexecuted"]


def test_retired_chat_setting_cannot_disable_deadlines(monkeypatch):
    monkeypatch.setenv("P02_CHAT_V2", "0")
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    settings = Settings.from_env()
    assert not hasattr(settings, "chat_v2")
    assert settings.run_execution_seconds > 0
