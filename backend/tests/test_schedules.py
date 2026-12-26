import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import sqlalchemy as sa
from app.contracts import ModelResponse, ToolCall
from app.db.schema import memberships, run_files, runs, schedules
from app.schedules import occurrence
from conftest import (
    RecordingSearch,
    StubModel,
    conversation,
    database_settings,
    headers,
    persisted_events,
    submit,
    submit_with_headers,
    wait_run,
)
from test_file_upload_http import live_api, paper, pdf_upload

START = datetime(2026, 1, 1, 0, tzinfo=UTC)
FRIDAY = datetime(2026, 1, 2, 1, tzinfo=UTC)
WEEK = timedelta(days=7)
INSTRUCTION = "每周五搜索项目 X 本周更新，发简报到本对话"


class Clock:
    now = START

    def __call__(self):
        return self.now


class ScheduledModel(StubModel):
    def __init__(self):
        self.first_requests = []
        self.called = asyncio.Event()

    async def complete(self, context):
        current = [m.content for m in context.messages if m.role == "user"][-1]
        if not current.startswith("[Scheduled task"):
            return ModelResponse(text="已记下。")
        if context.tool_results:
            url = context.tool_results[0].result["hits"][0]["url"]
            return ModelResponse(text=f"按官方来源检索。本周暂无可核验更新。夹具来源 {url}")
        self.first_requests.append(context.model_copy(deep=True))
        self.called.set()
        return ModelResponse(
            tool_calls=[
                ToolCall(
                    id="official-search",
                    name="web_search",
                    arguments={"query": "项目 X 本周 官方发布"},
                )
            ]
        )


def body(conv, **changes):
    return (
        dict(
            conversation_id=conv,
            instruction=INSTRUCTION,
            weekday=5,
            local_time="09:00",
            timezone="Asia/Shanghai",
        )
        | changes
    )


async def create(client, conv, key="weekly", **changes):
    return await client.post("/schedules", json=body(conv, **changes), headers=headers(key=key))


async def test_schedule_delivers_without_connected_client_and_uses_discussion(tmp_path):
    clock = Clock()
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=0.025)
    model, search = ScheduledModel(), RecordingSearch()
    async with live_api(settings, model=model, search=search, clock=clock) as (api, client):
        conv = await conversation(client)
        created = await create(client, conv)
        assert created.status_code == 201, created.text
        schedule = created.json()
        assert schedule["next_run_at"] == "2026-01-02T01:00:00Z"
        accepted = await submit(client, conv, "优先看官方发布")
        await wait_run(client, accepted.json()["run_id"])
        address = client.base_url
        await client.aclose()
        clock.now = FRIDAY
        await asyncio.wait_for(model.called.wait(), 5)
        async with httpx.AsyncClient(base_url=address, trust_env=False) as reopened:
            plans = (await reopened.get("/schedules", headers=headers())).json()["schedules"]
            await wait_run(reopened, plans[0]["latest_run"]["id"])
            history = (
                await reopened.get(f"/conversations/{conv}/messages", headers=headers())
            ).json()["messages"]
            delivered = history[-1]
            assert delivered["role"] == "assistant" and delivered["trigger"] == "schedule"
            assert delivered["schedule_id"] == schedule["id"]
            assert delivered["scheduled_for"] == "2026-01-02T01:00:00Z"
            assert delivered["task_id"] == schedule["task_id"]
            assert "https://example.com/p0" in delivered["content"]
            assert len(history) == 3  # 计划不会伪造一条普通用户聊天消息。
            run = await wait_run(reopened, delivered["run_id"])
            trace = await persisted_events(api.state.store, run["id"])
            assert trace[0]["data"]["schedule_id"] == schedule["id"]
            assert trace[0]["data"]["scheduled_for"] == delivered["scheduled_for"]
            assert run["input_message_id"] is None and run["started_at"]
            assert not run.get("artifacts")
            listing = (await reopened.get("/schedules", headers=headers())).json()["schedules"]
            assert listing[0]["latest_run"] == {
                "id": run["id"],
                "state": "succeeded",
                "scheduled_for": run["scheduled_for"],
                "started_at": run["started_at"],
            }
        first = model.first_requests[0].messages
        assert first[0].content == "优先看官方发布"
        assert first[-1].content.endswith(INSTRUCTION)
        assert search.queries == ["项目 X 本周 官方发布"]


async def test_schedule_catches_up_once_repairs_queue_and_freezes_snapshot(tmp_path, monkeypatch):
    clock = Clock()
    settings = replace(
        await database_settings(tmp_path), schedule_scan_interval=3600, repair_interval=3600
    )
    model = ScheduledModel()
    async with live_api(settings, model=model, clock=clock) as (_api, client):
        conv = await conversation(client)
        attached = (await pdf_upload(client, paper("explicit"), key="explicit")).json()["id"]
        implicit = (await pdf_upload(client, paper("other"), key="other")).json()["id"]
        await submit_with_headers(
            client, conv, "优先看官方发布", headers(), attachment_ids=[implicit]
        )
        created = await create(client, conv, attachment_ids=[attached])
        assert created.status_code == 201, created.text
        schedule = created.json()
    # 服务退出时计划还未到期。
    clock.now = FRIDAY + 2 * WEEK + timedelta(hours=1)
    async with live_api(settings, model=model, clock=clock) as (api, client):
        service = api.state.service
        original_claim = api.state.store.claim_run

        async def paused(*_args):
            return None

        monkeypatch.setattr(api.state.store, "claim_run", paused)
        await asyncio.gather(*(service.scan_due() for _ in range(4)))
        async with asyncio.timeout(5):
            while True:
                listing = (await client.get("/schedules", headers=headers())).json()["schedules"]
                latest = listing[0]["latest_run"]
                if latest:
                    break
                await asyncio.sleep(0.01)
        run_id = latest["id"]
        assert listing[0]["next_run_at"] == "2026-01-23T01:00:00Z"
        assert (await client.get(f"/runs/{run_id}", headers=headers())).json()["state"] == "queued"
        late = await submit(client, conv, "触发之后的内容")
        assert late.status_code == 202
        disabled = await client.patch(
            f"/schedules/{schedule['id']}", json={"enabled": False}, headers=headers()
        )
        assert disabled.json()["next_run_at"] is None
        monkeypatch.setattr(api.state.store, "claim_run", original_claim)
        run = await wait_run(client, run_id)
        assert run["state"] == "succeeded"
        assert run["scheduled_for"] == "2026-01-16T01:00:00Z"
        assert any(m.content == "触发之后的内容" for m in model.first_requests[0].messages)
        assert any(m.content == "优先看官方发布" for m in model.first_requests[0].messages)
        clock.now += WEEK
        assert await service.scan_due() == []
        async with api.state.store.engine.connect() as db:
            ids = list(
                (
                    await db.execute(
                        sa.select(runs.c.id).where(runs.c.schedule_id == schedule["id"])
                    )
                ).scalars()
            )
            refs = list(
                (
                    await db.execute(
                        sa.select(run_files.c.file_id).where(run_files.c.run_id == run_id)
                    )
                ).scalars()
            )
        assert ids == [run_id] and refs == [attached]


async def test_schedule_api_idempotency_permissions_and_inactive_disable(tmp_path):
    clock = Clock()
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=3600)
    async with live_api(settings, model=ScheduledModel(), clock=clock) as (api, client):
        conv = await conversation(client)
        responses = await asyncio.gather(*(create(client, conv) for _ in range(4)))
        assert sorted(r.status_code for r in responses) == [200, 200, 200, 201]
        ids = {r.json()["id"] for r in responses}
        (schedule_id,) = ids
        assert (await create(client, conv, instruction="change")).status_code == 409
        assert (await create(client, conv, timezone="Mars/Olympus")).status_code == 422
        assert (await create(client, conv, local_time="24:00")).status_code == 422
        assert (
            await create(client, conv, attachment_ids=["missing"], key="bad")
        ).status_code == 404
        for user in ("user-a2", "user-b"):
            assert (await client.get("/schedules", headers=headers(user))).json() == {
                "schedules": []
            }
            assert (
                await client.patch(
                    f"/schedules/{schedule_id}", json={"enabled": False}, headers=headers(user)
                )
            ).status_code == 404
        assert (
            await client.patch(
                f"/schedules/{schedule_id}", json={"enabled": True}, headers=headers()
            )
        ).status_code == 422
        async with api.state.store.transaction() as db:
            await db.execute(
                memberships.update()
                .where(memberships.c.user_id == "user-a")
                .values(status="inactive")
            )
        clock.now = FRIDAY
        assert await api.state.service.scan_due() == []
        async with api.state.store.transaction() as db:
            await db.execute(
                memberships.update()
                .where(memberships.c.user_id == "user-a")
                .values(status="active")
            )
        listing = (await client.get("/schedules", headers=headers())).json()["schedules"]
        assert len(listing) == 1
        assert listing[0]["disabled_reason"] == "membership_inactive"
        again = await client.patch(
            f"/schedules/{schedule_id}", json={"enabled": False}, headers=headers()
        )
        assert again.json() == listing[0]


@pytest.mark.parametrize(
    "fault,batch_size", [("timezone", 32), ("constraint", 32), ("timezone", 1)]
)
async def test_failed_schedule_does_not_block_another_tenant(
    tmp_path, monkeypatch, caplog, fault, batch_size
):
    clock = Clock()
    monkeypatch.setattr("app.service.SCHEDULE_SCAN_BATCH_SIZE", batch_size)
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=3600)
    async with live_api(settings, model=ScheduledModel(), clock=clock) as (api, client):
        first_conv = await conversation(client)
        other_conv = await conversation(client, user="user-b")
        first = await create(client, first_conv, local_time="08:00")
        other = await client.post(
            "/schedules", json=body(other_conv), headers=headers("user-b", "weekly")
        )
        assert first.status_code == other.status_code == 201
        first, other = first.json(), other.json()
        assert first["next_run_at"] < other["next_run_at"]
        store, service = api.state.store, api.state.service

        if fault == "timezone":
            async with store.transaction() as db:
                await db.execute(
                    schedules.update()
                    .where(schedules.c.id == first["id"])
                    .values(timezone="Missing/Zone")
                )
        else:
            insert_run = store.insert_queued_run

            async def fail_after_insert(db, *args, **kwargs):
                run = await insert_run(db, *args, **kwargs)
                if kwargs.get("schedule_id") == first["id"]:
                    await db.execute(
                        schedules.update()
                        .where(schedules.c.id == first["id"])
                        .values(next_run_at=None)
                    )
                return run

            monkeypatch.setattr(store, "insert_queued_run", fail_after_insert)

        clock.now = FRIDAY
        if batch_size == 1:
            assert await service.scan_due() == []  # 失败计划占满本批，下一次扫描继续翻页。
        (other_run,) = await service.scan_due()
        assert (await wait_run(client, other_run, user="user-b"))["schedule_id"] == other["id"]
        assert first["id"] in caplog.text
        assert ("ZoneInfoNotFoundError" if fault == "timezone" else "IntegrityError") in caplog.text
        assert await service.scan_due() == []
        (unclaimed,) = (await client.get("/schedules", headers=headers())).json()["schedules"]
        assert unclaimed["enabled"] and unclaimed["next_run_at"] == first["next_run_at"]
        assert unclaimed["latest_run"] is None

        if fault == "timezone":
            async with store.transaction() as db:
                await db.execute(
                    schedules.update()
                    .where(schedules.c.id == first["id"])
                    .values(timezone=first["timezone"])
                )
        else:
            monkeypatch.setattr(store, "insert_queued_run", insert_run)
        (first_run,) = await service.scan_due()
        assert (await wait_run(client, first_run))["schedule_id"] == first["id"]
        assert await service.scan_due() == []


@pytest.mark.parametrize(
    "now,at,future,expected",
    [
        ("2026-03-07T12:00:00+00:00", "02:30", True, "2026-03-15T06:30:00+00:00"),
        ("2026-03-08T08:00:00+00:00", "02:30", False, "2026-03-01T07:30:00+00:00"),
        ("2026-11-01T05:00:00+00:00", "01:30", True, "2026-11-01T05:30:00+00:00"),
        ("2026-11-01T06:35:00+00:00", "01:30", False, "2026-11-01T05:30:00+00:00"),
        ("2026-11-01T06:00:00+00:00", "01:30", True, "2026-11-08T06:30:00+00:00"),
    ],
)
def test_dst_boundaries(now, at, future, expected):
    assert occurrence(
        7, at, "America/New_York", datetime.fromisoformat(now), future=future
    ) == datetime.fromisoformat(expected)
