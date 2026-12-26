"""R1.6 hardening checks: auth cache headers, membership share locks,
multi-instance scheduler leadership and tenant recovery from an inactive membership."""

import asyncio
from dataclasses import replace

import httpx
import sqlalchemy as sa
from app.api import create_app
from app.api.auth import API_CSP
from app.db.schema import memberships, runs
from app.local import FRONTEND_CSP, same_origin
from app.service import RunService
from app.tasks import TaskService
from conftest import conversation, database_settings, headers, running_app
from test_auth_sessions import login, register, write_scope


async def test_private_api_default_cache_and_security_headers(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (_, client):
        conv = await conversation(client)
        for path in (
            "/conversations",
            f"/conversations/{conv}/messages",
            "/files",
            "/schedules",
            "/tasks",
            "/task-proposals",
            "/teams/current",
        ):
            response = await client.get(path, headers=headers())
            assert response.status_code == 200, (path, response.text)
            assert response.headers["cache-control"] == "private, no-store", path
            assert response.headers["x-content-type-options"] == "nosniff", path
            assert response.headers["referrer-policy"] == "same-origin", path
            assert response.headers["x-frame-options"] == "DENY", path
            assert response.headers["content-security-policy"] == API_CSP, path
        auth_response = await client.get("/auth/me", headers=headers())
        assert auth_response.status_code == 401
        assert auth_response.headers["cache-control"] == "no-store"
        assert auth_response.headers["content-security-policy"] == API_CSP

        rejected = await client.post(
            "/conversations",
            json={},
            headers={"X-Demo-User": "user-a", "Origin": "https://untrusted.invalid"},
        )
        assert rejected.status_code == 403
        assert rejected.headers["cache-control"] == "no-store"
        assert rejected.headers["x-content-type-options"] == "nosniff"
        assert rejected.headers["referrer-policy"] == "same-origin"
        assert rejected.headers["x-frame-options"] == "DENY"
        assert rejected.headers["content-security-policy"] == API_CSP


async def test_same_origin_static_frontend_and_api_csp_headers(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (api, _):
        wrapped = same_origin(api)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wrapped), base_url="http://test", timeout=10
        ) as client:
            for path in ("/", "/app.css", "/runtime-config.js", "/js/app.js"):
                response = await client.get(path)
                assert response.status_code == 200, (path, response.status_code)
                assert response.headers["x-content-type-options"] == "nosniff", path
                assert response.headers["referrer-policy"] == "same-origin", path
                assert response.headers["x-frame-options"] == "DENY", path
                assert response.headers["content-security-policy"] == FRONTEND_CSP, path

            for path, expected_status in (
                ("/api/healthz", 200),
                ("/api/auth/me", 401),
                ("/api/conversations", 200),
            ):
                response = await client.get(path, headers=headers())
                assert response.status_code == expected_status, (path, response.text)
                assert response.headers["x-content-type-options"] == "nosniff", path
                assert response.headers["referrer-policy"] == "same-origin", path
                assert response.headers["x-frame-options"] == "DENY", path
                assert response.headers["content-security-policy"] == API_CSP, path

            rejected = await client.post(
                "/api/conversations",
                json={},
                headers={"X-Demo-User": "user-a", "Origin": "https://untrusted.invalid"},
            )
            assert rejected.status_code == 403
            assert rejected.headers["content-security-policy"] == API_CSP


async def test_inactive_team_membership_can_switch_back_to_personal_tenant(tmp_path):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (api, client):
        await register(client, "team-recovery")
        personal = await login(client, "team-recovery")
        created = await client.post(
            "/teams", json={"name": "Temporary team"}, headers=write_scope(personal)
        )
        assert created.status_code == 201, created.text
        team_id = created.json()["id"]
        switched = await client.post(
            "/auth/tenant", json={"tenant_id": team_id}, headers=write_scope(personal)
        )
        assert switched.status_code == 200, switched.text
        team_view = switched.json()
        async with api.state.store.transaction() as db:
            await db.execute(
                memberships.update()
                .where(
                    memberships.c.tenant_id == team_id,
                    memberships.c.user_id == personal["user_id"],
                )
                .values(status="inactive")
            )
        assert (await client.get("/auth/me")).status_code == 401
        recovered = await client.post(
            "/auth/tenant",
            json={"tenant_id": personal["tenant_id"]},
            headers=write_scope(team_view),
        )
        assert recovered.status_code == 200, recovered.text
        assert recovered.json()["tenant_id"] == personal["tenant_id"]
        assert (await client.get("/auth/me")).json()["tenant_id"] == personal["tenant_id"]


async def test_membership_share_lock_allows_concurrent_writes_same_user(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        entered, release = asyncio.Event(), asyncio.Event()
        original = store._active_membership
        first = True

        async def hold(db, actor, *, lock=False):
            nonlocal first
            result = await original(db, actor, lock=lock)
            if lock and first:
                first = False
                entered.set()
                await release.wait()
            return result

        monkeypatch.setattr(store, "_active_membership", hold)
        holder = asyncio.create_task(client.post("/conversations", json={}, headers=headers()))
        try:
            await asyncio.wait_for(entered.wait(), 5)
            second = await asyncio.wait_for(
                client.post("/conversations", json={}, headers=headers()),
                3,
            )
            assert second.status_code == 201, second.text
        finally:
            release.set()
        assert (await holder).status_code == 201


async def test_concurrent_schedule_and_task_run_idempotency(tmp_path):
    async with running_app(tmp_path, embedded_worker=False) as (_api, client):
        conv = await conversation(client)
        body = {
            "conversation_id": conv,
            "instruction": "Weekly review",
            "weekday": 1,
            "local_time": "09:00",
            "timezone": "UTC",
        }
        responses = await asyncio.gather(
            *(
                client.post(
                    "/schedules",
                    json=body,
                    headers=headers(key="concurrent-schedule"),
                )
                for _ in range(4)
            )
        )
        assert sorted(response.status_code for response in responses) == [200, 200, 200, 201]
        schedule = next(response.json() for response in responses if response.status_code == 201)
        assert {response.json()["id"] for response in responses} == {schedule["id"]}
        task_id = schedule["task_id"]
        runs = await asyncio.gather(
            *(
                client.post(f"/tasks/{task_id}/runs", headers=headers(key="same-run-key"))
                for _ in range(3)
            )
        )
        assert all(response.status_code == 202 for response in runs)
        assert len({response.json()["run_id"] for response in runs}) == 1


async def test_scheduler_advisory_lock_prevents_overlapping_scans(tmp_path):
    settings = replace(await database_settings(tmp_path), schedule_scan_interval=0.02)
    active = 0
    peak = 0
    scans = 0
    original = RunService.scan_due

    async def observed(self):
        nonlocal active, peak, scans
        active += 1
        peak = max(peak, active)
        scans += 1
        try:
            await asyncio.sleep(0.03)
            return await original(self)
        finally:
            active -= 1

    RunService.scan_due = observed
    try:
        first = create_app(settings, embedded_worker=False)
        second = create_app(settings, embedded_worker=False)
        async with first.router.lifespan_context(first):
            async with second.router.lifespan_context(second):
                await asyncio.sleep(0.25)
    finally:
        RunService.scan_due = original
    assert peak == 1
    assert scans >= 2


async def create_task_schedule(client):
    room = await conversation(client)
    response = await client.post(
        "/schedules",
        json={
            "conversation_id": room,
            "instruction": "Weekly review",
            "weekday": 1,
            "local_time": "09:00",
            "timezone": "UTC",
        },
        headers=headers(key="race-schedule"),
    )
    assert response.status_code == 201, response.text
    plan = response.json()
    return plan["task_id"], plan["id"]


async def test_manual_run_after_concurrent_schedule_delete_is_rejected(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        task_id, schedule_id = await create_task_schedule(client)
        entered, release = asyncio.Event(), asyncio.Event()
        original = TaskService._task
        calls = 0

        async def paused(self, db, actor, target_id):
            nonlocal calls
            row = await original(self, db, actor, target_id)
            calls += 1
            if calls == 1:
                entered.set()
                await release.wait()
            return row

        monkeypatch.setattr(TaskService, "_task", paused)
        pending = asyncio.create_task(
            client.post(f"/tasks/{task_id}/runs", headers=headers(key="race-run"))
        )
        try:
            await asyncio.wait_for(entered.wait(), 5)
            deleted = await asyncio.wait_for(
                client.delete(f"/schedules/{schedule_id}", headers=headers()), 5
            )
            assert deleted.status_code == 204
        finally:
            release.set()
        response = await pending
        assert response.status_code == 404
        async with api.state.store.engine.connect() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(runs)) == 0


async def test_task_edit_after_concurrent_schedule_delete_is_rejected(tmp_path, monkeypatch):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        task_id, schedule_id = await create_task_schedule(client)
        entered, release = asyncio.Event(), asyncio.Event()
        original = TaskService._task
        calls = 0

        async def paused(self, db, actor, target_id):
            nonlocal calls
            row = await original(self, db, actor, target_id)
            calls += 1
            if calls == 1:
                entered.set()
                await release.wait()
            return row

        monkeypatch.setattr(TaskService, "_task", paused)
        pending = asyncio.create_task(
            client.patch(
                f"/tasks/{task_id}", headers=headers(), json={"instruction": "Edited later"}
            )
        )
        try:
            await asyncio.wait_for(entered.wait(), 5)
            deleted = await asyncio.wait_for(
                client.delete(f"/schedules/{schedule_id}", headers=headers()), 5
            )
            assert deleted.status_code == 204
        finally:
            release.set()
        response = await pending
        assert response.status_code == 404
