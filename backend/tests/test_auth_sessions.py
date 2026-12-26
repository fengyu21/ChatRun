import asyncio
import threading
from contextlib import asynccontextmanager

import httpx
import pytest
import sqlalchemy as sa
from app.accounts import PASSWORD_HASHER, token_digest
from app.api.auth import COOKIE, COOKIE_PREFIX, login_tokens
from app.auth import TenantChanged
from app.db.schema import (
    conversations,
    login_credentials,
    login_sessions,
    memberships,
    tenants,
    users,
)
from app.db.store import ResourceNotFound
from conftest import TEST_ORIGIN, auth, database_settings, running_app, submit_with_headers
from test_file_upload_http import live_api

PASSWORD = "  verbatim pass中文  "
ORIGIN = {"Origin": TEST_ORIGIN}


def credentials(username, password=PASSWORD):
    return {"username": username, "password": password}


def write_scope(view, origin=TEST_ORIGIN):
    return {
        "Origin": origin,
        "X-Expected-Tenant": view["tenant_id"],
        "X-Expected-User": view["user_id"],
    }


def browser_cookie(client):
    (entry,) = [
        (cookie.name, cookie.value)
        for cookie in client.cookies.jar
        if cookie.name.startswith(COOKIE_PREFIX)
    ]
    return entry


async def login(client, username, origin=TEST_ORIGIN):
    response = await client.post(
        "/auth/login", json=credentials(username), headers={"Origin": origin}
    )
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert all(
        flag in response.headers["set-cookie"] for flag in ("HttpOnly", "Path=/", "SameSite=lax")
    )
    assert "Domain=" not in response.headers["set-cookie"]
    return response.json()


async def register(client, username, origin=TEST_ORIGIN):
    response = await client.post(
        "/auth/register", json=credentials(username), headers={"Origin": origin}
    )
    assert response.status_code == 201, response.text
    assert "set-cookie" not in response.headers
    return response


async def test_empty_login_install_does_not_expose_existing_conversation(tmp_path):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (api, client):
        store = api.state.store
        legacy = await store.create_conversation(auth())
        async with store.transaction() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(login_credentials)) == 0
        assert (
            await client.get("/conversations", headers={"X-Demo-User": "user-a"})
        ).status_code == 401
        await register(client, "  Ｕｓｅｒ-A  ")
        assert (await client.get("/auth/me")).status_code == 401
        view = await login(client, "user-a")
        assert view["username"] == "user-a" and view["user_id"] != "user-a"
        assert (await client.get(f"/conversations/{legacy['id']}")).status_code == 404
        assert (await store.get_conversation(auth(), legacy["id"]))["user_id"] == "user-a"

    async with running_app(tmp_path / "blank", login=True, seed=False, embedded_worker=False) as (
        api,
        client,
    ):
        async with api.state.store.engine.connect() as db:
            assert not await db.scalar(sa.select(sa.func.count()).select_from(users))
        await register(client, "first-actual-user")
        view = await login(client, "first-actual-user")
        assert view["tenants"] == [{"id": view["tenant_id"], "name": "first-actual-user"}]


async def test_https_cookie_and_redacted_validation(tmp_path):
    origin = "https://chat.example.test"
    async with running_app(
        tmp_path,
        login=True,
        embedded_worker=False,
        auth_origins=(origin,),
        auth_cookie_secure=True,
    ) as (api, _):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api), base_url=origin
        ) as client:
            rejected = await client.post(
                "/auth/register",
                json={
                    "username": "secure-user",
                    "password": "SHOULD_NOT_APPEAR" * 30,
                },
                headers={"Origin": origin},
            )
            assert rejected.status_code == 422 and "SHOULD_NOT_APPEAR" not in rejected.text
            assert rejected.headers["cache-control"] == "no-store"
            await register(client, "secure-user", origin)
            response = await client.post(
                "/auth/login", json=credentials("secure-user"), headers={"Origin": origin}
            )
            assert response.status_code == 200 and "Secure" in response.headers["set-cookie"]
            assert (await client.get("/auth/me")).status_code == 200


async def test_replacing_a_browser_login_preserves_legacy_cookie_compatibility(tmp_path):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (_api, client):
        await register(client, "old-account")
        await register(client, "new-account")
        old_view = await login(client, "old-account")
        old_name, old_token = browser_cookie(client)
        client.cookies.clear()
        client.cookies.set(COOKIE, old_token)
        assert (await client.get("/auth/me")).json() == old_view
        new_view = await login(client, "new-account")
        new_name, new_token = browser_cookie(client)
        assert new_name != old_name
        stale = f"{COOKIE}={old_token}; {old_name}={old_token}"
        current = f"{new_name}={new_token}"
        assert (await client.get("/auth/me", headers={"Cookie": stale})).status_code == 401
        for header in (f"{stale}; {current}", f"{current}; {stale}"):
            assert (await client.get("/auth/me", headers={"Cookie": header})).json() == new_view
        renamed = await client.get("/auth/me", headers={"Cookie": f"{old_name}={new_token}"})
        assert renamed.status_code == 401


async def test_registration_serializes_and_rolls_back_on_membership_failure(tmp_path):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (api, client):
        responses = await asyncio.gather(
            *(
                client.post("/auth/register", json=credentials(name), headers=ORIGIN)
                for name in ("  MixedCase  ", "mixedcase")
            )
        )
        assert sorted(response.status_code for response in responses) == [201, 409]
        store = api.state.store
        async with store.transaction() as db:
            values = (
                await db.execute(
                    sa.select(
                        login_credentials.c.user_id,
                        login_credentials.c.tenant_id,
                    )
                )
            ).one()
            assert (
                await db.scalar(
                    sa.select(sa.func.count())
                    .select_from(memberships)
                    .where(
                        memberships.c.user_id == values.user_id,
                        memberships.c.tenant_id == values.tenant_id,
                    )
                )
                == 1
            )
            await db.execute(
                sa.text("""
                CREATE FUNCTION fail_fixture_membership() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected membership failure'; END $$
            """)
            )
            await db.execute(
                sa.text("""
                CREATE TRIGGER fail_fixture_membership BEFORE INSERT ON memberships
                FOR EACH ROW EXECUTE FUNCTION fail_fixture_membership()
            """)
            )
        with pytest.raises(sa.exc.DBAPIError):
            await client.post("/auth/register", json=credentials("rolled-back"), headers=ORIGIN)
        async with store.engine.connect() as db:
            assert not await db.scalar(
                sa.select(users.c.id).where(users.c.display_name == "rolled-back")
            )
            assert not await db.scalar(
                sa.select(tenants.c.id).where(tenants.c.name == "rolled-back")
            )
            assert await db.scalar(sa.select(sa.func.count()).select_from(login_credentials)) == 1


async def test_login_limits_and_password_capacity(tmp_path, monkeypatch):
    async with running_app(
        tmp_path,
        login=True,
        embedded_worker=False,
        auth_account_failures=2,
        auth_address_failures=3,
        auth_hash_slots=1,
        auth_hash_waiters=1,
    ) as (api, client):
        await register(client, "known-user")
        await register(client, "independent-user")
        mismatch, unknown = await asyncio.gather(
            *(
                client.post("/auth/login", json=credentials(name, PASSWORD.strip()), headers=ORIGIN)
                for name in ("known-user", "absent-user")
            )
        )
        assert mismatch.status_code == unknown.status_code == 401
        assert mismatch.json() == unknown.json()
        assert (
            await client.post(
                "/auth/login", json=credentials("KNOWN-USER", "wrong"), headers=ORIGIN
            )
        ).status_code == 401
        for name in ("known-user", "unseen-user"):
            limited = await client.post("/auth/login", json=credentials(name), headers=ORIGIN)
            assert limited.status_code == 429 and int(limited.headers["retry-after"]) > 0

        entered, release = threading.Event(), threading.Event()
        original = type(PASSWORD_HASHER).hash

        def held(self, password):
            entered.set()
            assert release.wait(5)
            return original(self, password)

        monkeypatch.setattr(type(PASSWORD_HASHER), "hash", held)
        requests = [
            asyncio.create_task(
                client.post(
                    "/auth/register",
                    json=credentials(f"queued-{index}"),
                    headers=ORIGIN,
                )
            )
            for index in range(2)
        ]
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            async with asyncio.timeout(3):
                while api.state.accounts.register_hashes.pending != 2:  # noqa: ASYNC110
                    await asyncio.sleep(0.01)
            full = await client.post(
                "/auth/register", json=credentials("over-capacity"), headers=ORIGIN
            )
            assert full.status_code == 429 and full.headers["retry-after"] == "1"
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api, client=("192.0.2.1", 1234)),
                base_url="http://test",
            ) as other:
                await login(other, "independent-user")
            assert (await client.get("/healthz")).status_code == 200
        finally:
            release.set()
            assert all(result.status_code == 201 for result in await asyncio.gather(*requests))


async def test_session_slides_only_for_activity_and_never_revives(tmp_path):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (api, client):
        await register(client, "long-lived")
        view = await login(client, "long-lived")
        cookie_name, first = browser_cookie(client)
        digest = token_digest(first)
        store = api.state.store

        async def expiry():
            async with store.engine.connect() as db:
                return (
                    await db.execute(
                        sa.select(
                            login_sessions.c.expires_at,
                            sa.func.clock_timestamp(),
                        ).where(login_sessions.c.token_digest == digest)
                    )
                ).one()

        async with store.transaction() as db:
            await db.execute(
                login_sessions.update()
                .where(login_sessions.c.token_digest == digest)
                .values(
                    created_at=sa.text("clock_timestamp() - interval '6 days 23 hours'"),
                    expires_at=sa.text("clock_timestamp() + interval '1 hour'"),
                )
            )
        before, _ = await expiry()
        assert (await client.get("/auth/me")).json() == view
        assert (await client.get("/conversations")).status_code == 200
        assert (await expiry())[0] == before
        conv = await client.post("/conversations", json={}, headers=write_scope(view))
        assert conv.status_code == 201
        assert "set-cookie" not in conv.headers
        new = await submit_with_headers(
            client, conv.json()["id"], "renew the session", write_scope(view)
        )
        assert new.status_code == 202 and "Max-Age=604800" in new.headers["set-cookie"]
        assert new.headers["set-cookie"].startswith(cookie_name + "=")
        after, now = await expiry()
        assert (after - now).total_seconds() > 6.9 * 86400
        async with store.transaction() as db:
            # Advance past the initial deadline without losing the elapsed renewal window.
            await db.execute(
                login_sessions.update()
                .where(login_sessions.c.token_digest == digest)
                .values(
                    created_at=login_sessions.c.created_at - sa.text("interval '2 hours'"),
                    expires_at=login_sessions.c.expires_at - sa.text("interval '2 hours'"),
                )
            )
        assert (await client.get("/auth/me")).json() == view

        async with httpx.AsyncClient(
            transport=client._transport, base_url=client.base_url
        ) as other:
            await login(other, "long-lived")
            other_name, other_token = browser_cookie(other)
            assert other_name != cookie_name and other_token != first
            old_auth, _ = await api.state.accounts.resolve((digest,))
            await asyncio.gather(
                api.state.accounts.renew(old_auth), api.state.accounts.logout((digest,))
            )
            assert await api.state.accounts.renew(old_auth) is None
            assert (await client.get("/auth/me")).status_code == 401
            assert (await other.get("/auth/me")).status_code == 200
            for _ in range(2):
                assert (await client.post("/auth/logout", headers=ORIGIN)).status_code == 204
            async with store.transaction() as db:
                await db.execute(
                    login_sessions.update()
                    .where(
                        login_sessions.c.token_digest == token_digest(other_token),
                    )
                    .values(expires_at=sa.func.clock_timestamp())
                )
            assert (await other.get("/auth/me")).status_code == 401


@pytest.mark.parametrize("first", ["renew", "logout"])
async def test_renew_and_logout_serialize_in_both_commit_orders(tmp_path, monkeypatch, first):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (api, client):
        await register(client, "renew-race")
        await login(client, "renew-race")
        digests = login_tokens(client.cookies)
        accounts = api.state.accounts
        resolved, _ = await accounts.resolve(digests)
        original = accounts.store.transaction
        entered, release = asyncio.Event(), asyncio.Event()
        locker_pid = None

        @asynccontextmanager
        async def held_transaction():
            nonlocal locker_pid
            async with original() as db:
                yield db
                if asyncio.current_task().get_name() == first:
                    locker_pid = await db.scalar(sa.text("SELECT pg_backend_pid()"))
                    entered.set()
                    await release.wait()

        monkeypatch.setattr(accounts.store, "transaction", held_transaction)
        operations = {
            "renew": lambda: accounts.renew(resolved),
            "logout": lambda: accounts.logout(digests),
        }
        second = "logout" if first == "renew" else "renew"
        winner = asyncio.create_task(operations[first](), name=first)
        loser = None
        try:
            await asyncio.wait_for(entered.wait(), 5)
            loser = asyncio.create_task(operations[second](), name=second)
            blocked = sa.text("""
                SELECT EXISTS (
                    SELECT 1 FROM pg_stat_activity
                    WHERE :locker = ANY(pg_blocking_pids(pid))
                )
            """)
            async with accounts.store.engine.connect() as check, asyncio.timeout(5):
                while not await check.scalar(blocked, {"locker": locker_pid}):  # noqa: ASYNC110
                    # Refresh pg_stat_activity if the waiting connection was just opened.
                    await check.rollback()
                    await asyncio.sleep(0.01)
        finally:
            release.set()
            outcomes = await asyncio.gather(winner, *([loser] if loser else []))
        renewed = outcomes[0] if first == "renew" else outcomes[1]
        assert (renewed is not None) == (first == "renew")
        assert await accounts.renew(resolved) is None
        assert (await client.get("/auth/me")).status_code == 401


async def test_origins_and_stale_tenant_at_write_boundary(tmp_path):
    settings = await database_settings(tmp_path)
    async with live_api(settings, login=True, embedded_worker=False, local_frontend=True) as (
        api,
        client,
    ):
        origin = str(client.base_url.copy_with(path="")).rstrip("/")
        await register(client, "tenant-user", origin)
        view = await login(client, "tenant-user", origin)
        assert (await client.get("/auth/me")).headers["cache-control"] == "no-store"
        store = api.state.store
        legacy_storage = await store.create_conversation(auth())
        async with store.transaction() as db:
            await db.execute(
                memberships.insert().values(
                    user_id=view["user_id"],
                    tenant_id="tenant-a",
                    status="active",
                    created_at="fixture",
                )
            )
        auth_before, _ = await api.state.accounts.resolve(login_tokens(client.cookies))
        conv = (
            await client.post("/conversations", json={}, headers=write_scope(view, origin))
        ).json()
        queued = await submit_with_headers(
            client, conv["id"], "Tenant switch event probe", write_scope(view, origin)
        )
        assert queued.status_code == 202
        run_id = queued.json()["run_id"]
        assert (await store.read_events(auth_before, run_id, 0))[0]
        plan = await client.post(
            "/schedules",
            json={
                "conversation_id": conv["id"],
                "instruction": "Weekly report",
                "weekday": 1,
                "local_time": "09:00",
                "timezone": "UTC",
            },
            headers=write_scope(view, origin) | {"Idempotency-Key": "weekly"},
        )
        assert plan.status_code == 201
        different_port = 9001 if client.base_url.port != 9001 else 9002
        for invalid in (
            {},
            {"Origin": "null"},
            {"Origin": "https://other.invalid"},
            {"Origin": f"http://127.0.0.1:{different_port}"},
        ):
            scope = {
                key: value for key, value in write_scope(view, origin).items() if key != "Origin"
            }
            assert (
                await client.delete(f"/schedules/{plan.json()['id']}", headers=scope | invalid)
            ).status_code == 403
            assert (await client.post("/auth/logout", headers=invalid)).status_code == 403
            assert (
                await client.post("/auth/login", json=credentials("tenant-user"), headers=invalid)
            ).status_code == 403
            assert (
                await client.post(
                    "/auth/register", json=credentials("forbidden-new"), headers=invalid
                )
            ).status_code == 403
            assert (await client.post("/files", headers=scope | invalid)).status_code == 403
        assert len((await client.get("/schedules")).json()["schedules"]) == 1
        assert (
            await client.delete(
                f"/schedules/{plan.json()['id']}", headers=write_scope(view, origin)
            )
        ).status_code == 204
        assert (
            await client.post(
                "/auth/tenant", json={"tenant_id": "tenant-b"}, headers={"Origin": origin}
            )
        ).status_code == 403
        switched = await client.post(
            "/auth/tenant", json={"tenant_id": "tenant-a"}, headers=write_scope(view, origin)
        )
        assert switched.status_code == 200
        assert (await client.get("/auth/me")).json()["tenant_id"] == "tenant-a"
        assert (
            await client.post("/conversations", json={}, headers=write_scope(view, origin))
        ).status_code == 403
        assert (
            await client.get("/conversations", headers=write_scope(view, origin))
        ).status_code == 403
        with pytest.raises(TenantChanged):
            await store.create_conversation(auth_before)
        with pytest.raises(ResourceNotFound):
            await store.read_events(auth_before, run_id, 0)
        assert (await client.get(f"/conversations/{legacy_storage['id']}")).status_code == 404
        async with store.engine.connect() as db:
            assert (
                await db.scalar(
                    sa.select(sa.func.count())
                    .select_from(conversations)
                    .where(
                        conversations.c.user_id == view["user_id"],
                    )
                )
                == 1
            )
        returned = await client.post(
            "/auth/tenant", json={"tenant_id": view["tenant_id"]}, headers={"Origin": origin}
        )
        assert returned.status_code == 200
        with pytest.raises(ResourceNotFound):
            await store.read_events(auth_before, run_id, 0)
        auth_after, _ = await api.state.accounts.resolve(login_tokens(client.cookies))
        assert (await store.read_events(auth_after, run_id, 0))[0]
