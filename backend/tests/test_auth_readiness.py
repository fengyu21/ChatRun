import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from app import accounts
from app.accounts import AccountError, LoginAttempts, RegistrationAttempts
from app.api import create_app
from app.config import Settings
from conftest import running_app
from r04_fixtures import redis_container as redis_container
from r04_fixtures import requires_redis
from test_auth_sessions import ORIGIN, credentials, login, register


def test_attempt_capacity_and_expiry(monkeypatch):
    clock = Mock(return_value=100)
    monkeypatch.setattr(accounts, "time", SimpleNamespace(monotonic=clock))
    attempts = LoginAttempts(30, 2, 2, capacity=3)
    attempts.reserve("one", "first")
    for i in range(100):
        with pytest.raises(AccountError) as error:
            attempts.reserve(str(i), "second")
        assert error.value.status == 429
    assert len(attempts.attempts) == 2
    reservation = attempts.reserve("two", "first")
    assert len(attempts.attempts) == 3
    attempts.release(reservation)
    attempts.reserve("one", "first")
    with pytest.raises(AccountError) as error:
        attempts.reserve("one", "first")
    assert error.value.retry_after == 30

    registrations = RegistrationAttempts(30, 2, capacity=2)
    registrations.reserve("first")
    registrations.reserve("second")
    with pytest.raises(AccountError):
        registrations.reserve("third")
    clock.return_value = 130
    registrations.reserve("third")
    attempts.reserve("three", "third")
    assert len(registrations.attempts) == 1
    assert len(attempts.attempts) == 2


async def test_registration_checks_before_hash_and_limits_by_peer(tmp_path, monkeypatch):
    async with running_app(tmp_path, login=True, embedded_worker=False, auth_register_limit=2) as (
        api,
        client,
    ):
        await register(client, "taken")
        with monkeypatch.context() as patch:
            hash_password = Mock(side_effect=AssertionError("unexpected Argon2"))
            patch.setattr(type(accounts.PASSWORD_HASHER), "hash", hash_password)
            duplicate = await client.post(
                "/auth/register", json=credentials("  TAKEN "), headers=ORIGIN
            )
            assert duplicate.status_code == 409
            limited = await client.post(
                "/auth/register",
                json=credentials("fresh"),
                headers={**ORIGIN, "X-Forwarded-For": "192.0.2.2"},
            )
            assert limited.status_code == 429
            assert 0 < int(limited.headers["retry-after"]) <= api.state.settings.auth_failure_window
            hash_password.assert_not_called()
        await login(client, "taken")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api, client=("192.0.2.2", 1234)),
            base_url="http://test",
        ) as other:
            await register(other, "fresh")


async def test_ready_real_postgres_without_redis(tmp_path):
    async with running_app(tmp_path, embedded_worker=False, redis_url="") as (_, client):
        response = await client.get("/readyz")
        assert response.status_code == 200
        assert response.json() == {
            "status": "ok",
            "postgres": "ok",
            "redis": "disabled",
            "s3": "ok",
        }


@pytest.mark.parametrize(
    ("pg", "redis", "code", "status"),
    [
        ("ok", "ok", 200, "ok"),
        ("ok", "error", 200, "degraded"),
        ("ok", "timeout", 200, "degraded"),
        ("error", "ok", 503, "unavailable"),
        ("timeout", "timeout", 503, "unavailable"),
    ],
)
@pytest.mark.parametrize("s3", ["ok", "error", "timeout", "missing"])
async def test_dependency_readiness(pg, redis, code, status, s3):
    api = create_app(
        Settings(
            redis_url="redis://redis.invalid",
            redis_timeout=0.05,
            worker_db_timeout=0.05,
            s3_probe_timeout=0.05,
        )
    )
    calls = []

    async def probe(dependency, outcome):
        calls.append(dependency)
        if outcome == "error":
            raise ConnectionError("private connection information")
        if outcome == "timeout":
            await asyncio.Event().wait()
        return True

    @asynccontextmanager
    async def connect():
        await probe("pg", pg)

        async def scalar(statement):
            assert str(statement) == "SELECT 1"
            return 1

        yield SimpleNamespace(scalar=scalar)

    async def ping():
        return await probe("redis", redis)

    api.state.store = SimpleNamespace(
        workspace=SimpleNamespace(
            objects=None if s3 == "missing" else SimpleNamespace(probe=lambda: probe("s3", s3))
        ),
        engine=SimpleNamespace(connect=connect),
        streams=SimpleNamespace(client=SimpleNamespace(ping=ping)),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api), base_url="http://test"
    ) as client:
        assert (await client.get("/healthz")).json() == {"status": "ok"}
        assert calls == []
        async with asyncio.timeout(1):
            response = await client.get("/readyz")
        assert sorted(calls) == ["pg", "redis"] + ([] if s3 == "missing" else ["s3"])
        assert response.status_code == code
        assert response.json() == {
            "status": "degraded" if status == "ok" and s3 != "ok" else status,
            "s3": "disabled" if s3 == "missing" else "ok" if s3 == "ok" else "unavailable",
            "postgres": "ok" if pg == "ok" else "unavailable",
            "redis": "ok" if redis == "ok" else "degraded",
        }


@requires_redis
async def test_ready_real_dependencies(tmp_path, redis_container):
    async with running_app(tmp_path, embedded_worker=False, redis_url=redis_container[1]) as (
        _,
        client,
    ):
        response = await client.get("/readyz")
        assert response.status_code == 200
        assert response.json() == {"status": "ok", "postgres": "ok", "redis": "ok", "s3": "ok"}
