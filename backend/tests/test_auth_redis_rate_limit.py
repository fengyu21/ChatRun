import asyncio
import logging
import subprocess
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from app.accounts import AccountError, LoginAttempts, RegistrationAttempts
from app.api import create_app
from app.auth_rate_limit import (
    SharedLoginLimiter,
    SharedRegistrationLimiter,
    login_rate_limit_keys,
    registration_rate_limit_key,
)
from conftest import database_settings, fixture_objects, running_app
from r04_fixtures import redis_container as redis_container
from r04_fixtures import requires_redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from test_auth_sessions import ORIGIN, credentials, login, register


def _fake_streams(eval_impl):
    async def command(execute, *args, **kwargs):
        return await execute(*args, **kwargs)

    return SimpleNamespace(
        client=SimpleNamespace(eval=eval_impl),
        command=command,
    )


def _client_for(api, host="198.51.100.10", port=40001):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api, client=(host, port)),
        base_url="http://test",
        timeout=10,
    )


@asynccontextmanager
async def two_api_instances(tmp_path, redis_url, **options):
    settings = replace(
        await database_settings(tmp_path, seed=False),
        redis_url=redis_url,
        enable_scheduler=False,
        **options,
    )
    objects = fixture_objects(settings)
    api_a = create_app(settings, objects=objects, embedded_worker=False)
    api_b = create_app(settings, objects=objects, embedded_worker=False)
    async with api_a.router.lifespan_context(api_a):
        async with api_b.router.lifespan_context(api_b):
            async with (
                _client_for(api_a, "198.51.100.10", 40001) as client_a,
                _client_for(api_b, "198.51.100.10", 40002) as client_b,
            ):
                yield (api_a, client_a), (api_b, client_b)


def test_key_isolation_hashing_and_none_non_collision():
    reg_a = registration_rate_limit_key("p0", "schema_a", "2001:db8::1")
    reg_b = registration_rate_limit_key("p0", "schema_b", "2001:db8::1")
    reg_prefix = registration_rate_limit_key("p1", "schema_a", "2001:db8::1")
    assert reg_a != reg_b
    assert reg_a != reg_prefix
    assert reg_a.startswith("p0:schema_a:auth:reg:addr:")
    assert "2001:db8::1" not in reg_a
    digest = reg_a.rsplit(":", 1)[-1]
    assert len(digest) == 32 and all(ch in "0123456789abcdef" for ch in digest)

    none_name, addr_key = login_rate_limit_keys("p0", "schema_a", None, "2001:db8::1")
    literal_none, _ = login_rate_limit_keys("p0", "schema_a", "none", "2001:db8::1")
    capital_none, _ = login_rate_limit_keys("p0", "schema_a", "None", "2001:db8::1")
    other_schema, other_addr = login_rate_limit_keys("p0", "schema_b", "alice", "2001:db8::1")
    same_user, _ = login_rate_limit_keys("p0", "schema_a", "alice", "2001:db8::1")

    assert none_name.startswith("p0:schema_a:auth:login:name:")
    assert addr_key.startswith("p0:schema_a:auth:login:addr:")
    assert len({none_name, literal_none, capital_none}) == 3
    assert same_user != other_schema
    assert addr_key != other_addr
    assert "alice" not in same_user
    assert "2001:db8::1" not in addr_key


async def test_redis_disabled_uses_local_limiter_without_warnings(caplog):
    store = SimpleNamespace(schema="test_disabled", streams=None)
    reg = SharedRegistrationLimiter(store, "p0", RegistrationAttempts(30, 2, capacity=10))
    attempts = SharedLoginLimiter(store, "p0", LoginAttempts(30, 2, 3, capacity=10))

    with caplog.at_level(logging.WARNING, logger="app.auth_rate_limit"):
        res1 = await reg.reserve("198.51.100.1")
        res2 = await reg.reserve("198.51.100.1")
        assert res1.backend == "local" and res2.backend == "local"
        with pytest.raises(AccountError) as reg_err:
            await reg.reserve("198.51.100.1")
        assert reg_err.value.status == 429 and reg_err.value.retry_after >= 1

        ok_login = await attempts.reserve("alice", "198.51.100.1")
        assert ok_login.backend == "local"
        await attempts.release(ok_login)
        assert not attempts.local.attempts

        await attempts.reserve("alice", "198.51.100.1")
        await attempts.reserve("alice", "198.51.100.1")
        with pytest.raises(AccountError) as acct_err:
            await attempts.reserve("alice", "198.51.100.2")
        assert acct_err.value.status == 429

        await attempts.reserve("bob", "198.51.100.1")
        with pytest.raises(AccountError) as ip_err:
            await attempts.reserve("carol", "198.51.100.1")
        assert ip_err.value.status == 429

    assert caplog.records == []


@pytest.mark.parametrize(
    "error",
    [
        ResponseError("OOM command not allowed when used memory > 'maxmemory'"),
        TimeoutError("redis timed out"),
        RedisConnectionError("connection refused"),
    ],
)
async def test_redis_reserve_failure_falls_back_to_local_without_leaking_pii(caplog, error):
    store = SimpleNamespace(
        schema="test_fallback",
        streams=_fake_streams(AsyncMock(side_effect=error)),
    )
    reg = SharedRegistrationLimiter(store, "p0", RegistrationAttempts(30, 1, capacity=10))
    attempts = SharedLoginLimiter(store, "p0", LoginAttempts(30, 1, 5, capacity=10))

    secret_user = "sensitive-user-name"
    secret_ip = "203.0.113.77"
    with caplog.at_level(logging.WARNING, logger="app.auth_rate_limit"):
        reg_res = await reg.reserve(secret_ip)
        assert reg_res.backend == "local"
        with pytest.raises(AccountError) as reg_err:
            await reg.reserve(secret_ip)
        assert reg_err.value.status == 429

        login_res = await attempts.reserve(secret_user, secret_ip)
        assert login_res.backend == "local"
        with pytest.raises(AccountError) as login_err:
            await attempts.reserve(secret_user, secret_ip)
        assert login_err.value.status == 429
        await attempts.release(login_res)
        recovered = await attempts.reserve(secret_user, secret_ip)
        assert recovered.backend == "local"

    assert caplog.records
    for record in caplog.records:
        message = record.getMessage()
        assert type(error).__name__ in message
        assert secret_user not in message
        assert secret_ip not in message


async def test_redis_release_failure_does_not_fail_valid_login(tmp_path, caplog):
    async with running_app(
        tmp_path,
        login=True,
        embedded_worker=False,
        auth_register_limit=5,
        auth_account_failures=2,
        auth_address_failures=5,
    ) as (api, client):
        await register(client, "valid-user")

        eval_mock = AsyncMock(
            side_effect=[
                [1, 0],  # reserve succeeds in Redis
                RedisConnectionError("redis dropped during release"),
            ]
        )
        api.state.store.streams = _fake_streams(eval_mock)

        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="app.auth_rate_limit"):
            view = await login(client, "valid-user")
        assert view["username"] == "valid-user"
        assert eval_mock.await_count == 2
        rate_limit_records = [r for r in caplog.records if r.name == "app.auth_rate_limit"]
        assert len(rate_limit_records) == 1
        msg = rate_limit_records[0].getMessage()
        assert "ConnectionError" in msg
        assert "valid-user" not in msg


@requires_redis
async def test_multi_instance_shared_registration_limit(tmp_path, redis_container):
    async with two_api_instances(
        tmp_path,
        redis_container[1],
        auth_register_limit=2,
        auth_failure_window=30,
    ) as ((api_a, client_a), (api_b, client_b)):
        await register(client_a, "reg-one")
        await register(client_b, "reg-two")

        limited_a = await client_a.post(
            "/auth/register", json=credentials("reg-three"), headers=ORIGIN
        )
        assert limited_a.status_code == 429
        assert 0 < int(limited_a.headers["retry-after"]) <= 30

        limited_b = await client_b.post(
            "/auth/register", json=credentials("reg-four"), headers=ORIGIN
        )
        assert limited_b.status_code == 429
        assert 0 < int(limited_b.headers["retry-after"]) <= 30

        # A distinct peer IP is still allowed on either API instance.
        async with _client_for(api_b, "198.51.100.99", 40003) as other_ip:
            await register(other_ip, "reg-other-ip")


@requires_redis
async def test_multi_instance_shared_login_limits_and_atomic_multi_key_check(
    tmp_path, redis_container
):
    async with two_api_instances(
        tmp_path,
        redis_container[1],
        auth_register_limit=20,
        auth_account_failures=2,
        auth_address_failures=3,
        auth_failure_window=30,
    ) as ((api_a, client_a), (api_b, client_b)):
        await register(client_a, "alice")
        await register(client_b, "bob")
        await register(client_a, "carol")

        # Shared account limit across API A and API B from distinct IPs.
        async with (
            _client_for(api_a, "203.0.113.1") as ip1_a,
            _client_for(api_b, "203.0.113.2") as ip2_b,
            _client_for(api_a, "203.0.113.3") as ip3_a,
        ):
            assert (
                await ip1_a.post("/auth/login", json=credentials("alice", "wrong1"), headers=ORIGIN)
            ).status_code == 401
            assert (
                await ip2_b.post("/auth/login", json=credentials("alice", "wrong2"), headers=ORIGIN)
            ).status_code == 401

            # Account limit reached: ip3 must get 429 AND its IP key must NOT be incremented.
            blocked_acct = await ip3_a.post(
                "/auth/login", json=credentials("alice", "wrong3"), headers=ORIGIN
            )
            assert blocked_acct.status_code == 429
            assert 0 < int(blocked_acct.headers["retry-after"]) <= 30

            _, ip3_key = api_a.state.accounts.attempts.keys("alice", "203.0.113.3")
            assert await api_a.state.store.streams.client.zcard(ip3_key) == 0

        # Shared IP limit across API A and API B across distinct accounts.
        async with (
            _client_for(api_a, "203.0.113.50") as shared_ip_a,
            _client_for(api_b, "203.0.113.50") as shared_ip_b,
        ):
            assert (
                await shared_ip_a.post(
                    "/auth/login", json=credentials("bob", "wrong1"), headers=ORIGIN
                )
            ).status_code == 401
            assert (
                await shared_ip_b.post(
                    "/auth/login", json=credentials("carol", "wrong1"), headers=ORIGIN
                )
            ).status_code == 401
            assert (
                await shared_ip_a.post(
                    "/auth/login", json=credentials("unknown-x", "wrong1"), headers=ORIGIN
                )
            ).status_code == 401

            # IP limit reached: fresh account must get 429 AND its account key must NOT be mutated.
            blocked_ip = await shared_ip_b.post(
                "/auth/login", json=credentials("fresh-acct", "wrong1"), headers=ORIGIN
            )
            assert blocked_ip.status_code == 429
            assert 0 < int(blocked_ip.headers["retry-after"]) <= 30

            fresh_name_key, _ = api_b.state.accounts.attempts.keys("fresh-acct", "203.0.113.50")
            assert await api_b.state.store.streams.client.zcard(fresh_name_key) == 0


@requires_redis
async def test_successful_login_releases_redis_reservation(tmp_path, redis_container):
    async with two_api_instances(
        tmp_path,
        redis_container[1],
        auth_register_limit=5,
        auth_account_failures=2,
        auth_address_failures=2,
        auth_failure_window=30,
    ) as ((api_a, client_a), (api_b, client_b)):
        await register(client_a, "steady-user")
        for idx in range(5):
            client = client_a if idx % 2 == 0 else client_b
            view = await login(client, "steady-user")
            assert view["username"] == "steady-user"

        name_key, addr_key = api_a.state.accounts.attempts.keys("steady-user", "198.51.100.10")
        redis_client = api_a.state.store.streams.client
        assert await redis_client.zcard(name_key) == 0
        assert await redis_client.zcard(addr_key) == 0


@requires_redis
async def test_sliding_window_expiry_in_redis(tmp_path, redis_container):
    async with two_api_instances(
        tmp_path,
        redis_container[1],
        auth_register_limit=1,
        auth_account_failures=1,
        auth_address_failures=2,
        auth_failure_window=1,
    ) as ((_api_a, client_a), (_api_b, client_b)):
        await register(client_a, "expiring-user")
        assert (
            await client_b.post("/auth/register", json=credentials("blocked-reg"), headers=ORIGIN)
        ).status_code == 429
        assert (
            await client_a.post(
                "/auth/login", json=credentials("expiring-user", "wrong"), headers=ORIGIN
            )
        ).status_code == 401
        assert (
            await client_b.post(
                "/auth/login", json=credentials("expiring-user", "wrong"), headers=ORIGIN
            )
        ).status_code == 429

        await asyncio.sleep(1.15)

        await register(client_b, "after-window-user")
        view = await login(client_b, "expiring-user")
        assert view["username"] == "expiring-user"


@requires_redis
async def test_live_redis_schema_isolation(tmp_path, redis_container):
    async with (
        two_api_instances(
            tmp_path / "schema_a",
            redis_container[1],
            auth_register_limit=1,
            auth_failure_window=30,
        ) as ((_a1, client_a1), (_a2, client_a2)),
        two_api_instances(
            tmp_path / "schema_b",
            redis_container[1],
            auth_register_limit=1,
            auth_failure_window=30,
        ) as ((_b1, client_b1), (_b2, _client_b2)),
    ):
        await register(client_a1, "iso-user")
        assert (
            await client_a2.post("/auth/register", json=credentials("iso-blocked"), headers=ORIGIN)
        ).status_code == 429
        # Same Redis, same prefix, same client IP, different schema: unaffected.
        await register(client_b1, "iso-user")


@pytest.fixture
def disposable_redis_container():
    name = "p04-auth-outage-" + uuid4().hex[:12]
    subprocess.run(
        [
            "docker",
            "run",
            "--detach",
            "--rm",
            "--pull=never",
            "--name",
            name,
            "-p",
            "127.0.0.1::6379",
            "redis:7.4-alpine",
            "redis-server",
            "--save",
            "",
            "--appendonly",
            "no",
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    try:
        port = subprocess.check_output(["docker", "port", name, "6379/tcp"], text=True)
        yield name, "redis://" + port.strip() + "/0"
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=15)


@requires_redis
async def test_live_redis_outage_mid_flight_falls_back_gracefully(
    tmp_path, disposable_redis_container
):
    name, redis_url = disposable_redis_container
    async with running_app(
        tmp_path,
        login=True,
        embedded_worker=False,
        redis_url=redis_url,
        redis_timeout=0.2,
        auth_register_limit=5,
        auth_account_failures=2,
        auth_address_failures=5,
        auth_failure_window=30,
    ) as (api, client):
        await register(client, "outage-user")
        assert (
            await client.post(
                "/auth/login", json=credentials("outage-user", "wrong-1"), headers=ORIGIN
            )
        ).status_code == 401
        name_key, _ = api.state.accounts.attempts.keys("outage-user", "127.0.0.1")
        assert await api.state.store.streams.client.zcard(name_key) == 1

        # Stop Redis mid-flight to trigger genuine connection failure.
        await asyncio.to_thread(
            subprocess.run,
            ["docker", "stop", "--time", "1", name],
            check=True,
            capture_output=True,
        )

        # Fallback to local limiter: never 500s, still enforces 429 locally after 2 failures.
        assert (
            await client.post(
                "/auth/login", json=credentials("outage-user", "wrong-2"), headers=ORIGIN
            )
        ).status_code == 401
        assert (
            await client.post(
                "/auth/login", json=credentials("outage-user", "wrong-3"), headers=ORIGIN
            )
        ).status_code == 401
        limited = await client.post(
            "/auth/login", json=credentials("outage-user", "wrong-4"), headers=ORIGIN
        )
        assert limited.status_code == 429
        assert int(limited.headers["retry-after"]) >= 1

        # Another valid account can still register and log in during Redis outage.
        await register(client, "outage-fresh")
        view = await login(client, "outage-fresh")
        assert view["username"] == "outage-fresh"
