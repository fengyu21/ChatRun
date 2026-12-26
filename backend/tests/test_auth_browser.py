import asyncio
import json
import os

import httpx
import pytest
import test_file_upload_http
from app.db.schema import memberships
from conftest import ROOT, chat_chunk, database_settings
from fastapi import Request
from fastapi.responses import StreamingResponse
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings, requires_redis
from test_auth_sessions import PASSWORD, login, register
from test_file_upload_http import live_api
from test_worker_processes import ProcessHarness, Upstream, upstream_server


class AuthUpstream(Upstream):
    async def complete(self, request: Request):
        body = await request.json()
        prompts = [item["content"] for item in body["messages"] if item["role"] == "user"]
        marker = prompts[-1].removeprefix("P41 ")
        has_result = any(item["role"] == "tool" for item in body["messages"])

        async def stream():
            def frame(**chunk):
                return "data: " + json.dumps(chat_chunk(**chunk)) + "\n\n"

            if marker == "idle" and not has_result:
                yield frame(
                    delta={
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "report",
                                "type": "function",
                                "function": {
                                    "name": "create_report",
                                    "arguments": json.dumps(
                                        {
                                            "title": "AuthEvidence",
                                            "markdown": "# P4.1 Fixture\n\nVerified report.\n",
                                        }
                                    ),
                                },
                            }
                        ]
                    }
                )
                yield frame(finish="tool_calls")
            else:
                yield frame(delta={"content": f"Started {marker}. "})
                self.started[marker].set()
                if marker == "idle":
                    await self.release[marker].wait()
                elif marker == "busy":
                    while not self.release[marker].is_set():  # noqa: ASYNC110
                        yield frame(delta={"content": "Still working. "})
                        await asyncio.sleep(0.09)
                yield frame(delta={"content": f"Finished {marker} offline."})
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")

    async def release_fixture(self, request: Request):
        marker = (await request.json())["marker"]
        assert marker in {"idle", "busy"}
        self.release[marker].set()
        return {"released": True}


@pytest.mark.skipif(os.getenv("P41_BROWSER_ACCEPTANCE") != "1", reason="Requires Chromium")
@requires_redis
async def test_browser_sessions_on_independent_api_and_worker(tmp_path, redis_container):
    upstream = AuthUpstream()
    settings = await redis_settings(tmp_path, redis_container)
    async with upstream_server(upstream, search=upstream.release_fixture) as upstream_url:
        harness = ProcessHarness(settings, tmp_path, upstream_url)
        origin = str(harness.client.base_url).rstrip("/")
        harness.env["P41_PUBLIC_ORIGINS"] = origin
        try:
            await harness.start_api(local_frontend=True, fixture_logins=False)
            async with httpx.AsyncClient(base_url=origin + "/api", trust_env=False) as client:
                await register(client, "alice-p41", origin)
                alice = await login(client, "alice-p41", origin)
            async with harness.store.transaction() as db:
                await db.execute(
                    memberships.insert().values(
                        tenant_id="tenant-a",
                        user_id=alice["user_id"],
                        status="active",
                        created_at="fixture",
                    )
                )
            await harness.worker("auth-worker")
            browser = await asyncio.create_subprocess_exec(
                "node",
                str(ROOT / "scripts/browser/account-switching.mjs"),
                origin + "/",
                str(tmp_path),
                upstream_url.removesuffix("/v1") + "/search",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                async with asyncio.timeout(100):
                    stdout, stderr = await browser.communicate()
            finally:
                if browser.returncode is None:
                    browser.kill()
                    await browser.wait()
            assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
            result = json.loads(stdout)
            assert result["idle_ms"] < 5000 and result["busy_ms"] < 5000
            assert result["stale_status"] == 403 and result["report_verified"]
            print(json.dumps(result))
            smoke = await asyncio.create_subprocess_exec(
                "node",
                str(ROOT / "scripts/frontend/smoke.mjs"),
                origin + "/api",
                env=os.environ
                | {
                    "P41_SMOKE_USER_A": "alice-p41",
                    "P41_SMOKE_PASSWORD_A": PASSWORD,
                    "P41_SMOKE_USER_B": "bob-p41",
                    "P41_SMOKE_PASSWORD_B": PASSWORD,
                },
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                async with asyncio.timeout(45):
                    stdout, stderr = await smoke.communicate()
            finally:
                if smoke.returncode is None:
                    smoke.kill()
                    await smoke.wait()
            assert smoke.returncode == 0, (stdout + stderr).decode("utf-8", errors="replace")
            print(stdout.decode("utf-8", errors="replace"))
        finally:
            for marker in ("idle", "busy"):
                upstream.release[marker].set()
            await harness.close()


class HoldCookieResponse:
    def __init__(self, app, *, path, held, release):
        self.app, self.path, self.held, self.release = app, path, held, release

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] != "POST":
            return await self.app(scope, receive, send)
        path = scope["path"]
        if path.startswith("/api/conversations/") and path.endswith("/messages"):
            path = "/api/conversations/{id}/messages"
        if path != self.path:
            return await self.app(scope, receive, send)

        async def send_after_release(message):
            # The handler has committed and built Set-Cookie. ASGI has sent no headers yet.
            lifetime = b"Max-Age=0" if self.path == "/api/auth/logout" else b"Max-Age=604800"
            if message["type"] == "http.response.start" and any(
                key == b"set-cookie" and lifetime in value for key, value in message["headers"]
            ):
                self.held.set()
                await asyncio.wait_for(self.release.wait(), 20)
            await send(message)

        return await self.app(scope, receive, send_after_release)


@pytest.mark.skipif(os.getenv("P41_BROWSER_ACCEPTANCE") != "1", reason="Requires Chromium")
@pytest.mark.parametrize(
    "path", ["/api/conversations/{id}/messages", "/api/auth/tenant", "/api/auth/logout"]
)
async def test_late_cookie_response_cannot_replace_new_browser_login(tmp_path, monkeypatch, path):
    held, release = asyncio.Event(), asyncio.Event()
    create_app = test_file_upload_http.create_app

    def create_delayed_app(*args, **kwargs):
        app = create_app(*args, **kwargs)
        app.add_middleware(HoldCookieResponse, path=path, held=held, release=release)

        @app.get("/fixture/held")
        async def wait_for_headers():
            await asyncio.wait_for(held.wait(), 12)
            return {"held": True}

        @app.post("/fixture/release")
        async def release_headers():
            release.set()
            return {"released": True}

        return app

    monkeypatch.setattr(test_file_upload_http, "create_app", create_delayed_app)
    async with live_api(
        await database_settings(tmp_path),
        local_frontend=True,
        login=True,
        embedded_worker=False,
    ) as (api, client):
        browser_url = str(client.base_url.copy_with(path="/"))
        origin = browser_url.rstrip("/")
        await register(client, "race-alice", origin)
        await register(client, "race-bob", origin)
        alice = await login(client, "race-alice", origin)
        async with api.state.store.transaction() as db:
            await db.execute(
                memberships.insert().values(
                    tenant_id="tenant-a",
                    user_id=alice["user_id"],
                    status="active",
                    created_at="fixture",
                )
            )
        browser = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/session-cookie-race.mjs"),
            browser_url,
            str(tmp_path),
            path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(45):
                stdout, stderr = await browser.communicate()
        finally:
            release.set()
            if browser.returncode is None:
                browser.kill()
                await browser.wait()
        assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
        assert json.loads(stdout) == {"late_response": path, "account_after_reload": "race-bob"}
