import asyncio
import socket

import httpx
import uvicorn
from app.api import create_app
from app.auth import FakeIdentity
from conftest import (
    FakeWebSearch,
    RecordingModel,
    database_settings,
    headers,
    parse_sse,
    submit_with_headers,
)


async def test_real_http_sse_disconnect_and_resume(tmp_path):
    """Real socket transport: disconnect a live reader while worker awaits search."""
    started, release = asyncio.Event(), asyncio.Event()

    class GatedSearch(FakeWebSearch):
        async def search(self, query):
            started.set()
            await release.wait()
            return await super().search(query)

    model = RecordingModel()
    api = create_app(
        await database_settings(tmp_path / "live"),
        model=model,
        search=GatedSearch(),
        identity=FakeIdentity(),
        embedded_worker=True,
    )
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(
            api,
            host="127.0.0.1",
            port=port,
            log_config=None,
            access_log=False,
            ws="none",
            timeout_graceful_shutdown=2,
        )
    )
    task = asyncio.create_task(server.serve(sockets=[listener]))
    try:
        async with asyncio.timeout(5):
            while not server.started:
                if task.done():
                    await task
                    raise AssertionError("HTTP server exited before startup")
                await asyncio.sleep(0.01)
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", timeout=5, trust_env=False
        ) as client:
            health = await client.get("/healthz")
            assert health.status_code == 200 and health.json() == {"status": "ok"}
            foreign = await client.post(
                "/conversations",
                json={},
                headers=headers() | {"Origin": "http://127.0.0.1:5173"},
            )
            assert foreign.status_code == 403
            response = await client.post("/conversations", json={}, headers=headers())
            conv = response.json()["id"]
            response = await submit_with_headers(
                client, conv, "live disconnect probe", headers(key="live-test")
            )
            assert response.status_code == 202
            run_id = response.json()["run_id"]
            await asyncio.wait_for(started.wait(), 2)
            stream_path = f"/conversations/{conv}/stream?stream_version=2"
            async with client.stream("GET", stream_path, headers=headers()) as stream:
                assert stream.headers["content-type"].startswith("text/event-stream")
                assert "no-store" in stream.headers["cache-control"]
                async for line in stream.aiter_lines():
                    if line.startswith("data: "):
                        initial = parse_sse(line)[0]
                        break
            assert initial["type"] == "conversation.snapshot"
            assert initial["data"]["stream_run_id"] == run_id
            # The HTTP connection is now really closed, not just a generator mock.
            await asyncio.sleep(0.02)
            state = (await client.get(f"/runs/{run_id}", headers=headers())).json()["state"]
            assert state == "running"
            release.set()
            async with asyncio.timeout(5):
                while True:
                    run = (await client.get(f"/runs/{run_id}", headers=headers())).json()
                    if run["state"] == "succeeded":
                        break
                    await asyncio.sleep(0.01)
            async with client.stream("GET", stream_path, headers=headers()) as reconnected:
                assert reconnected.status_code == 200
                async for line in reconnected.aiter_lines():
                    if line.startswith("data: "):
                        resumed = parse_sse(line)[0]
                        break
            assert resumed["type"] == "conversation.snapshot"
            assert resumed["data"]["stream_run_id"] is None
            assert resumed["data"]["latest_finished_run_id"] == run_id
            trace = await client.get(f"/runs/{run_id}/trace", headers=headers())
            assert trace.status_code == 200
            assert trace.json()["events"][-1]["type"] == "run.finished"
            messages = (
                await client.get(f"/conversations/{conv}/messages", headers=headers())
            ).json()["messages"]
            assert [m["role"] for m in messages] == ["user", "assistant"]
            assert messages[1]["id"] == resumed["data"]["latest_message_id"]
    finally:
        release.set()
        server.should_exit = True
        async with asyncio.timeout(5):
            await task
        listener.close()
        await model.close()
