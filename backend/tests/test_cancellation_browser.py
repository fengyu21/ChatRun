import asyncio
import json
import os

import pytest
from app.contracts import ModelDelta, ModelResponse
from conftest import ROOT, StubModel, headers
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings, requires_redis
from test_file_upload_http import live_api


@pytest.mark.skipif(os.getenv("P34_BROWSER_ACCEPTANCE") != "1", reason="Requires Chromium")
@requires_redis
async def test_browser_stops_chat_and_task_and_reopens_trace_after_cold_reload(
    tmp_path, redis_container
):
    class BrowserModel(StubModel):
        async def stream(self, request):
            latest = next(
                message.content for message in reversed(request.messages) if message.role == "user"
            )
            if latest.startswith("P34 browser slow"):
                yield ModelDelta(text="Browser partial text.")
                await asyncio.Event().wait()
            yield ModelDelta(text="Done")
            yield ModelResponse(text="Done")

    async with live_api(
        await redis_settings(tmp_path, redis_container), model=BrowserModel(), local_frontend=True
    ) as (_api, client):
        process = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/run-diagnostics.mjs"),
            str(client.base_url.copy_with(path="/")),
            str(tmp_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(80):
                stdout, stderr = await process.communicate()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode == 0, stderr.decode("utf-8", errors="replace")
        result = json.loads(stdout)
        finished = await client.get(f"/runs/{result['runId']}", headers=headers())
        assert finished.json()["state"] == "cancelled"
        assert result["reloaded"]
