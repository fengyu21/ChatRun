import asyncio
import json
import math
import os
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import replace

import httpx
import pytest
from app.agent.context import ATTACHMENT_METADATA
from app.agent.model_wire import estimate_tool_message_tokens, tool_message_size
from app.agent.tools import ToolExecutionContext
from app.contracts import ToolResult
from app.db.schema import files, runs
from app.workspace.document_tools import READ_RESULT_LIMIT, ReadArguments, read_markdown
from conftest import (
    ROOT,
    chat_chunk,
    conversation,
    database_settings,
    headers,
    persisted_events,
    submit_with_headers,
    wait_run,
)
from fastapi import Request
from fastapi.responses import StreamingResponse
from test_auth_sessions import PASSWORD, register
from test_file_sharing import current_tool_outputs, tool_outputs
from test_step_recovery import execution, tool
from test_worker_processes import (
    ProcessHarness,
    Upstream,
    expire_stopped_lease,
    until,
    upstream_server,
)

REPORT = '# 样本量和页码\r\n\r\n样本量：42（第 3 页）。包含 "引号"、\\反斜杠和 🧪。\n'
LONG_REPORT = REPORT + '样本量🧪"\\\t' * 1_700
DAMAGE = {
    "missing": "report_file_missing",
    "partial": "report_size_mismatch",
    "digest": "report_digest_mismatch",
}
PROCESS = pytest.mark.skipif(
    os.getenv("P45_READBACK_PROCESS") != "1", reason="Requires independent API and workers"
)


class ReadbackUpstream(Upstream):
    def __init__(self):
        super().__init__()
        self.requests = defaultdict(list)
        self.reports = {}

    async def complete(self, request: Request):
        body = await request.json()
        marker = next(
            row["content"].removeprefix("P32 ")
            for row in reversed(body["messages"])
            if row["role"] == "user" and (row["content"] or "").startswith("P32 ")
        )
        self.requests[marker].append(body)
        outputs = current_tool_outputs(body)
        reads = [result for key, result in outputs.items() if key.startswith("read")]

        async def stream():
            def frame(**chunk):
                return "data: " + json.dumps(chat_chunk(**chunk)) + "\n\n"

            if "written" in outputs:
                self.reports[marker] = outputs["written"]["file_id"]
            if marker in {"draft", "export", "long", *DAMAGE} and "written" not in outputs:
                markdown = LONG_REPORT if marker == "long" else REPORT
                call = tool("written", "create_report", title="Readback", markdown=markdown)
            elif not reads:
                if marker in DAMAGE:
                    self.started[marker].set()
                    await self.release[marker].wait()
                file_id = (
                    self.reports[marker]
                    if marker in self.reports
                    else next(iter(self.reports.values()))
                )
                call = tool("read", "read_document", file_id=file_id)
            elif (cursor := reads[-1].get("next_char")) is not None:
                call = tool(
                    f"read-{len(reads) + 1}",
                    "read_document",
                    file_id=reads[-1]["file_id"],
                    start_char=cursor,
                )
            else:
                call = None

            if call:
                yield frame(delta={"tool_calls": [{"index": 0, **call}]})
                yield frame(finish="tool_calls")
            else:
                self.started[marker].set()
                if marker == "draft":
                    await self.release[marker].wait()
                yield frame(delta={"content": "Review complete."})
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")


@asynccontextmanager
async def readback(tmp_path, *, frontend=False):
    upstream = ReadbackUpstream()
    async with upstream_server(upstream) as base:
        h = ProcessHarness(await database_settings(tmp_path), tmp_path, base)
        h.env.update(
            P32_LEASE_SECONDS="12", P0_MODEL_TIMEOUT="60", P1_MODEL_CONTEXT_TOKENS="200000"
        )
        if frontend:
            h.env["P41_PUBLIC_ORIGINS"] = str(h.client.base_url).rstrip("/")
        try:
            await h.start_api(local_frontend=frontend, fixture_logins=not frontend)
            yield h, upstream
        finally:
            for marker in ("draft", *DAMAGE):
                upstream.release[marker].set()
            await h.close()


async def review(h, room, marker, *, user="user-a", attachment_ids=()):
    response = await submit_with_headers(
        h.client, room, f"P32 {marker}", headers(user), attachment_ids=list(attachment_ids)
    )
    assert response.status_code == 202, response.text
    return await wait_run(h.client, response.json()["run_id"], user)


@PROCESS
async def test_staged_report_is_readable_only_in_its_run_and_survives_takeover(tmp_path):
    async with readback(tmp_path) as (h, upstream):
        a = await h.worker("a")
        run_id = await h.send(await conversation(h.client), "draft")
        await asyncio.wait_for(upstream.started["draft"].wait(), 12)
        file_id = upstream.reports["draft"]
        row = await h.row(files, file_id)
        assert row["state"] == "staged"
        stored = await h.read_object(await h.object_key(file_id))
        read_step = next(
            s for s in await h.store.list_steps(run_id) if s["tool_name"] == "read_document"
        )
        saved = ToolResult.model_validate_json(read_step["output"])
        assert saved.result["text"].encode() == stored == REPORT.encode()
        assert tool_outputs(upstream.requests["draft"][-1])["read"] == saved.result
        path = f"/files/{file_id}/content"
        assert (await h.client.get(path, headers=headers())).status_code == 404
        assert not (await h.client.get("/files", headers=headers())).json()["files"]

        await h.worker("b")
        for user in ("user-a", "user-a2", "user-b"):
            denied = await review(
                h, await conversation(h.client, user), f"denied-{user}", user=user
            )
            assert denied["state"] == "succeeded"
            result = tool_outputs(upstream.requests[f"denied-{user}"][-1])["read"]
            assert result["warnings"] == ["file_not_available_to_this_run"] and "text" not in result

        await a.kill()
        await expire_stopped_lease(h, run_id, 1)
        upstream.release["draft"].set()
        _, trace, steps = await execution(h, run_id)
        assert (await h.row(runs, run_id))["fencing_token"] == 2
        assert next(s for s in steps if s["id"] == read_step["id"]) == read_step
        assert tool_outputs(upstream.requests["draft"][-1])["read"] == saved.result
        assert sum(e["type"] == "artifact.created" for e in trace) == 1
        observation = next(e["data"]["observation"] for e in trace if "observation" in e["data"])
        assert observation["char_range"] == {"start": 0, "end": len(REPORT)}
        assert observation["eof"] and "pages" not in observation
        diagnostic = await h.client.get(f"/runs/{run_id}/trace", headers=headers())
        assert diagnostic.status_code == 200
        (coverage,) = [
            event["data"]["observation"]
            for event in diagnostic.json()["events"]
            if "observation" in event["data"]
        ]
        assert coverage == {key: value for key, value in observation.items() if key != "file_id"}
        assert (await h.client.get(path, headers=headers())).content == REPORT.encode()

        room = await conversation(h.client)
        attached = await review(h, room, "attached", attachment_ids=[file_id])
        assert attached["state"] == "succeeded"
        metadata = next(
            json.loads(row["content"].split(ATTACHMENT_METADATA, 1)[1])
            for row in upstream.requests["attached"][0]["messages"]
            if ATTACHMENT_METADATA in (row["content"] or "")
        )
        assert metadata == [{"id": file_id, "name": "Readback.md", "media_type": "text/markdown"}]
        assert tool_outputs(upstream.requests["attached"][-1])["read"]["text"] == REPORT
        for target, marker in ((room, "history-only"), (await conversation(h.client), "id-only")):
            assert (await review(h, target, marker))["state"] == "succeeded"
            result = current_tool_outputs(upstream.requests[marker][-1])["read"]
            assert result["warnings"] == ["file_not_available_to_this_run"] and "text" not in result


@PROCESS
async def test_damaged_staged_reports_return_diagnostics_and_are_cleaned(tmp_path):
    async with readback(tmp_path) as (h, upstream):
        await h.worker("reader")
        for marker, warning in DAMAGE.items():
            run_id = await h.send(await conversation(h.client), marker)
            await asyncio.wait_for(upstream.started[marker].wait(), 12)
            file_id = upstream.reports[marker]
            row = await h.row(files, file_id)
            key = await h.object_key(file_id)
            damaged = (
                None
                if marker == "missing"
                else (b"partial" if marker == "partial" else b"x" * row["size_bytes"])
            )
            await h.damage_object(key, damaged)
            upstream.release[marker].set()
            assert (await wait_run(h.client, run_id))["state"] == "failed"
            result = tool_outputs(upstream.requests[marker][-1])["read"]
            assert result == {
                "file_id": file_id,
                "media_type": "text/markdown",
                "warnings": [warning],
            }
            assert not any(
                e["type"] == "artifact.created" for e in await persisted_events(h.store, run_id)
            )

            async def cleaned(file_id=file_id, key=key):
                return await h.row(files, file_id) is None and await h.read_object(key) is None

            await until(cleaned, "Failed report was not cleaned")


@PROCESS
async def test_worker_sends_complete_long_report_in_budgeted_segments(tmp_path):
    async with readback(tmp_path) as (h, upstream):
        await h.worker("reader")
        run_id = await h.send(await conversation(h.client), "long")
        _, _, steps = await execution(h, run_id)
        outputs = tool_outputs(upstream.requests["long"][-1])
        cursor = 0
        parts = []
        for step in steps:
            if step["tool_name"] != "read_document":
                continue
            saved = ToolResult.model_validate_json(step["output"])
            result = saved.result
            assert result == outputs[step["tool_call_id"]]
            assert estimate_tool_message_tokens(saved) <= min(
                READ_RESULT_LIMIT, step["execution"]["budget"]
            )
            assert result["char_range"]["start"] == cursor < result["char_range"]["end"]
            cursor = result["char_range"]["end"]
            assert result["next_char"] == (cursor if cursor < len(LONG_REPORT) else None)
            assert result["eof"] == (cursor == len(LONG_REPORT))
            parts.append(result["text"])
        assert len(parts) > 1 and "".join(parts) == LONG_REPORT


def test_tool_message_budget_uses_scaled_tokens_independently_of_wire_bytes():
    tool = ToolResult(name="read_document", tool_call_id="read", result={"text": "雪" * 100})
    raw = tool_message_size(tool)
    scaled = tool_message_size(tool, scale=1.5)

    assert scaled.wire_bytes == raw.wire_bytes
    assert scaled.estimated_tokens == math.ceil(raw.estimated_tokens * 1.5)
    assert scaled.estimated_tokens != scaled.wire_bytes
    assert estimate_tool_message_tokens(tool, scale=1.5) == scaled.estimated_tokens


def test_markdown_segments_preserve_utf8_and_fit_serialized_tool_budget():
    content = '样本量🧪"\\\t' * 1_700
    row = {"id": "file_fixture", "name": '样本量 "核对".md'}
    context = ToolExecutionContext("run", "step", "read", "tenant", "user", result_budget=1_500)
    start, spans = 0, []
    while start < len(content):
        args = ReadArguments(file_id=row["id"], start_char=start)
        segment = read_markdown(args, context, row, content)
        result = segment.model_dump()
        envelope = ToolResult(
            name="read_document", tool_call_id=context.tool_call_id, result=result
        )
        assert estimate_tool_message_tokens(envelope) <= context.result_budget
        assert segment.char_range.start == start < segment.char_range.end
        spans.append(segment.text)
        start = segment.char_range.end
        assert segment.eof == (start == len(content))
        assert segment.next_char == (None if segment.eof else start)
    assert len(spans) > 1 and "".join(spans) == content
    tiny = replace(context, result_budget=180)
    warning = read_markdown(ReadArguments(file_id=row["id"]), tiny, row, content)
    assert warning.warnings == ["context_budget_exhausted"]
    diagnostic = ToolResult(name="read_document", tool_call_id="read", result=warning.model_dump())
    assert estimate_tool_message_tokens(diagnostic) <= tiny.result_budget


@pytest.mark.skipif(os.getenv("P45_READBACK_BROWSER") != "1", reason="Requires Chromium")
async def test_browser_selects_owned_report_in_a_new_chat(tmp_path):
    async with readback(tmp_path, frontend=True) as (h, upstream):
        origin = str(h.client.base_url).rstrip("/")
        async with httpx.AsyncClient(base_url=origin + "/api", trust_env=False) as client:
            await register(client, "readback-browser", origin)
        await h.worker("browser")
        browser = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/file-readback.mjs"),
            origin + "/",
            str(tmp_path),
            env=os.environ | {"P45_READBACK_BROWSER_PASSWORD": PASSWORD},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(70):
                _, stderr = await browser.communicate()
        finally:
            if browser.returncode is None:
                browser.kill()
                await browser.wait()
        assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
        assert tool_outputs(upstream.requests["review"][-1])["read"]["text"] == REPORT
