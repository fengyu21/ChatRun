import asyncio
import json
import os
from collections import defaultdict
from datetime import UTC, datetime

import pytest
import sqlalchemy as sa
from app.db.schema import execution_parts, files, run_files, runs, task_proposals
from conftest import (
    chat_chunk,
    conversation,
    database_settings,
    headers,
    persisted_events,
    submit,
    submit_with_headers,
    wait_run,
)
from fastapi import Request
from fastapi.responses import JSONResponse, StreamingResponse
from r04_fixtures import redis_container as redis_container
from r04_fixtures import redis_settings, requires_redis
from test_chat_history import inspect_message, receipt, transcript
from test_context_compaction import is_summary, seed
from test_conversation_sse import receive
from test_conversation_sse import until as sse_until
from test_file_upload_http import paper, pdf_upload
from test_tasks import act
from test_worker_processes import (
    ProcessHarness,
    Upstream,
    expire_stopped_lease,
    release_marker,
    until,
    upstream_server,
    wait_marker,
)

pytestmark = pytest.mark.skipif(
    os.getenv("P33_PROCESS_ACCEPTANCE") != "1",
    reason="Set P33_PROCESS_ACCEPTANCE=1 for process tests",
)
REPORT = "# Measured evidence\n\nSource verified.\n"
CONTROLLED_LEASE = {"P32_LEASE_SECONDS": "12"}


def tool(call_id, name, **arguments):
    return dict(
        id=call_id,
        type="function",
        function=dict(
            name=name,
            arguments=json.dumps(arguments, ensure_ascii=False),
        ),
    )


class Upstream33(Upstream):
    def __init__(self):
        super().__init__()
        self.requests = defaultdict(list)
        self.searches = defaultdict(list)

    async def search(self, request: Request):
        query = (await request.json())["query"]
        self.searches[query].append(datetime.now(UTC))
        if query in {"rate-limit", "over-limit"} and len(self.searches[query]) == 1:
            return JSONResponse(
                {}, 429, headers={"Retry-After": "5" if query == "rate-limit" else "90"}
            )
        fat = query == "fat"
        return {
            "results": [
                {
                    "title": "Evidence " + str(index),
                    "url": "https://example.test/" + ("a" * 1700 if fat else str(index)),
                    "content": ("s" * 2000 if fat else "Measured 90 ms."),
                }
                for index in range(5 if fat else 1)
            ]
        }

    async def complete(self, request: Request):
        body = await request.json()
        prompt = [item["content"] for item in body["messages"] if item["role"] == "user"]
        marker = next(
            (item.rsplit("P32 ", 1)[1] for item in reversed(prompt) if "P32 " in item), "seed"
        )
        if is_summary(body):
            marker = "summary"
        self.requests[marker].append(body)
        results = [
            json.loads(item["content"]) for item in body["messages"] if item["role"] == "tool"
        ]
        if (
            marker == "retry-input"
            and results
            and sum(
                any(item["role"] == "tool" for item in packet["messages"])
                for packet in self.requests[marker]
            )
            == 1
        ):
            return JSONResponse(
                {"error": {"message": "fixture"}}, 429, headers={"Retry-After": "5"}
            )

        reports = [tool("report", "create_report", title="Evidence", markdown=REPORT)]
        if marker == "two-reports":
            reports.append(
                tool("another", "create_report", title="Also evidence", markdown=REPORT + "B")
            )
        calls = []
        if marker in {"chain", "retry-input"} and not results:
            calls = [tool("search", "web_search", query="fat"), *reports]
        elif marker in {"rate-limit", "over-limit"} and not results:
            calls = [tool("search", "web_search", query=marker)]
        elif marker == "repair-args" and len(results) < 2:
            calls = [
                tool(
                    "invalid" if not results else "fixed",
                    "web_search",
                    query=[] if not results else "fixed",
                )
            ]
        elif marker in {"report-only", "two-reports"} and not results:
            calls = reports
        elif marker == "draft" and not results:
            calls = [
                tool(
                    "draft",
                    "create_task",
                    title="Draft",
                    instruction="Original draft instruction",
                    mode="immediate",
                )
            ]

        async def stream():
            def frame(**chunk):
                return "data: " + json.dumps(chat_chunk(**chunk)) + "\n\n"

            if marker == "first-timeout" and len(self.requests[marker]) == 1:
                await asyncio.sleep(1.55)
            if calls:
                if marker in {"chain", "retry-input"}:
                    yield frame(delta={"content": "Collected. "})
                yield frame(
                    delta={
                        "tool_calls": [{"index": index, **call} for index, call in enumerate(calls)]
                    }
                )
                yield frame(finish="tool_calls")
            else:
                if marker in {"partial", "partial-timeout"}:
                    yield frame(delta={"content": "Unfinished. "})
                    if marker == "partial":
                        await self.release[marker].wait()
                    else:
                        await asyncio.sleep(1.55)
                answer = "Earlier history summarized." if marker == "summary" else "Complete."
                yield frame(delta={"content": answer})
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")


class Harness33(ProcessHarness):
    probe_file = "p33_worker_probe.py"

    def __init__(self, settings, directory, base):
        super().__init__(settings, directory, base)
        self.env.update(
            TAVILY_API_KEY="fixture-key",
            P33_SEARCH_URL=base.removesuffix("/v1") + "/search",
            P33_STEP_ATTEMPTS="3",
            P33_RETRY_BASE="0.05",
            P33_RETRY_CAP="8",
            P33_RETRY_WAIT="10",
            P1_SERVICE_CONTEXT_TOKENS="24000",
            P1_MODEL_CONTEXT_TOKENS="24000",
            P1_MODEL_INPUT_TOKENS="24000",
            P0_MODEL_MAX_TOKENS="400",
            P1_CONTEXT_MARGIN_TOKENS="128",
        )


@pytest.fixture
async def p33(tmp_path):
    upstream = Upstream33()
    async with upstream_server(upstream, search=upstream.search) as base:
        h = Harness33(await database_settings(tmp_path), tmp_path, base)
        try:
            await h.start_api()
            yield h, upstream
        finally:
            await h.close()


async def execution(h, run_id, *, state="succeeded", after=0, actor=None):
    public = await wait_run(h.client, run_id)
    assert public["state"] == state, public
    trace = await persisted_events(h.store, run_id, actor=actor)
    assert [e["seq"] for e in trace] == list(range(1, len(trace) + 1))
    assert sum(e["type"] == "run.finished" for e in trace) == 1
    assert trace[-1]["type"] == "run.finished"
    for name in ("step.started", "step.finished"):
        ids = [e["step_id"] for e in trace if e["type"] == name]
        assert len(ids) == len(set(ids))
    if after:
        assert await persisted_events(h.store, run_id, actor=actor, after=after) == trace[after:]
    return public, trace, await h.store.list_steps(run_id)


@pytest.mark.parametrize("mode", ["model-committed", "search-committed"])
async def test_batch_survives_crash_and_keeps_ordered_clipped_results(p33, mode):
    h, upstream = p33
    conv = await conversation(h.client)
    a = await h.worker("a", mode, **CONTROLLED_LEASE)
    run_id = await h.send(conv, "chain")
    fault = await wait_marker(h, "p33-fault")
    assert fault["generation"] == 1
    await a.kill()
    await expire_stopped_lease(h, run_id, 1)
    await h.worker("b", "plain", **CONTROLLED_LEASE)
    public, trace, rows = await execution(h, run_id)
    assert len(upstream.requests["chain"]) == 2
    assert len(upstream.searches["fat"]) == 1
    assert [row["tool_call_id"] for row in rows if row["kind"] == "tool"] == ["search", "report"]
    assert all(row["attempt"] == 1 for row in rows)
    last = upstream.requests["chain"][-1]
    received = [json.loads(item["content"]) for item in last["messages"] if item["role"] == "tool"]
    assert received[0]["result"]["truncated"]
    assert [json.loads(row["output"]) for row in rows if row["kind"] == "tool"] == received
    assert trace[-1]["data"]["message_id"]
    assert public["artifacts"][0]["id"] == received[1]["result"]["file_id"]
    assert (await h.row(runs, run_id))["fencing_token"] == 2


@pytest.mark.parametrize(
    "mode",
    [
        "report-reserved",
        "report-partial",
        "report-written",
        "report-selected",
        "report-pending",
        "report-committed",
    ],
)
async def test_report_recovers_the_same_reservation_and_publishes_once(p33, mode):
    h, upstream = p33
    conv = await conversation(h.client)
    a = await h.worker("a", mode, **CONTROLLED_LEASE)
    run_id = await h.send(conv, "two-reports" if mode == "report-selected" else "report-only")
    fault = await wait_marker(h, "p33-fault")
    if mode == "report-pending":
        async with h.store.engine.connect() as db:
            fid, sid = (
                await db.execute(
                    sa.select(files.c.id, files.c.step_id).where(files.c.run_id == run_id)
                )
            ).one()
            fault = dict(file_id=fid, step_id=sid)
    report = await h.row(files, fault["file_id"])
    assert report["state"] == "staged"
    download = f"/files/{report['id']}/content"
    assert (await h.client.get(download, headers=headers())).status_code == 404
    active = await h.row(runs, run_id)
    await a.kill()
    await expire_stopped_lease(h, run_id, active["fencing_token"])
    await h.worker("b", "plain", **CONTROLLED_LEASE)
    public, trace, rows = await execution(h, run_id)
    assert {item["id"] for item in public["artifacts"]} == {
        e["data"]["file_id"] for e in trace if e["type"] == "artifact.created"
    }
    assert len(public["artifacts"]) == (2 if mode == "report-selected" else 1)
    data = (await h.client.get(download, headers=headers())).text
    assert data == (REPORT if report["name"] == "Evidence.md" else REPORT + "B")
    step = next(r for r in rows if r["id"] == fault["step_id"])
    assert step["attempt"] == (2 if mode in {"report-reserved", "report-partial"} else 1)
    assert (
        len(upstream.requests["two-reports" if mode == "report-selected" else "report-only"]) == 2
    )


@pytest.mark.parametrize("mode", ["report-lost", "report-conflict"])
async def test_report_put_unknown_reconciles_without_new_attempt(p33, mode):
    h, upstream = p33
    await h.worker("writer", mode, **CONTROLLED_LEASE)
    run_id = await h.send(await conversation(h.client), "report-only")
    public, trace, rows = await execution(h, run_id)
    (report,) = public["artifacts"]
    assert await h.read_object(await h.object_key(report["id"])) == REPORT.encode()
    assert sum(e["type"] == "artifact.created" for e in trace) == 1
    (tool_step,) = [r for r in rows if r["tool_name"] == "create_report"]
    assert tool_step["attempt"] == 1
    assert len(upstream.requests["report-only"]) == 2


async def test_tool_receipt_recovers_original_fields_after_user_edit_and_reject(p33):
    h, upstream = p33
    conv = await conversation(h.client)
    a = await h.worker("a", "proposal")
    run_id = await h.send(conv, "draft")
    fault = await wait_marker(h, "p33-fault")
    proposal_id = fault["proposal_id"]
    edited = await h.client.patch(
        f"/task-proposals/{proposal_id}",
        headers=headers(),
        json={
            "revision": 1,
            "parameters": {
                "title": "Edited",
                "instruction": "Edited instructions",
                "mode": "immediate",
            },
        },
    )
    assert edited.status_code == 200
    assert (await act(h.client, proposal_id, "reject", revision=2)).status_code == 200
    await a.kill()
    await h.worker("b", "plain")
    _, trace, rows = await execution(h, run_id)
    assert sum(e["type"] == "task.proposed" for e in trace) == 1
    assert (await h.row(task_proposals, proposal_id))["status"] == "rejected"
    receipt = json.loads(rows[1]["output"])["result"]
    assert receipt["proposal_id"] == proposal_id and receipt["status"] == "pending"
    assert receipt["parameters"]["instruction"] == "Original draft instruction"
    assert rows[1]["attempt"] == 1
    assert len(upstream.requests["draft"]) == 2


async def test_rate_limit_wait_is_durable_and_excessive_wait_becomes_tool_error(p33):
    h, upstream = p33
    left, right = await conversation(h.client), await conversation(h.client)
    a = await h.worker("a", "retry", **CONTROLLED_LEASE)
    limited = await h.send(left, "rate-limit")
    fault = await wait_marker(h, "p33-fault")
    step = (await h.store.list_steps(limited))[1]
    assert step["id"] == fault["step_id"] and step["retry_wait"] == 5
    assert step["retry_errors"][0]["error"]["code"] == "search_http_transient"
    await a.kill()
    await expire_stopped_lease(h, limited, 1)
    await h.worker("b", "plain", **CONTROLLED_LEASE)
    _, _, rows = await execution(h, limited)
    assert rows[1]["id"] == step["id"] and rows[1]["attempt"] == 2 and rows[1]["retry_wait"] == 5
    assert rows[1]["retry_errors"] == step["retry_errors"]
    assert len(upstream.searches["rate-limit"]) == 2
    assert upstream.searches["rate-limit"][1] >= step["not_before"]
    response = await h.client.get(f"/runs/{limited}/trace", headers=headers())
    assert response.status_code == 200 and "fencing_token" not in response.text
    diagnosis = response.json()
    assert diagnosis["run"]["state"] == "succeeded"
    search_step = diagnosis["steps"][1]
    assert search_step["tool"] == "web_search" and search_step["result_recorded"]
    assert [item["attempt"] for item in search_step["attempt_registrations"]] == [1, 2]
    assert search_step["errors"][0]["error"]["code"] == "search_http_transient"
    assert search_step["errors"][0]["not_before"] == step["not_before"].isoformat()
    recoveries = [e["seq"] for e in diagnosis["events"] if e["type"] == "run.recovered"]
    recovered = [e for e in diagnosis["events"] if e["type"] == "run.recovery_result"]
    assert len(recoveries) == 1, (
        recoveries,
        recovered,
        (await h.row(runs, limited))["fencing_token"],
    )
    assert [(e["data"]["recovery_seq"], e["step_id"], e["data"]["outcome"]) for e in recovered] == [
        (recoveries[0], rows[0]["id"], "reused_result"),
        (recoveries[0], rows[1]["id"], "retry_registered"),
        (recoveries[0], rows[2]["id"], "completed"),
    ]
    over = await h.send(right, "over-limit")
    _, _, rows = await execution(h, over)
    assert rows[1]["attempt"] == 1 and rows[1]["retry_wait"] == 0
    assert len(upstream.searches["over-limit"]) == 1
    assert json.loads(rows[1]["output"])["result"]["error"]["code"] == "search_http_transient"


async def test_model_retry_rebuilds_exact_wire_input_with_original_summary(p33):
    h, upstream = p33
    conv = await conversation(h.client)
    a = await h.worker("a", "plain", **CONTROLLED_LEASE)
    await seed(h.client, conv, [3100] * 7)
    run_id = await h.send(conv, "retry-input")

    async def waiting():
        return next((row for row in await h.store.list_steps(run_id) if row["not_before"]), None)

    initial = await until(waiting, "No persisted model backoff")
    assert initial["execution"]["stats"]["checkpoint_id"] is not None
    assert (await submit(h.client, conv, "Later turn, outside the manifest.")).status_code == 202
    await a.kill()
    await expire_stopped_lease(h, run_id, 1)
    await h.worker("b", "plain", **CONTROLLED_LEASE)
    _, trace, rows = await execution(h, run_id)
    _, sent, resent = upstream.requests["retry-input"]
    assert sent == resent
    assert rows[-1]["attempt"] == 2 and rows[-1]["id"] == initial["id"]
    assert sum(e["type"] == "run.recovered" for e in trace) == 1
    assert sum(e["type"] == "context.stats" for e in trace) == 2
    async with h.store.engine.connect() as db:
        parts = (
            (
                await db.execute(
                    sa.select(execution_parts.c.body).where(execution_parts.c.run_id == run_id)
                )
            )
            .scalars()
            .all()
        )
    assert not any('"role":"tool"' in part for part in parts)


@pytest.mark.parametrize("takeovers", [1, 2])
async def test_registered_but_unsent_attempt_counts_and_old_owner_cannot_send(p33, takeovers):
    h, upstream = p33
    conv = await conversation(h.client)
    a = await h.worker("a", "registered", **CONTROLLED_LEASE)
    run_id = await h.send(conv, "registered")
    old = await wait_marker(h, "p33-fault")
    assert old["attempt"] == 1 and not upstream.requests["registered"]
    await expire_stopped_lease(h, run_id, 1, pause=a.pause)
    b = await h.worker(
        "b",
        "registered" if takeovers == 2 else "plain",
        P33_REGISTERED_MARKER="p33-second-worker",
        **CONTROLLED_LEASE,
    )
    if takeovers == 2:
        second = await wait_marker(h, "p33-second-worker")
        assert second == {"step_id": old["step_id"], "attempt": 2, "generation": 2}
        await expire_stopped_lease(h, run_id, 2, pause=b.pause)
        release_marker(h, "p33-continue")
        a.resume()
    _, _, rows = await execution(h, run_id)
    release_marker(h, "p33-continue")
    a.resume()
    b.resume()
    await asyncio.sleep(0.4)
    assert rows[0]["id"] == old["step_id"] and rows[0]["attempt"] == 1 + takeovers
    assert len(upstream.requests["registered"]) == 1
    response = await h.client.get(f"/runs/{run_id}/trace", headers=headers())
    assert response.status_code == 200
    timeline = response.json()["events"]
    recoveries = [item["seq"] for item in timeline if item["type"] == "run.recovered"]
    retries = [
        item["data"]["recovery_seq"]
        for item in timeline
        if item["type"] == "run.recovery_result" and item["data"]["outcome"] == "retry_registered"
    ]
    assert len(recoveries) == takeovers and recoveries == retries


@requires_redis
@pytest.mark.parametrize("marker", ["first-timeout", "partial-timeout", "partial"])
async def test_model_timeout_or_crash_fences_only_the_current_step(
    tmp_path, marker, redis_container
):
    upstream = Upstream33()
    settings = await redis_settings(tmp_path, redis_container)
    async with upstream_server(upstream, search=upstream.search) as base:
        h = Harness33(settings, tmp_path, base)
        h.env["P04_REDIS_RECHECK_SECONDS"] = "0.15"
        try:
            await h.start_api()
            conv = await conversation(h.client)
            a = await h.worker(
                "a", "plain", P0_MODEL_TIMEOUT="0.75" if marker != "partial" else "30"
            )
            if marker != "partial":
                warmup = await receipt(h.client, conv, "P32 warmup", "warmup-cutover")
                warm = (await inspect_message(h.store, warmup))["run_id"]
                assert (await wait_run(h.client, warm))["state"] == "succeeded"
            mid = await receipt(h.client, conv, f"P32 {marker}", "p33-output-boundary")
            run_id = (await inspect_message(h.store, mid))["run_id"]
            if marker == "partial":
                path = f"/conversations/{conv}/stream?stream_version=3"
                async with h.client.stream("GET", path, headers=headers()) as response:
                    feed = receive(response)
                    snapshot = (await anext(feed))["data"]["baseline"]
                    text = snapshot["text"]
                    if not text:
                        text = (await sse_until(feed, "message.delta"))["data"]["text"]
                    assert text == "Unfinished. "
                await a.kill()
            await h.worker("b", "plain")
            public, trace, rows = await execution(
                h,
                run_id,
                state="succeeded" if marker == "first-timeout" else "failed",
            )
            assert not any(event["type"] == "message.delta" for event in trace)
            if marker == "first-timeout":
                assert upstream.requests[marker][0] == upstream.requests[marker][1]
                assert rows[0]["attempt"] == 2
            else:
                assert public["error"]["code"] in {"worker_interrupted", "model_timeout"}
                assert len(upstream.requests[marker]) == rows[0]["attempt"] == 1
                assert rows[0]["first_output_at"] is not None
                if marker == "partial":
                    assert trace[-1]["type"] == "run.finished"
                    assert trace[-1]["data"].get("message_id") is None
                    assert all(
                        row["role"] != "assistant" or row["run_id"] != run_id
                        for row in await transcript(h.client, conv)
                    )
                else:
                    assert trace[-1]["data"]["message_id"]
        finally:
            await h.close()


async def test_invalid_arguments_are_correlated_and_corrected(p33):
    h, upstream = p33
    conv = await conversation(h.client)
    await h.worker("a", "plain")
    await h.worker("b", "plain")
    run_id = await h.send(conv, "repair-args")
    _, trace, rows = await execution(h, run_id)
    assert list(upstream.searches) == ["fixed"]
    recovered = json.loads(rows[1]["output"])
    assert recovered["tool_call_id"] == "invalid"
    assert recovered["result"]["error"]["code"] == "search_arguments_invalid"
    assert "query" in recovered["result"]["error"]["message"]
    assert rows[3]["tool_call_id"] == "fixed"
    assert sum(e["type"] == "run.finished" for e in trace) == 1


async def test_snapshot_cannot_send_an_attachment_after_run_access_is_revoked(p33):
    h, upstream = p33
    conv = await conversation(h.client)
    pdf = await pdf_upload(h.client, paper("Private execution source."))
    assert pdf.status_code == 201
    a = await h.worker("a", "registered")
    response = await submit_with_headers(
        h.client, conv, "P32 revoked", headers(), attachment_ids=[pdf.json()["id"]]
    )
    assert response.status_code == 202
    run_id = response.json()["run_id"]
    await wait_marker(h, "p33-fault")
    await a.kill()
    async with h.store.transaction() as db:
        await db.execute(run_files.delete().where(run_files.c.run_id == run_id))
    await h.worker("b", "plain")
    _, trace, (step,) = await execution(h, run_id)
    (outgoing,) = upstream.requests["revoked"]
    assert pdf.json()["id"] not in str(outgoing)
    assert step["execution"]["files"] == [pdf.json()["id"]]
    (stats,) = [e["data"] for e in trace if e["type"] == "context.stats"]
    assert stats["estimated_input_tokens"] < step["execution"]["stats"]["estimated_input_tokens"]


async def test_kill_after_publication_does_not_replay_or_duplicate_reply(p33):
    h, upstream = p33
    room = await conversation(h.client)
    worker = await h.worker("publisher", "published", **CONTROLLED_LEASE)
    rid = await h.send(room, "chain", key="publication-replay")
    assert (await wait_marker(h, "p33-fault"))["run_id"] == rid
    before = await transcript(h.client, room)
    user, reply = before
    assert reply["published"] and reply["content"] == "Collected. Complete."
    assert [part["type"] for part in reply["parts"]] == ["text", "tool", "tool", "text"]
    await worker.kill()
    await h.worker("replacement", "plain", **CONTROLLED_LEASE)
    assert await h.send(room, "chain", key="publication-replay") == rid
    assert await transcript(h.client, room) == before
    public, events, _ = await execution(h, rid)
    assert user["run_id"] == rid and events[-1]["data"]["message_id"] == reply["id"]
    assert len(public["artifacts"]) == 1
    assert sum(event["type"] == "artifact.created" for event in events) == 1
    assert len(upstream.requests["chain"]) == 2 and len(upstream.searches["fat"]) == 1
    assert (await h.row(runs, rid))["fencing_token"] == 1
