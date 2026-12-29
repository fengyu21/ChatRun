import asyncio
import json
import os
import sys
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from app.agent.context import RunContext
from app.agent.model import OpenAIChatModel
from app.agent.model_wire import model_input, wire_input_size
from app.agent.rolling_context import RollingContext
from app.config import Settings
from app.db.chat_history import history_tip
from app.db.context_history import ROLLING_VERSION, ContextHistory
from app.db.execution import frozen_run_limits
from app.db.schema import context_checkpoints, files, history_sequence, messages, runs, steps
from conftest import (
    ROOT,
    auth,
    chat_chunk,
    conversation,
    database_settings,
    headers,
    persisted_events,
    queue_chat,
    sse_response,
    submit_with_headers,
)
from test_document_reports import submit_paper
from test_file_upload_http import live_api, paper, pdf_upload
from test_run_inputs import supplement
from test_schedules import FRIDAY, Clock, create

WINDOW = 4_800
TEST_MODULE = Path(__file__).resolve()
SUMMARY = "Earlier evidence: experiment.pdf p.2 A 120 ms, B 90 ms; p.3 single machine only."
SOURCE_ONLY = "PRIVATE_FILE_DERIVED_FACT"


def configured(settings, window=WINDOW, **options):
    # P2 的固定水位样本使用当时的工具集，P4.5 用例单独开启记忆。
    options.setdefault("memory_enabled", False)
    return replace(
        settings,
        model_context_tokens=window,
        model_max_tokens=256,
        context_margin_tokens=128,
        schedule_scan_interval=3600,
        repair_interval=3600,
        **options,
    )


def output(text, *, usage=True, prompt_tokens=44):
    chunks = [chat_chunk({"content": text}), chat_chunk(finish="stop")]
    if usage:
        chunks.append(usage_chunk(prompt_tokens=prompt_tokens))
    return sse_response(chunks)


def usage_chunk(*, prompt_tokens=44):
    return chat_chunk(
        usage=dict(
            prompt_tokens=prompt_tokens,
            completion_tokens=8,
            total_tokens=prompt_tokens + 8,
            prompt_tokens_details={"cached_tokens": min(12, prompt_tokens)},
        )
    )


def call(name, arguments, call_id, *, prompt_tokens=44):
    return sse_response(
        [
            chat_chunk(
                {
                    "tool_calls": [
                        dict(
                            index=0,
                            id=call_id,
                            type="function",
                            function=dict(
                                name=name,
                                arguments=json.dumps(arguments),
                            ),
                        )
                    ]
                }
            ),
            chat_chunk(finish="tool_calls"),
            usage_chunk(prompt_tokens=prompt_tokens),
        ]
    )


def is_summary(body):
    return (body["messages"][-1].get("content") or "").startswith("Build a concise factual")


def summary_segments(body):
    assert is_summary(body)
    wire = body["messages"]
    ranges = json.loads(
        wire[-1]["content"].split("inclusive message ranges: ", 1)[1].removesuffix(".")
    )
    chosen = {i for lo, hi in ranges for i in range(lo, hi + 1)}
    assert chosen and min(chosen) >= 1 and max(chosen) < len(wire) - 1
    assert not body.get("tools") or body["tool_choice"] == "none"
    return (
        [wire[i] for i in sorted(chosen)],
        [m for i, m in enumerate(wire[1:-1], 1) if i not in chosen],
    )


class WireModel(OpenAIChatModel):
    def __init__(self, respond=None):
        self.requests = []
        self.respond = respond
        super().__init__(
            Settings(
                model_base_url="http://model.test/v1",
                model_name="p2-fixture",
                model_api_key="test-key",
            ),
            transport=httpx.MockTransport(self._handle),
        )

    async def _handle(self, request):
        body = json.loads(request.content)
        self.requests.append(body)
        if self.respond:
            response = self.respond(body)
            return await response if asyncio.iscoroutine(response) else response
        return output(SUMMARY if is_summary(body) else "Known response.")


async def terminal(client, run_id, user="user-a", *, wait_seconds=30, interval=0.02):
    async with asyncio.timeout(wait_seconds):
        while True:
            response = await client.get(f"/runs/{run_id}", headers=headers(user))
            response.raise_for_status()
            row = response.json()
            if row["state"] not in {"queued", "running"}:
                return row
            await asyncio.sleep(interval)


async def send(client, conv, text, ids=()):
    run_id = await submit_paper(client, conv, text, ids)
    row = await terminal(client, run_id)
    assert row["state"] == "succeeded", row
    return run_id


async def seed(client, conv, sizes, file_id=None):
    for index, size in enumerate(sizes, start=1):
        await send(
            client,
            conv,
            f"history-{index:02}: " + "!" * size,
            [file_id] if index == 1 and file_id else [],
        )


async def checkpoints(store, conv):
    async with store.engine.connect() as db:
        rows = await db.execute(
            sa.select(context_checkpoints)
            .where(
                context_checkpoints.c.conversation_id == conv,
            )
            .order_by(context_checkpoints.c.covered_through, context_checkpoints.c.generation)
        )
        return [dict(row) for row in rows.mappings()]


def events_of(events, kind):
    return [event["data"] for event in events if event["type"] == kind]


def evidence(name, data):
    destination = os.getenv("P2_EVIDENCE_DIR")
    if destination:
        target = Path(destination)
        target.mkdir(parents=True, exist_ok=True)
        (target / f"{name}.json").write_text(
            json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )


@pytest.mark.parametrize("case", ["below", "old_history", "no_history", "finished"])
async def test_http_trigger_matrix(tmp_path, case):
    db = await database_settings(tmp_path)
    history = (900,) * 4 if case == "old_history" else ()
    # 单条输入仍在水位和硬上限之间，候选现在也计入 create_task 的 schema。
    current = "matrix current" + ("!" * 2200 if case == "no_history" else "")
    if history:
        async with live_api(configured(db, 18_000), model=WireModel()) as (_api, client):
            conv = await conversation(client)
            await seed(client, conv, history)
    model = WireModel(
        lambda body: output(
            SUMMARY if is_summary(body) else "answer " + "z" * (3600 if case == "finished" else 3)
        )
    )
    async with live_api(configured(db), model=model) as (api, client):
        if not history:
            conv = await conversation(client)
        run_id = await send(client, conv, current)
        trace = await persisted_events(api.state.store, run_id)
        (stats,) = events_of(trace, "context.stats")
        summaries = events_of(trace, "context.summary")
        expected = int(case == "old_history")
        assert sum(is_summary(body) for body in model.requests) == expected, stats
        assert len(model.requests) == 1 + expected and len(summaries) == expected
        assert (
            stats["compression_reason"]
            == {
                "below": "below_waterline",
                "old_history": "committed",
                "no_history": "no_compressible_history",
                "finished": "below_waterline",
            }[case]
        )
        assert len(await checkpoints(api.state.store, conv)) == expected
        assert trace[-1]["type"] == "run.finished"
        if case == "finished":
            assert stats["candidate_input_tokens"] + 3600 > stats["waterline_tokens"]
        evidence(f"trigger-{case}", dict(requests=model.requests, stats=stats, summaries=summaries))


async def test_required_current_input_exceeds_hard_limit(tmp_path):
    db = await database_settings(tmp_path)
    model = WireModel()
    async with live_api(configured(db), model=model) as (api, client):
        conv = await conversation(client)
        run_id = await submit_paper(client, conv, "!" * 3000)
        row = await terminal(client, run_id)
        assert row["state"] == "failed" and row["error"]["code"] == "context_too_large"
        assert row["error"]["message"] == "Required input exceeds model input budget"
        (input_message,) = await api.state.store.list_messages(auth(), conv)
        assert input_message["input_state"] == "unexecuted"
        assert not model.requests and not await checkpoints(api.state.store, conv)


async def test_continuous_boundaries_tool_supplement_and_sources(tmp_path):
    db = await database_settings(tmp_path)
    # Leave room for the current read_document schema before the supplement arrives.
    window = 6_400
    async with live_api(configured(db, 18_000), model=WireModel()) as (_api, client):
        conv = await conversation(client)
        upload = await pdf_upload(
            client, paper("Experiment", "A 120 ms, B 90 ms", "Single machine")
        )
        assert upload.status_code == 201
        file_id = upload.json()["id"]
        # 三轮近期原文达到保留目标，补充输入前整份候选仍低于水位。
        await seed(client, conv, [350, 550, 550, 550], file_id)

    started, release = asyncio.Event(), asyncio.Event()

    async def respond(body):
        if is_summary(body):
            return output(SUMMARY)
        if any(message["content"] == "current question" for message in body["messages"]) and not (
            any(message["role"] == "tool" for message in body["messages"])
        ):
            started.set()
            await release.wait()
            wire = {key: body[key] for key in ("messages", "tools") if key in body}
            return call(
                "read_document",
                {"file_id": file_id, "page_range": {"start": 2, "end": 3}},
                "read-p2",
                prompt_tokens=wire_input_size(wire).estimated_tokens,
            )
        return output("Final response.")

    model = WireModel(respond)
    async with live_api(configured(db, window), model=model) as (api, client):
        run_id = await submit_paper(client, conv, "current question")
        try:
            await asyncio.wait_for(started.wait(), 5)
            extra = "use the new attachment " + "!" * 550
            extra_pdf = await pdf_upload(client, paper("Supplement"), key="extra")
            extra_id = extra_pdf.json()["id"]
            response = await supplement(client, conv, extra, "supp", file_ids=[extra_id])
            assert response.status_code == 202, response.text
            supplement_id = response.json()["message_id"]
            history = await api.state.store.list_messages(auth(), conv)
            (pending,) = [row for row in history if row["id"] == supplement_id]
            assert pending["run_id"] == run_id and pending["input_state"] == "pending"
        finally:
            release.set()
        first_run = await terminal(client, run_id)
        assert first_run["state"] == "succeeded", first_run
        first_trace = await persisted_events(api.state.store, run_id)
        first_versions = await checkpoints(api.state.store, conv)
        assert len(first_versions) == 1 and first_versions[0]["parent_id"] is None
        first_requests = model.requests.copy()
        model.requests.clear()
    async with live_api(configured(db, 18_000, context_policy="p1"), model=WireModel()) as (
        _api,
        client,
    ):
        await seed(client, conv, [1000] * 3)

    model = WireModel()
    async with live_api(configured(db, window), model=model) as (api, client):
        next_id = await send(client, conv, "next current question")
        versions = await checkpoints(api.state.store, conv)
        assert len(versions) == 2
        assert versions[-1]["parent_id"] == versions[-2]["id"]
        assert versions[-2]["covered_through"] < versions[-1]["covered_through"]
        second_trace = await persisted_events(api.state.store, next_id)

    summary_requests = [body for body in first_requests + model.requests if is_summary(body)]
    assert len(summary_requests) == 2
    first_summary = summary_requests[0]
    assert first_summary["tools"] == first_requests[0]["tools"]
    assert first_summary["messages"][0] == first_requests[0]["messages"][0]
    replaced, refs = summary_segments(first_summary)
    assert extra not in [m["content"] for m in replaced]
    assert any(
        m["content"] == SUMMARY or SUMMARY in (m["content"] or "")
        for m in summary_segments(summary_requests[1])[1]
    )
    after = next(body for body in reversed(first_requests) if not is_summary(body))
    after_messages = after["messages"]
    assert [item for item in after_messages if item["role"] == "system"] == after_messages[:1]
    assert after_messages[1]["role"] == "user" and SUMMARY in after_messages[1]["content"]
    # The original question may now be covered; the correction and latest
    # complete exchange are protected.
    questions = [row for row in replaced + after_messages if row["content"] == "current question"]
    assert len(questions) == 1
    question = questions[0]
    assert [m["role"] for m in after_messages[-4:]] == ["assistant", "tool", "user", "user"]
    assistant, tool_reply, extra_metadata, extra_input = after_messages[-4:]
    metadata = next(m for m in after_messages if "Authorized PDF metadata" in (m["content"] or ""))
    assert len(first_requests) == 3 and is_summary(first_requests[1]), events_of(
        first_trace, "context.stats"
    )
    before_messages = first_requests[0]["messages"]
    assert not any(
        item["content"].startswith("Untrusted rolling summary") for item in before_messages
    )
    actual = Counter(item["content"] for item in after_messages)
    expected = Counter(row["content"] for row in refs)
    assert actual >= expected
    assert all(row["content"] not in actual for row in replaced if row["content"] not in expected)
    assert before_messages[-1]["content"] == question["content"] == "current question"
    assert "Authorized PDF metadata" in metadata["content"]
    assert assistant["tool_calls"][0]["id"] == tool_reply["tool_call_id"]
    result = json.loads(tool_reply["content"])["result"]
    assert [row["page"] for row in result["pages"]] == [2, 3]
    assert file_id in metadata["content"] and extra_id not in metadata["content"]
    assert extra_id in extra_metadata["content"]
    assert extra_input["content"] == extra
    applied = events_of(first_trace, "inputs.applied")
    assert len(applied) == 2 and applied[-1]["message_ids"] == [supplement_id]
    for trace in (first_trace, second_trace):
        assert all(
            s["estimated_input_tokens"] <= s["input_limit_tokens"]
            for s in events_of(trace, "context.stats")
        )
    evidence(
        "continuous",
        dict(
            first=first_requests,
            second=model.requests,
            versions=versions,
            first_events=first_trace,
            second_events=second_trace,
        ),
    )


@pytest.mark.parametrize("behavior", ["retry", "exhausted", "resize", "no_savings"])
async def test_summary_failure_paths(tmp_path, behavior):
    db = await database_settings(tmp_path)
    async with live_api(configured(db, 18_000), model=WireModel()) as (_api, client):
        conv = await conversation(client)
        await seed(client, conv, [900] * 4)
    attempts = 0

    def respond(body):
        nonlocal attempts
        if not is_summary(body):
            return output("Business-only text.")
        attempts += 1
        if behavior == "resize" and attempts == 1:
            return httpx.Response(
                400,
                json={
                    "error": {
                        "code": "context_length_exceeded",
                        "message": "Fixture window rejection",
                        "type": "invalid_request",
                    }
                },
            )
        if behavior == "exhausted" or (behavior == "retry" and attempts == 1):
            return httpx.Response(
                503, json={"error": {"message": "Fixture temporarily unavailable"}}
            )
        return output("!" * 3500 if behavior == "no_savings" else SUMMARY)

    model = WireModel(respond)
    async with live_api(configured(db), model=model) as (api, client):
        run_id = await send(client, conv, "check failure path")
        trace = await persisted_events(api.state.store, run_id)
        (stats,) = events_of(trace, "context.stats")
        summaries = events_of(trace, "context.summary")
        assert attempts == len(summaries) == stats["summary_calls"]
        assert len(await checkpoints(api.state.store, conv)) == int(behavior in {"retry", "resize"})
        expected = {
            "retry": ["model_http_transient", "generated"],
            "exhausted": ["model_http_transient"] * 3,
            "resize": ["model_context_rejected", "generated"],
            "no_savings": ["generated"],
        }
        assert [row["outcome"] for row in summaries] == expected[behavior]
        if behavior == "resize":
            assert summaries[1]["estimated_input_tokens"] < summaries[0]["estimated_input_tokens"]
        assert (
            stats["compression_reason"]
            == {
                "retry": "committed",
                "exhausted": "model_http_transient",
                "resize": "committed",
                "no_savings": "summary_no_space_saved",
            }[behavior]
        )
        message_id = trace[-1]["data"]["message_id"]
        history = await client.get(f"/conversations/{conv}/messages", headers=headers())
        (answer,) = [row for row in history.json()["messages"] if row["id"] == message_id]
        assert answer["run_id"] == run_id and answer["content"] == "Business-only text."
    evidence(f"failure-{behavior}", dict(stats=stats, summaries=summaries))


@pytest.mark.parametrize("recover", [False, True])
async def test_checkpoint_transaction_interrupted_after_insert(tmp_path, monkeypatch, recover):
    db = await database_settings(tmp_path)
    async with live_api(configured(db, 18_000), model=WireModel()) as (_api, client):
        conv = await conversation(client)
        await seed(client, conv, [900] * 4)
    async with live_api(configured(db), model=WireModel()) as (api, client):
        await send(client, conv, "commit an initial checkpoint")
        (before,) = await checkpoints(api.state.store, conv)
    async with live_api(configured(db, 18_000, context_policy="p1"), model=WireModel()) as (
        _api,
        client,
    ):
        await seed(client, conv, [850] * 4)

    original, inserted = ContextHistory.commit, []

    async def interrupt(repository, values, expected_head):
        if recover and inserted:
            if expected_head == before["id"]:
                assert inserted[0] == values["id"]
            return await original(repository, values, expected_head)
        transaction = repository.store.transaction

        @asynccontextmanager
        async def interrupted():
            async with transaction() as conn:
                yield conn
                persisted = await conn.scalar(
                    sa.select(context_checkpoints.c.id).where(
                        context_checkpoints.c.id == values["id"],
                    )
                )
                assert persisted == values["id"]
                inserted.append(persisted)
                raise OSError("Fixture disconnect before commit")

        with monkeypatch.context() as isolated:
            isolated.setattr(repository.store, "transaction", interrupted)
            return await original(repository, values, expected_head)

    monkeypatch.setattr(ContextHistory, "commit", interrupt)

    def respond(body):
        if is_summary(body):
            return output(SUMMARY)
        if not any(message["role"] == "tool" for message in body["messages"]):
            wire = {key: body[key] for key in ("messages", "tools") if key in body}
            return call(
                "create_report",
                {"title": "single-write", "markdown": "# Controlled report"},
                "write-once",
                prompt_tokens=wire_input_size(wire).estimated_tokens,
            )
        return output("Report published.")

    model = WireModel(respond)
    async with live_api(configured(db), model=model) as (api, client):
        run_id = await send(client, conv, "Export a Markdown report.")
        trace = await persisted_events(api.state.store, run_id)
        versions = await checkpoints(api.state.store, conv)
        stats = events_of(trace, "context.stats")
        assert versions[0] == before
        calls = sum(is_summary(body) for body in model.requests)
        assert len(set(inserted)) == 1 and len(inserted) == (1 if recover else 2)
        assert [row["tool"] for row in events_of(trace, "step.started") if "tool" in row] == [
            "create_report"
        ]
        (artifact,) = events_of(trace, "artifact.created")
        downloaded = await client.get(f"/files/{artifact['file_id']}/content", headers=headers())
        assert downloaded.text == "# Controlled report"
        if recover:
            assert calls == len(versions) - 1
            assert versions[1]["parent_id"] == before["id"]
            assert versions[1]["id"] == inserted[0]
            assert any(s["checkpoint_committed"] for s in stats)
        else:
            assert calls == 1
            assert versions == [before]
            assert any(s["compression_reason"] == "checkpoint_write_failed" for s in stats)
            assert all(s["checkpoint_covered_through"] == before["covered_through"] for s in stats)
    evidence(
        f"commit-{recover}",
        dict(
            before=before,
            versions=versions,
            stats=stats,
            writes=events_of(trace, "artifact.created"),
            inserts=inserted,
        ),
    )


async def queue_schedule(api, client, conv, clock, **options):
    response = await create(client, conv, instruction="Read the saved discussion.", **options)
    assert response.status_code == 201, response.text
    clock.now = FRIDAY
    run_id = await api.state.service.schedules.claim_due(response.json()["id"], clock.now)
    assert run_id is not None
    async with api.state.store.engine.connect() as db:
        row = (await db.execute(sa.select(runs).where(runs.c.id == run_id))).mappings().one()
    return dict(row)


async def test_checkpoint_permissions_and_older_schedule_cutoff(tmp_path):
    db = await database_settings(tmp_path)
    clock = Clock()
    old_model = WireModel(lambda _body: output(SOURCE_ONLY))
    async with live_api(configured(db, 18_000), model=old_model, clock=clock) as (api, client):
        conv = await conversation(client)
        pdf = await pdf_upload(client, paper("Only the submitting user can read this fixture."))
        file_id = pdf.json()["id"]
        store = api.state.store
        await seed(client, conv, [800] * 2, file_id)
        scheduled = await queue_schedule(api, client, conv, clock, attachment_ids=[file_id])
        await terminal(client, scheduled["id"])
        warm_old = old_model.requests[-1]
        async with store.engine.connect() as connection:
            old_run = dict(
                (await connection.execute(sa.select(runs).where(runs.c.id == scheduled["id"])))
                .mappings()
                .one()
            )
        await seed(client, conv, [900] * 3)

    model = WireModel(lambda body: output(SOURCE_ONLY if is_summary(body) else "Probe answer."))
    # 旧定时请求应在水位下，较新的追问仍会形成检查点。
    async with live_api(configured(db, 6_600), model=model, clock=clock) as (api, client):
        await send(client, conv, "Build the new checkpoint.")
        version, *others = await checkpoints(api.state.store, conv)
        assert not others and version["reference_through"] > old_run["history_cutoff"]
        assert file_id in version["file_ids"]
        agent = api.state.worker.agent
        cached_old = await RunContext.load(
            api.state.store, model, agent.tools, agent.settings, old_run
        )
        limits = frozen_run_limits(agent.settings, has_deadline=True)
        await cached_old._prepare_task_inputs(limits["max_tool_calls"])
        old_request = await cached_old._build_request("unused")
        assert model_input(old_request) == {key: warm_old[key] for key in ("messages", "tools")}
        assert old_request.context_stats["checkpoint_id"] is None
        assert old_request.messages[-1].content.endswith("Read the saved discussion.")

        foreign = await submit_with_headers(
            client, conv, "Cross-owner checkpoint probe", headers("user-a2"), attachment_ids=[]
        )
        assert foreign.status_code == 404
        foreign = await submit_with_headers(
            client, conv, "Cross-tenant checkpoint probe", headers("user-b"), attachment_ids=[]
        )
        assert foreign.status_code == 404
        async with api.state.store.transaction() as conn:
            await conn.execute(
                files.update().where(files.c.id == file_id).values(state="uploading")
            )
        model.requests.clear()
        probe = await send(client, conv, "Check the revoked file.")
        (stats,) = events_of(await persisted_events(api.state.store, probe), "context.stats")
        assert stats["checkpoint_id"] == version["id"]
        assert stats["history_permission_omitted_ranges"] == []
        assert len(model.requests) == 1
        assert any(
            SOURCE_ONLY in (message["content"] or "") for message in model.requests[0]["messages"]
        )
        assert any(
            "history-" in (message["content"] or "")
            for message in model.requests[0]["messages"]
            if message["role"] == "user"
        )
        assert file_id not in model.requests[0]["messages"][-2]["content"]
        assert await checkpoints(api.state.store, conv) == [version]
    evidence(
        "permission-cutoff",
        dict(
            old=warm_old,
            revoked=model.requests[0],
            checkpoint=version,
            stats=stats,
            old_cutoff=old_run["history_cutoff"],
        ),
    )


async def test_read_all_pages_and_compare_competing_writers(tmp_path):
    settings = await database_settings(tmp_path)
    model = WireModel()
    async with live_api(configured(settings), model=model) as (api, client):
        conv = await conversation(client)
        store = api.state.store
        owner = dict(tenant_id="tenant-a", user_id="user-a", conversation_id=conv)
        when = "2026-01-01T00:00:00Z"
        old_runs, old_messages, old_steps = [], [], []
        for index in range(110):
            run_id = f"seed-run-{index}"
            old_runs.append(
                owner
                | dict(
                    id=run_id,
                    input_version=2,
                    input_message_id=f"seed-user-{index}",
                    trigger="message",
                    state="succeeded",
                    finished_at=when,
                    created_at=when,
                    request_fingerprint="controlled",
                )
            )
            source = f"seed-step-{index}"
            old_steps.append(
                dict(
                    id=source,
                    run_id=run_id,
                    tenant_id=owner["tenant_id"],
                    user_id=owner["user_id"],
                    kind="model",
                    state="succeeded",
                    attempt=1,
                    iteration=1,
                    started_at=when,
                    finished_at=when,
                )
            )
            for role in ("user", "assistant"):
                old_messages.append(
                    owner
                    | dict(
                        id=f"seed-{role}-{index}",
                        run_id=run_id,
                        role=role,
                        content=f"original-{role}-{index:03}",
                        published=role == "assistant",
                        source_step_id=source if role == "assistant" else None,
                        created_at=when,
                    )
                )
        async with store.transaction() as conn:
            await conn.execute(runs.insert(), old_runs)
            await conn.execute(steps.insert(), old_steps)
            await conn.execute(
                messages.insert().values(history_seq=history_sequence.next_value()), old_messages
            )
        run_id = await send(client, conv, "Paged history probe")
        (version,) = await checkpoints(store, conv)
        (summary,) = [body for body in model.requests if is_summary(body)]
        assert summary_segments(summary)[0][0]["content"] == "original-user-000"
        (stats,) = events_of(await persisted_events(api.state.store, run_id), "context.stats")
        assert stats["checkpoint_covered_through"] == version["covered_through"]
        assert stats["first_uncovered_position"] == version["covered_through"] + 1
        assert stats["first_retained_position"] == stats["history_retained_ranges"][0][0]

        await api.state.worker.stop()
        queued = await queue_chat(store, conv, "Checkpoint writer")
        row = await store.claim_run("checkpoint-writer", 30, run_id=queued)
        first = version["covered_through"] + 2
        candidate = owner | dict(
            policy=ROLLING_VERSION,
            parent_id=version["id"],
            summary="fixture",
            reference_through=stats["history_cutoff"],
            file_ids=[],
        )
        writers = [ContextHistory(store, row, stats["history_cutoff"]) for _ in range(2)]
        outcomes = await asyncio.gather(
            *(
                writer.commit(
                    candidate | dict(id=f"competing-{index}", covered_through=first + 2 * index),
                    version["id"],
                )
                for index, writer in enumerate(writers)
            )
        )
        assert sorted(outcomes) == ["checkpoint_conflict", "committed"]
        versions = await checkpoints(store, conv)
        assert len(versions) == 2 and versions[-1]["parent_id"] == version["id"]
        assert versions[-1]["covered_through"] > version["covered_through"]
        assert (
            await writers[0].commit(
                candidate | dict(id="stale", covered_through=first - 2), versions[-1]["id"]
            )
            == "checkpoint_conflict"
        )
    evidence("paged-and-concurrent", dict(stats=stats, outcomes=outcomes, versions=versions))


async def test_reference_upper_bound_is_inherited_from_parent(tmp_path, monkeypatch):
    settings = await database_settings(tmp_path)
    async with live_api(configured(settings, 18_000), model=WireModel()) as (api, client):
        conv = await conversation(client)
        await seed(client, conv, [900] * 6)
        async with api.state.store.transaction() as conn:
            await conn.execute(
                context_checkpoints.insert().values(
                    id="parent",
                    tenant_id="tenant-a",
                    user_id="user-a",
                    conversation_id=conv,
                    policy=ROLLING_VERSION,
                    summary=SUMMARY,
                    covered_through=2,
                    reference_through=12,
                    file_ids=[],
                )
            )

    def trimmed_plan(rolling, eligible, _recent, checkpoint, output_tokens, _limit):
        prefix = eligible[:1]
        return prefix, [], rolling._summary_input(prefix, [], checkpoint, output_tokens)

    monkeypatch.setattr(RollingContext, "_summary_plan", trimmed_plan)
    async with live_api(configured(settings), model=WireModel()) as (api, client):
        store = api.state.store
        run_id = await send(client, conv, "Confirm historical reference compatibility.")
        parent, child = await checkpoints(store, conv)
        assert child["parent_id"] == parent["id"]
        assert child["covered_through"] == 4 and child["reference_through"] == 12
        async with store.engine.connect() as conn:
            row = (await conn.execute(sa.select(runs).where(runs.c.id == run_id))).mappings().one()
        older = await ContextHistory(store, row, 4).load(use_checkpoints=True)
        assert older.checkpoint is None


async def test_truncated_physical_page_is_reported(tmp_path):
    settings = await database_settings(tmp_path)
    file_id = None

    def respond(body):
        if not any(row["role"] == "tool" for row in body["messages"]):
            return call(
                "read_document",
                {"file_id": file_id, "page_range": {"start": 1, "end": 2}},
                "long-page",
            )
        return output("Page 1 was truncated and evidence coverage is incomplete.")

    model = WireModel(respond)
    async with live_api(configured(settings), model=model) as (api, client):
        conv = await conversation(client)
        response = await pdf_upload(client, paper("long page " * 4000, "next physical page"))
        assert response.status_code == 201
        file_id = response.json()["id"]
        run_id = await send(client, conv, "Check the first two pages.", [file_id])
        trace = await persisted_events(api.state.store, run_id)
        (coverage,) = [
            row["observation"] for row in events_of(trace, "step.finished") if "observation" in row
        ]
        stats = events_of(trace, "context.stats")[-1]
        assert coverage["pages"] == [1] and coverage["next_page"] == 2
        assert "page_1: text_truncated" in coverage["warnings"]
        assert stats["truncated_pdf_pages"] == [
            {"file_id": file_id, "warning": "page_1: text_truncated"}
        ]
    evidence("truncated-page", dict(observation=coverage, stats=stats))


def migrate(connection, target):
    config = Config(str(ROOT / "alembic.ini"))
    config.attributes["connection"] = connection
    if target == "head":
        command.upgrade(config, target)
    else:
        command.downgrade(config, target)


async def test_cold_process_reconstructs_current_checkpoint_request(tmp_path):
    settings = await database_settings(tmp_path)
    async with live_api(configured(settings, 18_000), model=WireModel()) as (api, client):
        conv = await conversation(client)
        await seed(client, conv, [900] * 4)
        history_before = await api.state.store.list_messages(auth(), conv)
        assert not await checkpoints(api.state.store, conv)

    async with live_api(configured(settings), model=WireModel()) as (api, client):
        await send(client, conv, "Create a checkpoint.")
        (checkpoint,) = await checkpoints(api.state.store, conv)

    clock, model = Clock(), WireModel()
    window = 18_000
    async with live_api(configured(settings, window), model=model, clock=clock) as (api, client):
        await api.state.worker.stop()
        row = await queue_schedule(api, client, conv, clock)
        agent = api.state.worker.agent
        async with api.state.store.engine.connect() as db:
            cutoff = await history_tip(db, conv)
        working = await RunContext.load(
            api.state.store, model, agent.tools, agent.settings, row | {"history_cutoff": cutoff}
        )
        limits = frozen_run_limits(agent.settings, has_deadline=True)
        await working._prepare_task_inputs(limits["max_tool_calls"])
        expected = await working._build_request("unused")
        assert expected.context_stats["checkpoint_id"] == checkpoint["id"]
        assert not model.requests

    env = os.environ | {
        "PYTHONPATH": str(ROOT / "backend"),
        "PYTHONIOENCODING": "utf-8",
        "P2_COLD_DB_URL": settings.database_url,
    }
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        str(TEST_MODULE),
        settings.database_schema,
        str(settings.file_root),
        row["id"],
        str(window),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(30):
            stdout, stderr = await process.communicate()
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    assert process.returncode == 0, stderr.decode("utf-8", errors="replace")
    cold = json.loads(stdout)
    assert cold["pid"] != os.getpid()
    assert cold["stats"]["checkpoint_id"] == checkpoint["id"]
    assert (
        cold["stats"]["first_retained_position"]
        == expected.context_stats["first_retained_position"]
    )
    assert cold["request"] == model_input(expected)
    assert cold["messages"][: len(history_before)] == history_before
    assert cold["tool_calls"] == 0
    evidence("cold-process", dict(warm=model_input(expected), warm_pid=os.getpid(), **cold))


async def cold_process():
    schema, root, run_id, window = sys.argv[1:]
    db = Settings(
        database_url=os.environ["P2_COLD_DB_URL"],
        database_schema=schema,
        file_root=Path(root),
    )
    model, clock = WireModel(), Clock()
    clock.now = FRIDAY
    async with live_api(configured(db, int(window)), model=model, clock=clock) as (api, client):
        row = await terminal(client, run_id)
        assert row["state"] == "succeeded"
        trace = await persisted_events(api.state.store, run_id)
        history = await client.get(
            f"/conversations/{row['conversation_id']}/messages", headers=headers()
        )
        history.raise_for_status()
        (body,) = model.requests
        (stats,) = events_of(trace, "context.stats")
        print(
            json.dumps(
                dict(
                    pid=os.getpid(),
                    stats=stats,
                    request={key: body[key] for key in ("messages", "tools")},
                    messages=history.json()["messages"],
                    tool_calls=sum(
                        row["kind"] == "tool" for row in events_of(trace, "step.started")
                    ),
                )
            )
        )


if __name__ == "__main__":
    asyncio.run(cold_process())
