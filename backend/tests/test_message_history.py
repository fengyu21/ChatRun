import json
import secrets

import httpx
import pytest
import sqlalchemy as sa
from app.agent.context import REVOKED_DOCUMENT
from app.agent.context_budget import history_message
from app.agent.model_wire import model_input
from app.agent.tools import ToolDefinition
from app.contracts import ModelRequest, StrictModel, failure
from app.db.schema import authorization_audit, messages
from conftest import (
    chat_chunk,
    conversation,
    database_settings,
    headers,
    persisted_events,
    sse_response,
)
from test_context_compaction import (
    WireModel,
    call,
    configured,
    events_of,
    evidence,
    is_summary,
    output,
    send,
    summary_segments,
)
from test_file_upload_http import live_api, paper, pdf_upload


class Sample(StrictModel):
    key: str


class Finding(StrictModel):
    value: int


def declaration():
    return sse_response(
        [
            chat_chunk(
                {
                    "tool_calls": [
                        dict(
                            index=index,
                            id=call_id,
                            type="function",
                            function=dict(name="lookup", arguments=json.dumps({"key": key})),
                        )
                        for index, (call_id, key) in enumerate(
                            [("left", "sample"), ("right", "missing")]
                        )
                    ]
                }
            ),
            chat_chunk(finish="tool_calls"),
        ]
    )


@pytest.mark.parametrize("policy", ["full", "rolling"])
async def test_native_two_turn_tool_evidence(tmp_path, policy):
    token = 10**14 + secrets.randbelow(10**14)
    calls = []

    async def lookup(sample, context):
        calls.append(sample.key)
        if sample.key == "missing":
            raise failure("tool_error", "fixture_missing", "No match", "runtime", tool_result=True)
        return Finding(value=token)

    def respond(body):
        assert not is_summary(body)
        sequence = body["messages"]
        if sequence[-1]["content"] == "Look up both.":
            return declaration()
        if sequence[-1]["role"] == "tool":
            return output("Done.")
        assert sequence[-1]["content"] == "What happened?"
        # The assistant can only derive the answer from the two outbound receipts.
        first, second = [json.loads(item["content"]) for item in sequence if item["role"] == "tool"]
        return output(str(first["result"]["value"]) + " / " + second["result"]["error"]["code"])

    model = WireModel(respond)
    settings = await database_settings(tmp_path)
    options = {} if policy == "rolling" else {"context_policy": "full"}
    settings = configured(settings, 24000, **options)
    assert settings.context_policy == policy
    async with live_api(settings, model=model) as (api, client):
        api.state.worker.agent.tools.register(
            ToolDefinition("lookup", "Test fixture", Sample, Finding, lookup, read_only=True)
        )
        room = await conversation(client)
        await send(client, room, "Look up both.")
        run = await send(client, room, "What happened?")
        store = api.state.store
        (stats,) = events_of(await persisted_events(store, run), "context.stats")
        assert stats["summary_calls"] == 0 and stats["tool_results"] == 2
        async with store.engine.connect() as db:
            answer = await db.scalar(
                sa.select(messages.c.content).where(messages.c.run_id == run, messages.c.published)
            )
        assert answer == f"{token} / fixture_missing"
        assert calls == ["sample", "missing"]
        initial, before, after = model.requests
        assert str(token) not in json.dumps(initial)
        assert json.dumps(after).count(str(token)) == 1
        system, user, declaration_row, result1, result2, confirmation, question = after["messages"]
        assert system["role"] == "system"
        assert user == {"role": "user", "content": "Look up both."}
        assert confirmation == {"role": "assistant", "content": "Done."}
        assert question == {"role": "user", "content": "What happened?"}
        assert declaration_row["role"] == "assistant" and declaration_row["content"] is None
        assert [user, declaration_row] == before["messages"][-4:-2]
        assert [json.loads(r["content"]) for r in (result1, result2)] == [
            json.loads(r["content"]) for r in before["messages"][-2:]
        ]
        for request, receipt, call_id, key in zip(
            declaration_row["tool_calls"],
            [result1, result2],
            ["left", "right"],
            ["sample", "missing"],
            strict=True,
        ):
            result = json.loads(receipt["content"])
            assert receipt["role"] == "tool"
            assert request["id"] == receipt["tool_call_id"] == result["tool_call_id"] == call_id
            assert request["function"]["name"] == result["name"] == "lookup"
            assert json.loads(request["function"]["arguments"]) == {"key": key}
        evidence("r21-" + policy, {"before": before["messages"], "after": after["messages"]})


def test_runtime_reference_and_invalid_arguments_projection():
    status = history_message(dict(role="runtime", content="x" * 2000))
    declaration_row = history_message(
        dict(
            role="assistant",
            content="",
            tool_calls=[
                {"id": "raw", "name": "sample", "invalid_arguments": "[broken", "arguments": {}}
            ],
        )
    )
    payload = model_input(ModelRequest(messages=[status, declaration_row]))
    _, note, calls = payload["messages"]
    assert note["role"] == "user" and len(note["content"]) < 600
    assert calls["tool_calls"][0]["function"]["arguments"] == "[broken"


async def share_pdf(client, key):
    owner = headers("user-a2")
    upload = await pdf_upload(
        client, paper("private-" + key), key=key, user="user-a2", name=key + ".pdf"
    )
    assert upload.status_code == 201
    file_id = upload.json()["id"]
    response = await client.put(
        f"/files/{file_id}/grants",
        headers=owner,
        json={"kind": "member", "recipient_user_id": "user-a"},
    )
    assert response.status_code == 204
    return file_id


async def revoke(client, file_id):
    response = await client.delete(f"/files/{file_id}/grants", headers=headers("user-a2"))
    assert response.status_code == 204


async def redactions(store, run):
    async with store.engine.connect() as db:
        rows = await db.execute(
            sa.select(authorization_audit).where(
                authorization_audit.c.run_id == run,
                authorization_audit.c.action == "context_redacted",
            )
        )
        return list(rows.mappings())


async def test_same_call_id_across_runs_and_send_retry(tmp_path):
    files = {}
    retry = False

    async def respond(body):
        nonlocal retry
        latest = body["messages"][-1]["content"]
        if latest in files:
            return call("read_document", {"file_id": files[latest]}, "same")
        if latest == "Retry" and not retry:
            retry = True
            await revoke(client, files["two"])
            return httpx.Response(
                429, headers={"Retry-After": "0.01"}, json={"error": {"message": "retry"}}
            )
        return output("Confirmed.")

    model = WireModel(respond)
    async with live_api(configured(await database_settings(tmp_path), 24000), model=model) as (
        api,
        client,
    ):
        room = await conversation(client)
        for key in ("one", "two"):
            files[key] = await share_pdf(client, key)
            await send(client, room, key, [files[key]])
        await revoke(client, files["one"])
        run = await send(client, room, "Retry")
        first, second = model.requests[-2:]
        for index, body in enumerate((first, second), start=1):
            receipts = [json.loads(m["content"]) for m in body["messages"] if m["role"] == "tool"]
            assert [m["tool_call_id"] for m in receipts] == ["same", "same"]
            assert [m["result"]["file_id"] for m in receipts] == list(files.values())
            assert str(body).count(REVOKED_DOCUMENT) == index
            assert "private-one" not in str(body) and "one.pdf" not in str(body)
            assert ("private-two" in str(body)) == (index == 1)
            assert ("two.pdf" in str(body)) == (index == 1)

        store = api.state.store
        async with store.engine.connect() as db:
            rows = (
                (
                    await db.execute(
                        sa.select(messages).where(
                            messages.c.conversation_id == room, messages.c.role == "tool"
                        )
                    )
                )
                .mappings()
                .all()
            )
        originals = {r["tool_result"]["result"]["file_id"]: r for r in rows}
        assert len(originals) == 2 and all("private-" in str(r["tool_result"]) for r in rows)
        audit = await redactions(store, run)
        assert sorted(a["attempt"] for a in audit) == [1, 2, 2]
        assert len({a["step_id"] for a in audit}) == 1
        assert {a["source_message_id"] for a in audit} == {r["id"] for r in rows}
        for event in audit:
            row = originals[event["resource_id"]]
            assert (event["source_message_id"], event["change_id"]) == (
                row["id"],
                row["source_step_id"],
            )
            assert event["step_id"] != row["source_step_id"]


@pytest.mark.parametrize("window", [6000, 6700])
async def test_summary_retry_rechecks_both_replaced_and_recent_records(tmp_path, window):
    settings = await database_settings(tmp_path)
    files = {}

    def source(body):
        latest = body["messages"][-1]["content"].split("!")[0]
        if latest in files:
            return call("read_document", {"file_id": files[latest]}, "same")
        return output("Recorded.")

    async with live_api(configured(settings, 24000), model=WireModel(source)) as (_, client):
        room = await conversation(client)
        for key in ("old", "recent"):
            files[key] = await share_pdf(client, key)
            await send(client, room, key + "!" * 1350, [files[key]])

    summaries = []

    async def respond(body):
        if not is_summary(body):
            return output("Finished.")
        summaries.append(summary_segments(body))
        if len(summaries) == 1:
            for fid in files.values():
                await revoke(client, fid)
            return httpx.Response(
                429, headers={"Retry-After": "0.01"}, json={"error": {"message": "retry"}}
            )
        return output("Earlier conversation recorded.")

    model = WireModel(respond)
    async with live_api(configured(settings, window), model=model) as (api, client):
        run = await send(client, room, "Continue.")
        before, after = summaries
        assert "private-old" in str(before[0])
        trimmed = window == 6000
        assert ("private-recent" in str(before[1])) == (not trimmed)
        if trimmed:
            assert not any(row["role"] == "tool" for row in after[1])
        for block in after[:1] if trimmed else after:
            assert REVOKED_DOCUMENT in str(block) and "private-" not in str(block)
            declaration = next(row for row in block if row.get("tool_calls"))
            receipt = next(row for row in block if row["role"] == "tool")
            assert declaration["tool_calls"][0]["id"] == receipt["tool_call_id"] == "same"
            assert any(row["content"] == "Recorded." for row in block)
        assert "private-" not in str(model.requests[-1])
        store = api.state.store
        events = await persisted_events(store, run)
        (summary_audit,) = [e for e in events if e["type"] == "context.summary_redacted"]
        rows = [r for r in await redactions(store, run) if r["event_seq"] == summary_audit["seq"]]
        assert len(rows) == len({r["source_message_id"] for r in rows}) == (1 if trimmed else 2)
        assert all(r["attempt"] == 2 and r["step_id"] == summary_audit["step_id"] for r in rows)
