"""R2.1 public message identity and page boundaries against isolated PostgreSQL."""

import asyncio

import pytest
import sqlalchemy as sa
from app.contracts import ModelResponse, ToolCall
from app.db.schema import messages, steps
from conftest import (
    StubModel,
    conversation,
    headers,
    persisted_events,
    running_app,
    submit,
    wait_run,
)


@pytest.mark.parametrize("ending", ["success", "cancel", "no_text"])
async def test_reply_anchor_and_private_parts(tmp_path, ending):
    entered, release = asyncio.Event(), asyncio.Event()
    first = "" if ending == "no_text" else "Looking up. "

    class Model(StubModel):
        async def complete(self, request):
            if not request.tool_results:
                return ModelResponse(
                    text=first,
                    tool_calls=[
                        ToolCall(
                            id="private-call",
                            name="web_search",
                            arguments={"query": "secret-value"},
                        )
                    ],
                )
            entered.set()
            await release.wait()
            return ModelResponse(text="Found.")

    async with running_app(tmp_path, model=Model()) as (api, client):
        store = api.state.store
        cid = await conversation(client)
        receipt = (await submit(client, cid, "question")).json()
        rid = receipt["run_id"]
        path = f"/conversations/{cid}/messages"
        await asyncio.wait_for(entered.wait(), 5)
        before = (await client.get(path, headers=headers())).json()["messages"]
        assert [row["id"] for row in before] == [receipt["message_id"]]
        if ending == "success":
            release.set()
        else:
            assert (await client.post(f"/runs/{rid}/cancel", headers=headers())).status_code == 202
        run = await wait_run(client, rid)
        assert run["state"] == ("succeeded" if ending == "success" else "cancelled")
        page = (await client.get(path, params={"limit": 1}, headers=headers())).json()
        assert page["messages"][0]["id"] == receipt["message_id"]
        response = await client.get(
            path, params={"after": receipt["message_id"], "limit": 1}, headers=headers()
        )
        assert "secret-value" not in response.text and "private-call" not in response.text
        assert response.json()["next_after"] is None
        status = (await client.get(f"/conversations/{cid}/status", headers=headers())).json()
        terminal = [e for e in await persisted_events(store, rid) if e["type"] == "run.finished"]
        assert len(terminal) == 1
        async with store.engine.connect() as db:
            rows = (
                (
                    await db.execute(
                        sa.select(messages)
                        .where(messages.c.run_id == rid)
                        .order_by(messages.c.history_seq)
                    )
                )
                .mappings()
                .all()
            )
            tool = (
                (
                    await db.execute(
                        sa.select(steps).where(steps.c.run_id == rid, steps.c.kind == "tool")
                    )
                )
                .mappings()
                .one()
            )
        assert rows[1]["content"] == first and rows[1]["tool_calls"][0]["id"] == "private-call"
        assert rows[2]["role"] == "tool" and rows[2]["source_step_id"] == tool["id"]
        assert [row["role"] for row in rows] == [
            "user",
            "assistant",
            "tool",
            "assistant" if ending == "success" else "runtime",
        ]
        anchors = [row for row in rows if row["published"]]
        if not first:
            assert not anchors and not response.json()["messages"] and page["next_after"] is None
            assert (
                status["latest_message_id"] is None
                and terminal[0]["data"].get("message_id") is None
            )
            return
        assert page["next_after"] == receipt["message_id"]
        (reply,) = response.json()["messages"]
        (anchor,) = anchors
        assert reply["published"] and reply["interrupted"] == (ending == "cancel")
        assert (
            reply["id"]
            == anchor["id"]
            == status["latest_message_id"]
            == terminal[0]["data"]["message_id"]
        )
        assert anchor["content"] == ("Found." if ending == "success" else first)
        expected = [
            dict(type="text", message_id=rows[1]["id"], content=first),
            dict(type="tool", message_id=rows[2]["id"], step_id=tool["id"], name="web_search"),
        ]
        if ending == "success":
            expected.append(dict(type="text", message_id=anchor["id"], content="Found."))
        assert reply["parts"] == expected
        assert reply["content"] == first + ("Found." if ending == "success" else "")
