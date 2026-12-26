import json

import httpx
from app.agent.model import OpenAIChatModel
from app.config import Settings
from conftest import chat_chunk, conversation, running_app, sse_response, wait_run
from test_chat_history import inspect_message, send
from test_file_upload_http import paper, pdf_upload


async def test_fragmented_batch_of_five_and_thirteen_pdf_pages_without_fixed_counts(tmp_path):
    outgoing = []
    file_id = None

    def respond(request):
        body = json.loads(request.content)
        outgoing.append(body)
        assert all(
            "Tool calls remaining" not in (item.get("content") or "") for item in body["messages"]
        )
        received = [
            json.loads(item["content"]) for item in body["messages"] if item["role"] == "tool"
        ]
        assert [item["result"]["pages"][0]["page"] for item in received] == list(
            range(1, len(received) + 1)
        )
        if len(received) == 13:
            return sse_response(
                [chat_chunk({"content": "Read all thirteen pages."}), chat_chunk(finish="stop")]
            )
        pages = range(1, 6) if not received else [len(received) + 1]
        starts, endings = [], []
        for index, page in enumerate(pages):
            args = json.dumps(dict(file_id=file_id, page_range=dict(start=page, end=page)))
            split = len(args) // 2
            starts.append(
                dict(
                    index=index,
                    id=f"page-{page}",
                    type="function",
                    function=dict(name="read_document", arguments=args[:split]),
                )
            )
            endings.append(dict(index=index, function=dict(arguments=args[split:])))
        return sse_response(
            [
                chat_chunk({"tool_calls": starts}),
                chat_chunk({"tool_calls": list(reversed(endings))}),
                chat_chunk(finish="tool_calls"),
            ]
        )

    settings = Settings(
        model_base_url="http://model.test/v1", model_name="fixture", model_api_key="test"
    )
    model = OpenAIChatModel(settings, transport=httpx.MockTransport(respond))
    try:
        async with running_app(tmp_path, model=model) as (api, client):
            upload = await pdf_upload(client, paper(*(f"Synthetic page {i}" for i in range(1, 14))))
            assert upload.status_code == 201, upload.text
            file_id = upload.json()["id"]
            room = await conversation(client)
            accepted = await send(client, room, "Read the pages", "read", attachments=[file_id])
            assert accepted.status_code == 202, accepted.text
            mid = accepted.json()["message_id"]
            rid = (await inspect_message(api.state.store, mid))["run_id"]
            run = await wait_run(client, rid)
            assert run["state"] == "succeeded", run
            assert len(outgoing) == 10
            rows = await api.state.store.list_steps(rid)
            assert [step["tool_call_id"] for step in rows if step["kind"] == "tool"] == [
                f"page-{i}" for i in range(1, 14)
            ]
    finally:
        await model.close()
