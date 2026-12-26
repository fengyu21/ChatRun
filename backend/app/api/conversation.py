from typing import Annotated

from fastapi import Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import Field

from app.api.auth import login_tokens, set_login_cookie
from app.contracts import FileId, StrictModel
from app.streaming.conversation_events import conversation_stream


class ConversationRequest(StrictModel):
    pass


class MessageSubmission(StrictModel):
    message: str = Field(min_length=1, max_length=4000)
    attachment_ids: list[FileId] = Field(default_factory=list, max_length=12)


SendKey = Annotated[str, Field(min_length=1, max_length=200)]


class MessageResolution(StrictModel):
    keys: list[SendKey] = Field(min_length=1, max_length=50)


def register_conversation_routes(api, Auth, settings):
    async def renew_after_submit(auth, request, response):
        digest = auth.login_digest
        if digest is not None and await api.state.accounts.renew(auth) is not None:
            set_login_cookie(response, digest, login_tokens(request.cookies)[digest], settings)

    @api.post("/conversations", status_code=201)
    async def create_conversation(body: ConversationRequest, auth: Auth):
        created = await api.state.store.create_conversation(auth)
        created.update(chat_protocol=2, conversation_stream=True, conversation_stream_version=2)
        return created

    @api.get("/conversations")
    async def list_conversations(auth: Auth):
        return {"conversations": await api.state.store.list_conversations(auth)}

    @api.get("/conversations/{conversation_id}")
    async def get_conversation(conversation_id: str, auth: Auth):
        result = await api.state.store.get_conversation(auth, conversation_id)
        linked = await api.state.service.tasks.conversation_tasks(auth, conversation_id)
        if linked:
            result["tasks"] = linked
        result.update(chat_protocol=2, conversation_stream=True, conversation_stream_version=2)
        return result

    @api.delete("/conversations/{conversation_id}", status_code=204, response_class=Response)
    async def delete_conversation(conversation_id: str, auth: Auth):
        await api.state.store.delete_conversation(auth, conversation_id)
        return Response(status_code=204)

    @api.get("/conversations/{conversation_id}/messages")
    async def get_messages(
        conversation_id: str,
        auth: Auth,
        limit: Annotated[int | None, Query(ge=1, le=200)] = None,
        after: Annotated[str | None, Query(min_length=1, max_length=100)] = None,
    ):
        if limit is None and after is None:
            return {"messages": await api.state.store.list_messages(auth, conversation_id)}
        size = limit or 100
        rows = await api.state.store.list_messages(
            auth, conversation_id, limit=size + 1, after=after
        )
        return {
            "messages": rows[:size],
            "next_after": rows[size - 1]["id"] if len(rows) > size else None,
        }

    @api.post("/conversations/{conversation_id}/messages", status_code=202)
    async def submit_message(
        conversation_id: str,
        body: MessageSubmission,
        auth: Auth,
        request: Request,
        response: Response,
        key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)],
    ):
        if not body.message.strip() or not key.strip():
            raise HTTPException(status_code=422, detail="Message and key must not be blank")
        result = await api.state.store.submit_message(
            auth,
            conversation_id,
            body.message,
            key,
            body.attachment_ids,
        )
        await renew_after_submit(auth, request, response)
        return result

    @api.post("/conversations/{conversation_id}/messages/resolve")
    async def resolve_messages(conversation_id: str, body: MessageResolution, auth: Auth):
        if any(not key.strip() for key in body.keys):
            raise HTTPException(status_code=422, detail="Keys must not be blank")
        return {
            "receipts": await api.state.store.resolve_messages(
                auth,
                conversation_id,
                list(dict.fromkeys(body.keys)),
            )
        }

    @api.get("/conversations/{conversation_id}/status")
    async def conversation_status(conversation_id: str, auth: Auth):
        return await api.state.store.conversation_status(auth, conversation_id)

    @api.get("/conversations/{conversation_id}/stream")
    async def stream_conversation(
        conversation_id: str,
        auth: Auth,
        stream_version: str | None = None,
        degraded_run: Annotated[str | None, Query(max_length=128)] = None,
    ):
        store = api.state.store
        await store.get_conversation(auth, conversation_id)
        if stream_version != "2":
            return JSONResponse(
                {
                    "code": "stream_version_unsupported",
                    "detail": "Refresh to update the chat client.",
                },
                status_code=404,
                headers={"Cache-Control": "private, no-store"},
            )
        return StreamingResponse(
            conversation_stream(
                store,
                auth,
                conversation_id,
                None,
                settings,
                api.state.conversation_access,
                api.state.degraded_polls,
                degraded_run,
            ),
            media_type="text/event-stream",
            headers={"Cache-Control": "private, no-store", "X-Accel-Buffering": "no"},
        )
