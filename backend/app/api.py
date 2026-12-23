import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Annotated

import sqlalchemy as sa
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from pydantic import Field

from app.accounts import Accounts
from app.agent.clients import ModelClient
from app.agent.tools import ToolRegistry
from app.agent.web_search import WebSearchClient
from app.auth import AuthContext, AuthenticationAdapter, AuthenticationError, TenantChanged
from app.auth_api import (
    EXPECTED_TENANT,
    EXPECTED_USER,
    WRITE_METHODS,
    BrowserOrigin,
    login_tokens,
    register_auth_routes,
    set_login_cookie,
)
from app.config import Settings
from app.contracts import FileId, StrictModel
from app.conversation_access import conversation_access
from app.conversation_events import DegradedPolls, conversation_stream
from app.db.authorization_audit import AuditUnavailable, request_audit_id
from app.db.run_trace import run_trace
from app.db.store import (
    AttachmentUnavailable,
    ConversationHasActiveRuns,
    IdempotencyConflict,
    ResourceNotFound,
    Store,
)
from app.events import event_stream
from app.redis_streams import open_redis_streams
from app.schedules import SchedulePatch, ScheduleRequest, utc_now
from app.service import RunService
from app.task_api import register_task_routes
from app.teams import register_team_routes
from app.workspace.io import FileError
from app.workspace.sharing import register_file_sharing_routes
from app.workspace.storage import open_workspace
from app.workspace.upload import upload_pdf


class WorkspaceDownload(Response):
    """Keep the verified private copy alive until range delivery finishes or is cancelled."""

    def __init__(self, workspace, row, options):
        super().__init__()
        self.workspace, self.row, self.options = workspace, row, options

    async def __call__(self, scope, receive, send):
        async with self.workspace.pdf.local_copy(self.row) as path:
            response = FileResponse(path, **self.options)
            response.headers["etag"] = (
                '"' + (self.row["sha256"] or self.row["artifact_sha256"]) + '"'
            )
            extensions = dict(scope.get("extensions", {}))
            extensions.pop("http.response.pathsend", None)
            await response(scope | {"extensions": extensions}, receive, send)


class ConversationRequest(StrictModel):
    pass


class MessageSubmission(StrictModel):
    message: str = Field(min_length=1, max_length=4000)
    attachment_ids: list[FileId] = Field(default_factory=list, max_length=12)


SendKey = Annotated[str, Field(min_length=1, max_length=200)]


class MessageResolution(StrictModel):
    keys: list[SendKey] = Field(min_length=1, max_length=50)


def create_app(
    settings: Settings | None = None,
    *,
    model: ModelClient | None = None,
    search: WebSearchClient | None = None,
    identity: AuthenticationAdapter | None = None,
    tools: ToolRegistry | None = None,
    clock=utc_now,
    embedded_worker=False,
    objects=None,
) -> FastAPI:
    settings = settings if settings is not None else Settings.from_env()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        store = Store(
            settings.database_url,
            settings.database_schema,
            execution_settings=settings,
        )
        service = RunService(store, settings, clock=clock)
        accounts = Accounts(store, settings)
        try:
            await store.check_schema()
            application.state.store, application.state.service = store, service
            application.state.accounts = accounts
            async with AsyncExitStack() as stack:
                store.workspace = await stack.enter_async_context(
                    open_workspace(store, settings, objects)
                )
                access = await stack.enter_async_context(conversation_access(store, settings))
                application.state.conversation_access = access
                application.state.degraded_polls = DegradedPolls()
                store.streams = await stack.enter_async_context(
                    open_redis_streams(settings, listen=True, on_reconnect=access.recheck)
                )
                await accounts.start()
                if settings.enable_scheduler:
                    stack.push_async_callback(service.stop)
                    await service.start()
                if embedded_worker:
                    # 集成测试共享 Store，以便注入受控的模型和数据库故障。
                    from app.worker import running_worker

                    application.state.worker = await stack.enter_async_context(
                        running_worker(store, settings, model=model, search=search, tools=tools)
                    )
                yield
        finally:
            await store.close()

    api = FastAPI(title="ChatRun API", version="0.2.0", lifespan=lifespan)
    api.add_middleware(BrowserOrigin, origins=settings.auth_origins)
    api.state.settings = settings

    async def authenticate(request: Request):
        demo_user = request.headers.get("X-Demo-User") if identity is not None else None
        if demo_user is not None:
            return await api.state.store.resolve_auth(identity.authenticate(demo_user))
        auth, _ = await api.state.accounts.resolve(login_tokens(request.cookies))
        expected_user = request.headers.get(EXPECTED_USER)
        expected_tenant = request.headers.get(EXPECTED_TENANT)
        if (
            (expected_tenant is not None or request.method in WRITE_METHODS)
            and expected_tenant != auth.tenant_id
        ) or (expected_user is not None and expected_user != auth.user_id):
            raise TenantChanged()
        return auth

    Auth = Annotated[AuthContext, Depends(authenticate)]
    register_auth_routes(api, settings)
    register_task_routes(api, Auth)
    register_team_routes(api, Auth)
    register_file_sharing_routes(api, Auth)

    @api.exception_handler(AuthenticationError)
    async def unauthenticated(_request: Request, _exc: AuthenticationError):
        return JSONResponse(
            status_code=401, content={"detail": "Valid login and active membership required"}
        )

    @api.exception_handler(TenantChanged)
    async def tenant_changed(_request: Request, _exc: TenantChanged):
        return JSONResponse(
            status_code=403,
            content={
                "detail": "The active tenant or user has changed",
                "code": "identity_changed",
            },
        )

    @api.exception_handler(ResourceNotFound)
    async def not_found(_request: Request, _exc: ResourceNotFound):
        return JSONResponse(status_code=404, content={"detail": "Resource not found"})

    @api.exception_handler(AttachmentUnavailable)
    async def attachment_unavailable(_request: Request, _exc: AttachmentUnavailable):
        detail = {"detail": "所选附件已不可用", "code": "attachment_unavailable"}
        detail["file_ids"] = list(_exc.file_ids)
        return JSONResponse(
            status_code=404,
            content=detail,
        )

    @api.exception_handler(IdempotencyConflict)
    async def conflict(_request: Request, exc: IdempotencyConflict):
        return JSONResponse(
            status_code=409,
            content={
                "detail": str(exc),
                "code": "idempotency_conflict",
            },
        )

    @api.exception_handler(ConversationHasActiveRuns)
    async def active_runs(_request: Request, _exc: ConversationHasActiveRuns):
        return JSONResponse(
            status_code=409,
            content={
                "code": "conversation_has_active_runs",
                "detail": "Conversation has active runs",
            },
        )

    @api.exception_handler(FileError)
    async def file_error(_request: Request, exc: FileError):
        return JSONResponse(status_code=exc.status, content={"detail": str(exc), "code": exc.code})

    @api.exception_handler(AuditUnavailable)
    async def audit_error(_request: Request, _exc: AuditUnavailable):
        return JSONResponse(
            status_code=503,
            content={"detail": "Operation temporarily unavailable", "code": "audit_unavailable"},
        )

    @api.post("/files", status_code=201, responses={200: {"description": "Upload replay"}})
    async def upload(
        request: Request,
        auth: Auth,
        key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)],
        size: Annotated[int, Header(alias="X-File-Size", gt=0)],
        digest: Annotated[str, Header(alias="X-File-SHA256", pattern=r"^[0-9a-fA-F]{64}$")],
    ):
        if not key.strip():
            raise HTTPException(status_code=422, detail="Idempotency-Key must not be blank")
        result, created = await upload_pdf(
            request, api.state.store.workspace, auth, key, size, digest.lower()
        )
        return JSONResponse(result, status_code=201 if created else 200)

    @api.get("/files")
    async def list_files(auth: Auth, conversation_id: str | None = None):
        return {"files": await api.state.store.workspace.list_files(auth, conversation_id)}

    @api.get("/files/{file_id}/content")
    async def download(request: Request, file_id: str, auth: Auth):
        row = await api.state.store.workspace.download(auth, file_id, request_audit_id(request))
        options = dict(
            media_type=row["media_type"],
            filename=row["name"],
            headers={"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"},
        )
        return WorkspaceDownload(api.state.store.workspace, row, options)

    @api.get("/healthz", include_in_schema=False)
    async def healthz():
        return {"status": "ok"}

    async def postgres_status():
        try:
            async with asyncio.timeout(settings.worker_db_timeout):
                async with api.state.store.engine.connect() as db:
                    if await db.scalar(sa.select(1)) == 1:
                        return "ok"
        except Exception:
            return "unavailable"
        return "unavailable"

    async def redis_status():
        if not settings.redis_url:
            return "disabled"
        try:
            async with asyncio.timeout(settings.redis_timeout):
                if await api.state.store.streams.client.ping():
                    return "ok"
        except Exception:
            return "degraded"
        return "degraded"

    async def s3_status():
        objects = api.state.store.workspace.objects
        if objects is None:
            return "unavailable" if settings.s3_incomplete else "disabled"
        try:
            async with asyncio.timeout(settings.s3_probe_timeout):
                await objects.probe()
            return "ok"
        except Exception:
            return "unavailable"

    @api.get("/readyz", include_in_schema=False)
    async def readyz():
        postgres, redis, s3 = await asyncio.gather(postgres_status(), redis_status(), s3_status())
        status = "degraded" if redis == "degraded" or s3 != "ok" else "ok"
        if postgres != "ok":
            status = "unavailable"
        return JSONResponse(
            {"status": status, "postgres": postgres, "redis": redis, "s3": s3},
            status_code=200 if postgres == "ok" else 503,
            headers={"Cache-Control": "no-store"},
        )

    @api.post("/schedules", status_code=201, responses={200: {"description": "Schedule replay"}})
    async def create_schedule(
        body: ScheduleRequest,
        auth: Auth,
        key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)],
    ):
        if not key.strip():
            raise HTTPException(status_code=422, detail="Idempotency-Key must not be blank")
        result, created = await api.state.service.schedules.create(auth, body, key)
        return JSONResponse(result, status_code=201 if created else 200)

    @api.get("/schedules")
    async def list_schedules(auth: Auth):
        return {"schedules": await api.state.service.schedules.list(auth)}

    @api.patch("/schedules/{schedule_id}")
    async def edit_schedule(schedule_id: str, body: SchedulePatch, auth: Auth):
        return await api.state.service.schedules.edit(auth, schedule_id, body)

    @api.delete("/schedules/{schedule_id}", status_code=204, response_class=Response)
    async def delete_schedule(schedule_id: str, auth: Auth):
        await api.state.service.schedules.delete(auth, schedule_id)
        return Response(status_code=204)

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
        store = api.state.store
        removed = await store.delete_conversation(auth, conversation_id)
        await store.workspace.cleanup.collect_deleted(removed)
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

    @api.post("/runs", include_in_schema=False)
    async def retired_run_submission(auth: Auth):
        raise HTTPException(status_code=410, detail="Submit messages through the conversation")

    async def renew_after_submit(auth, request, response):
        digest = auth.login_digest
        if digest is not None and await api.state.accounts.renew(auth) is not None:
            set_login_cookie(response, digest, login_tokens(request.cookies)[digest], settings)

    @api.get("/runs/{run_id}")
    async def get_run(run_id: str, auth: Auth):
        return await api.state.store.get_run(auth, run_id)

    @api.post("/runs/{run_id}/cancel", responses={202: {"description": "Cancellation requested"}})
    async def cancel_run(run_id: str, auth: Auth, response: Response):
        run = await api.state.store.cancel_run(auth, run_id)
        response.status_code = 202 if run["state"] == "running" else 200
        return run

    @api.get("/runs/{run_id}/trace")
    async def get_run_trace(run_id: str, auth: Auth):
        return await run_trace(api.state.store, auth, run_id)

    @api.get("/runs/{run_id}/events", deprecated=True)
    async def get_events(
        run_id: str,
        auth: Auth,
        after: Annotated[int | None, Query(ge=0)] = None,
        last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ):
        await api.state.store.get_run(auth, run_id)
        cursor = after
        if cursor is None:
            if last_event_id is None:
                cursor = 0
            elif not last_event_id.isascii() or not last_event_id.isdecimal():
                raise HTTPException(status_code=422, detail="Last-Event-ID must be nonnegative")
            else:
                try:
                    cursor = int(last_event_id)
                except ValueError as exc:
                    raise HTTPException(
                        status_code=422, detail="Last-Event-ID is too large"
                    ) from exc
        if cursor > 2**63 - 1:
            raise HTTPException(status_code=422, detail="Event cursor is too large")
        return StreamingResponse(
            event_stream(api.state.store, auth, run_id, cursor, settings),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return api
