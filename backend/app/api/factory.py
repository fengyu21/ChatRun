from contextlib import AsyncExitStack, asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from app.accounts import Accounts
from app.agent.clients import ModelClient
from app.agent.tools import ToolRegistry
from app.agent.web_search import WebSearchClient
from app.api.auth import (
    EXPECTED_TENANT,
    EXPECTED_USER,
    WRITE_METHODS,
    BrowserOrigin,
    login_tokens,
    register_auth_routes,
)
from app.api.conversation import register_conversation_routes
from app.api.health import register_health_routes
from app.api.run import register_run_routes
from app.api.schedule import register_schedule_routes
from app.api.task import register_task_routes
from app.api.workspace import register_workspace_routes
from app.auth import AuthContext, AuthenticationAdapter, AuthenticationError, TenantChanged
from app.config import Settings
from app.db.authorization_audit import AuditUnavailable
from app.db.store import (
    AttachmentUnavailable,
    ConversationHasActiveRuns,
    IdempotencyConflict,
    ResourceNotFound,
    Store,
)
from app.service import RunService
from app.streaming.conversation_access import conversation_access
from app.streaming.conversation_events import DegradedPolls
from app.streaming.redis_streams import open_redis_streams
from app.streaming.stream_hooks import attach_stream_hook
from app.teams import register_team_routes
from app.workspace.io import FileError
from app.workspace.sharing import register_file_sharing_routes
from app.workspace.storage import open_workspace


def create_app(
    settings: Settings | None = None,
    *,
    model: ModelClient | None = None,
    search: WebSearchClient | None = None,
    identity: AuthenticationAdapter | None = None,
    tools: ToolRegistry | None = None,
    clock=None,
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
                attach_stream_hook(store)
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

    register_workspace_routes(api, Auth, settings)
    register_health_routes(api, settings)
    register_schedule_routes(api, Auth)
    register_conversation_routes(api, Auth, settings)
    register_run_routes(api, Auth)

    return api
