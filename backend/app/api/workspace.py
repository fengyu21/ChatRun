import asyncio
import logging
from typing import Annotated

from fastapi import Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from starlette.requests import ClientDisconnect

from app.auth import AuthContext
from app.config import Settings
from app.db.authorization_audit import request_audit_id
from app.workspace.io import unavailable
from app.workspace.upload import upload_pdf

logger = logging.getLogger("app.api")


class WorkspaceDownload(Response):
    """Enforce bounded HTTP delivery slots, auth/audit order, and response-boundary cleanup."""

    def __init__(
        self, workspace, auth: AuthContext, file_id: str, request_id: str, settings: Settings
    ):
        super().__init__()
        self.workspace = workspace
        self.auth = auth
        self.file_id = file_id
        self.request_id = request_id
        self.settings = settings

    async def __call__(self, scope, receive, send):
        started = False

        async def tracked_send(message):
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        async with self.workspace.delivery_slot(self.settings.download_delivery_wait):
            row = await self.workspace.download(self.auth, self.file_id, self.request_id)
            try:
                async with self.workspace.pdf.local_copy(row) as path:
                    response = FileResponse(
                        path,
                        media_type=row["media_type"],
                        filename=row["name"],
                        headers={
                            "Cache-Control": "private, no-store",
                            "X-Content-Type-Options": "nosniff",
                        },
                    )
                    response.headers["etag"] = '"' + (row["sha256"] or row["artifact_sha256"]) + '"'
                    extensions = dict(scope.get("extensions", {}))
                    extensions.pop("http.response.pathsend", None)
                    async with asyncio.timeout(self.settings.download_delivery_timeout):
                        await response(scope | {"extensions": extensions}, receive, tracked_send)
            except TimeoutError:
                if not started:
                    raise unavailable() from None
                logger.warning("Download delivery timed out file_id=%s", self.file_id)
            except (OSError, ClientDisconnect) as exc:
                if not started:
                    raise unavailable() from exc
                logger.warning(
                    "Download delivery aborted file_id=%s error_type=%s",
                    self.file_id,
                    type(exc).__name__,
                )


def register_workspace_routes(api, Auth, settings):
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
        return WorkspaceDownload(
            api.state.store.workspace, auth, file_id, request_audit_id(request), settings
        )
