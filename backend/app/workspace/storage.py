import asyncio
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

import sqlalchemy as sa

from app.agent.tools import ToolExecutionContext
from app.auth import AuthContext
from app.config import Settings
from app.db import file_repository as attachments_db
from app.db.authorization_audit import (
    WRITE_ERRORS,
    AuditUnavailable,
    file_audit_id,
    log_access_write_error,
    request_audit_id,
    write_event,
)
from app.db.file_access import (
    MARKDOWN_TYPE,
    access_denial,
    access_evidence,
    file_access_source,
    readable_file,
)
from app.db.file_repository import file_summary
from app.db.run_lease import LeaseLost
from app.db.schema import files, message_files, messages, run_files, runs, steps
from app.db.store import (
    ResourceNotFound,
    Store,
)
from app.workspace.attempts import Uploads
from app.workspace.cleanup import ObjectCleanup
from app.workspace.io import FileError, unavailable
from app.workspace.objects import ObjectStore, open_objects
from app.workspace.pdf_files import PdfFiles
from app.workspace.reports import Reports


@asynccontextmanager
async def open_workspace(
    store: Store, settings: Settings, objects: ObjectStore | None = None
) -> AsyncIterator["Workspace"]:
    if objects is not None or settings.s3 is None:
        yield Workspace(store, settings, objects)
    else:
        async with open_objects(settings.s3) as client:
            yield Workspace(store, settings, client)


class Workspace:
    def __init__(self, store: Store, settings: Settings, objects: ObjectStore | None = None):
        self.objects = objects
        self.upload_slots = asyncio.Semaphore(settings.upload_slots)
        self.download_delivery_slots = asyncio.Semaphore(settings.download_delivery_slots)
        self.store = store
        self.settings = settings
        self.pdf = PdfFiles(settings, objects)
        self.uploads = Uploads(store, settings, objects)
        self.cleanup = ObjectCleanup(store, objects)
        self.reports = Reports(
            store, objects, settings.download_timeout, probe_timeout=settings.s3_probe_timeout
        )
        store.set_report_preflight(self._preflight_reports)
        store.set_report_publisher(self._publish_report_locked)

    async def _preflight_reports(self, manifest):
        await self.reports.preflight(manifest)

    async def _publish_report_locked(self, db, row):
        await self.reports.publish_locked(db, row)

    async def run_documents(
        self, run: Mapping[str, Any], *, check_membership: bool = True
    ) -> list[dict[str, Any]]:
        async with self.store.engine.connect() as connection:
            return await attachments_db.run_documents(
                connection, run, check_membership=check_membership
            )

    async def document(
        self, context: ToolExecutionContext, file_id: str
    ) -> tuple[dict[str, Any], str | None]:
        auth = AuthContext(context.user_id, context.tenant_id, (context.tenant_id,))
        return await self._authorize_file_read(auth, file_id, context=context)

    async def _authorize_file_read(
        self,
        auth: AuthContext,
        file_id: str,
        *,
        context: ToolExecutionContext | None = None,
        request_id: str | None = None,
    ) -> tuple[dict[str, Any], str | None]:
        event = None
        content = None
        actor = {"tenant_id": auth.tenant_id, "user_id": auth.user_id}
        document = context is not None
        try:
            async with self.store.transaction() as db:
                if document:
                    run = self.store._resource(
                        await self.store.require_lease(db, context.require_lease()), auth
                    )
                    await self.store._active_membership(db, auth)
                    query = access_evidence(auth, file_id, run_id=run["id"])
                else:
                    query = access_evidence(auth, file_id)
                row = (await db.execute(query)).mappings().first()
                reason = access_denial(row, document=document)
                if reason or row["user_id"] != auth.user_id:
                    event = dict(
                        action="document_read" if document else "download",
                        resource_type="file",
                        resource_id=file_audit_id(file_id),
                        result="denied" if reason else "allowed",
                        reason=reason,
                        owner_user_id=row["user_id"] if row else None,
                    )
                    if not reason:
                        event.update(
                            member_grant_id=row["member_grant_id"],
                            tenant_grant_id=row["tenant_grant_id"],
                        )
                    if document:
                        event.update(run_id=context.run_id, step_id=context.step_id)
                        event["attempt"] = await db.scalar(
                            sa.select(steps.c.attempt).where(
                                steps.c.id == context.step_id,
                                steps.c.run_id == context.run_id,
                                steps.c.attempt_token == context.require_lease().token,
                            )
                        )
                        if event["attempt"] is None:
                            raise LeaseLost(context.run_id)
                    else:
                        event["request_id"] = request_id or request_audit_id()
                    await write_event(db, actor, **event)
        except WRITE_ERRORS as exc:
            if event is None:
                raise
            log_access_write_error(event, exc)
            if event["result"] == "allowed":
                raise AuditUnavailable() from exc
        if reason and reason != "unsupported_document_type":
            raise ResourceNotFound()
        if document and not reason and row["media_type"] == MARKDOWN_TYPE:
            content = await self.reports.read_report(row)
        return dict(row), content

    async def list_files(
        self, auth: AuthContext, conversation_id: str | None
    ) -> list[dict[str, Any]]:
        async with self.store.engine.connect() as db:
            query = sa.select(files, file_access_source(auth)).where(readable_file(auth))
            if conversation_id is not None:
                await self.store._conversation(db, auth, conversation_id)
                current_inputs = files.c.id.in_(
                    sa.select(message_files.c.file_id)
                    .join(
                        messages,
                        messages.c.id == message_files.c.message_id,
                    )
                    .join(runs, runs.c.id == messages.c.run_id)
                    .where(
                        message_files.c.conversation_id == conversation_id,
                        self.store._scope(message_files, auth),
                        runs.c.input_version == 2,
                        runs.c.state.in_(("queued", "running")),
                        messages.c.consumed_step_id.is_(None),
                    )
                )
                query = query.where(
                    sa.or_(
                        files.c.id.in_(
                            sa.select(run_files.c.file_id).where(
                                run_files.c.conversation_id == conversation_id,
                                self.store._scope(run_files, auth),
                            )
                        ),
                        files.c.run_id.in_(
                            sa.select(runs.c.id).where(
                                runs.c.conversation_id == conversation_id,
                                self.store._scope(runs, auth),
                            )
                        ),
                        current_inputs,
                    )
                )
            rows = (await db.execute(query.order_by(files.c.created_at, files.c.id))).mappings()
            return [file_summary(row) | {"access": row["access"]} for row in rows]

    async def file_details(self, auth: AuthContext, file_id: str) -> dict[str, Any]:
        async with self.store.engine.connect() as db:
            row = (
                (
                    await db.execute(
                        sa.select(files, file_access_source(auth)).where(
                            files.c.id == file_id,
                            readable_file(auth),
                        )
                    )
                )
                .mappings()
                .first()
            )
        row = self.store._resource(row)
        return file_summary(row) | {"access": row["access"]}

    @asynccontextmanager
    async def delivery_slot(self, wait_seconds: float | None = None) -> AsyncIterator[None]:
        wait = self.settings.download_delivery_wait if wait_seconds is None else wait_seconds
        try:
            async with asyncio.timeout(wait):
                await self.download_delivery_slots.acquire()
        except TimeoutError:
            raise unavailable() from None
        try:
            yield
        finally:
            self.download_delivery_slots.release()

    async def download(
        self, auth: AuthContext, file_id: str, request_id: str | None = None
    ) -> dict[str, Any]:
        try:
            row, _ = await self._authorize_file_read(auth, file_id, request_id=request_id)
        except AuditUnavailable as exc:
            raise FileError(503, "audit_unavailable", "File temporarily unavailable") from exc
        return row
