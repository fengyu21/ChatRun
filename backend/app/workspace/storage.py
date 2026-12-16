import asyncio
import hashlib
import json
import logging
import os
import re
import sys
from contextlib import suppress
from pathlib import Path

import sqlalchemy as sa
from anyio import to_thread

from app.auth import AuthContext
from app.db.authorization_audit import (
    WRITE_ERRORS,
    AuditUnavailable,
    file_audit_id,
    log_access_write_error,
    request_audit_id,
    write_event,
)
from app.db.execution import interrupted
from app.db.file_access import (
    MARKDOWN_TYPE,
    PDF_TYPE,
    access_denial,
    access_evidence,
    allows_report_attachments,
    attachable_document,
    file_access_source,
    readable_file,
    run_attachment,
    staged_report,
)
from app.db.run_lease import LeaseLost
from app.db.schema import file_cleanup, files, message_files, messages, run_files, runs, steps
from app.db.store import (
    IdempotencyConflict,
    ResourceNotFound,
    encode,
    file_summary,
    new_id,
    timestamp,
)

logger = logging.getLogger(__name__)
MAX_UPLOAD = 10_000_000
MAX_MULTIPART = MAX_UPLOAD + 16_384


class FileError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code = status, code


async def disk_call(operation, *args):
    # 等待正在执行的磁盘操作，再让事务回滚或清理路径。
    writing = asyncio.create_task(to_thread.run_sync(operation, *args))
    try:
        return await asyncio.shield(writing)
    except asyncio.CancelledError:
        while not writing.done():
            with suppress(asyncio.CancelledError, Exception):
                await asyncio.shield(writing)
        with suppress(asyncio.CancelledError, Exception):
            writing.result()
        raise


class Workspace:
    def __init__(self, store, settings):
        self.store = store
        self.settings = settings
        self.root = settings.file_root.absolute()
        self.parsers = asyncio.Semaphore(2)

    @staticmethod
    def _owner_key(tenant_id, user_id):
        return hashlib.sha256(encode([tenant_id, user_id]).encode()).hexdigest()

    def path(self, row, *, staged=False):
        owner = self._owner_key(row["tenant_id"], row["user_id"])
        file_id = row["id"]
        run_id = row.get("run_id")
        key = f"{owner}/{file_id}"
        if (
            row["storage_key"] != key
            or not re.fullmatch(r"file_[0-9a-f]{32}", file_id)
            or (run_id is not None and not re.fullmatch(r"run_[0-9a-f]{32}", run_id))
        ):
            raise OSError("Invalid file storage key")
        if staged:
            relative = f".staging/{owner}/{run_id or 'uploads'}/{file_id}"
        else:
            relative = key
        path = self.root / relative
        # 工作区不接受链接或重解析点，存储键也必须由本服务生成。
        if path.resolve() != path or not path.is_relative_to(self.root):
            raise OSError("File storage path is outside the workspace")
        for entry in (path, *path.parents):
            if entry.is_symlink() or entry.is_junction():
                raise OSError("File storage path contains a link")
        return path

    @staticmethod
    def _new_file(auth, name, size, kind, media_type, *, file_id=None, **fields):
        file_id = file_id or new_id("file")
        owner = Workspace._owner_key(auth.tenant_id, auth.user_id)
        return dict(
            id=file_id,
            tenant_id=auth.tenant_id,
            user_id=auth.user_id,
            name=name,
            size_bytes=size,
            storage_key=f"{owner}/{file_id}",
            created_at=timestamp(),
            kind=kind,
            media_type=media_type,
            **fields,
        )

    async def _reserve_quota(self, db, auth, size):
        # 所有预留都先锁定同一 Membership。直到文件确认删除，预留仍占额度。
        live_bytes = (
            sa.select(sa.func.coalesce(sa.func.sum(files.c.size_bytes), 0))
            .where(
                self.store._scope(files, auth),
            )
            .scalar_subquery()
        )
        pending_bytes = (
            sa.select(sa.func.coalesce(sa.func.sum(file_cleanup.c.size_bytes), 0))
            .where(
                self.store._scope(file_cleanup, auth),
            )
            .scalar_subquery()
        )
        used = await db.scalar(sa.select(live_bytes + pending_bytes))
        if used + size > self.settings.file_quota_bytes:
            raise FileError(413, "file_quota_exceeded", "Workspace quota exceeded")

    async def reserve_upload(self, auth, key, name, size, digest, file_id=None):
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            previous = (
                (
                    await db.execute(
                        sa.select(files).where(
                            self.store._scope(files, auth), files.c.upload_key == key
                        )
                    )
                )
                .mappings()
                .first()
            )
            if previous:
                if (previous["name"], previous["size_bytes"], previous["sha256"]) != (
                    name,
                    size,
                    digest,
                ):
                    raise IdempotencyConflict()
                if previous["state"] != "ready":
                    raise FileError(409, "upload_in_progress", "Upload is still being processed")
                return dict(previous), False
            await self._reserve_quota(db, auth, size)
            row = self._new_file(
                auth,
                name,
                size,
                "upload",
                PDF_TYPE,
                file_id=file_id,
                upload_key=key,
                sha256=digest,
                state="uploading",
            )
            await db.execute(files.insert().values(**row))
            return row, True

    async def publish_upload(self, auth, row):
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            eligible = await db.scalar(
                sa.select(files.c.id)
                .where(
                    self.store._scope(files, auth),
                    files.c.id == row["id"],
                    files.c.state == "uploading",
                )
                .with_for_update()
            )
            if not eligible:
                raise FileError(409, "upload_expired", "Upload reservation expired")
            await self.move_into_place(row)
            await db.execute(files.update().where(files.c.id == row["id"]).values(state="ready"))

    def _move_into_place(self, row):
        final = self.path(row)
        final.parent.mkdir(parents=True, exist_ok=True)
        self.path(row, staged=True).replace(final)

    def open_stage(self, row):
        path = self.path(row, staged=True)
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        path.parent.mkdir(parents=True, exist_ok=True)
        return path.open("xb")

    async def move_into_place(self, row):
        await disk_call(self._move_into_place, row)

    async def run_documents(self, run, *, check_membership=True, db=None):
        auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
        query = (
            sa.select(files)
            .where(
                sa.or_(
                    sa.and_(
                        run_attachment(auth, run["id"]),
                        readable_file(auth, check_membership=check_membership),
                        attachable_document(reports=allows_report_attachments(run)),
                    ),
                    staged_report(auth, run["id"], check_membership=check_membership),
                )
            )
            .order_by(files.c.created_at.desc(), files.c.id)
        )
        if db is not None:
            return [dict(row) for row in (await db.execute(query)).mappings()]
        async with self.store.engine.connect() as connection:
            return [dict(row) for row in (await connection.execute(query)).mappings()]

    async def _inputs(self, db, auth, run_id, file_id=None, *, check_membership=True):
        query = (
            sa.select(files)
            .join(run_files, files.c.id == run_files.c.file_id)
            .where(
                run_files.c.run_id == run_id,
                self.store._scope(run_files, auth),
                readable_file(auth, check_membership=check_membership),
            )
            .order_by(files.c.created_at.desc(), files.c.id)
        )
        if file_id is not None:
            query = query.where(files.c.id == file_id)
        return [dict(row) for row in (await db.execute(query)).mappings()]

    async def document(self, context, file_id):
        auth = AuthContext(context.user_id, context.tenant_id, (context.tenant_id,))
        return await self._authorize_file_read(auth, file_id, context=context)

    async def _authorize_file_read(self, auth, file_id, *, context=None, request_id=None):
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
                    query = access_evidence(
                        auth,
                        file_id,
                        run_id=run["id"],
                        report_attachments=allows_report_attachments(run),
                    )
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
                if document and not reason and row["media_type"] == MARKDOWN_TYPE:
                    content = await disk_call(self._read_report, dict(row))
        except WRITE_ERRORS as exc:
            if event is None:
                raise
            log_access_write_error(event, exc)
            if event["result"] == "allowed":
                raise AuditUnavailable() from exc
        if reason and reason != "unsupported_document_type":
            raise ResourceNotFound()
        return dict(row), content

    async def _report_record(self, context, name, content, *, reserve):
        auth = AuthContext(context.user_id, context.tenant_id, (context.tenant_id,))
        row = self._new_file(
            auth,
            name,
            len(content),
            "artifact",
            MARKDOWN_TYPE,
            state="staged",
            run_id=context.run_id,
            step_id=context.step_id,
            artifact_sha256=hashlib.sha256(content).hexdigest(),
        )
        async with self.store.transaction() as db:
            await self.store.lock_membership_key(db, auth)
            run = self.store._resource(
                await self.store.require_lease(db, context.require_lease()), auth
            )
            active_step = await db.scalar(
                sa.select(steps.c.id).where(
                    steps.c.id == context.step_id,
                    steps.c.run_id == run["id"],
                    steps.c.tool_name == "create_report",
                    steps.c.state == "running",
                )
            )
            if not active_step:
                raise ResourceNotFound()
            prior = (
                (
                    await db.execute(
                        sa.select(files).where(files.c.step_id == context.step_id).with_for_update()
                    )
                )
                .mappings()
                .all()
            )
            if prior:
                fields = (
                    "tenant_id",
                    "user_id",
                    "run_id",
                    "step_id",
                    "name",
                    "media_type",
                    "size_bytes",
                    "artifact_sha256",
                    "kind",
                )
                if (
                    len(prior) != 1
                    or prior[0]["state"] not in {"staged", "ready"}
                    or any(prior[0][key] != row[key] for key in fields)
                ):
                    raise interrupted()
                if not reserve or prior[0]["state"] == "ready":
                    if not await disk_call(self._complete_report, prior[0]):
                        return None
                return dict(prior[0])
            if not reserve:
                return None
            await self._reserve_quota(db, auth, len(content))
            await db.execute(files.insert().values(**row))
            return row

    async def stage_report(self, context, name, content):
        row = await self._report_record(context, name, content, reserve=True)
        if row["state"] == "staged":
            await self._write_staged_report(row | {"lease": context.require_lease()}, content)
        return row

    async def verify_report(self, context, name, content):
        return await self._report_record(context, name, content, reserve=False)

    @staticmethod
    def _report_bytes(path, row, *, check_hash=True):
        try:
            with path.open("rb") as source:
                data = source.read(row["size_bytes"] + 1)
        except FileNotFoundError as exc:
            raise FileError(422, "report_file_missing", "Report file is missing") from exc
        if len(data) != row["size_bytes"]:
            raise FileError(422, "report_size_mismatch", "Report file has an unexpected length")
        if check_hash and hashlib.sha256(data).hexdigest() != row["artifact_sha256"]:
            raise FileError(
                422, "report_digest_mismatch", "Report file failed integrity verification"
            )
        return data

    def _matches_report(self, path, row):
        try:
            self._report_bytes(path, row)
        except FileError:
            return False
        return True

    def _read_report(self, row):
        staged = row["state"] == "staged"
        try:
            data = self._report_bytes(
                self.path(row, staged=staged),
                row,
                check_hash=staged or row["artifact_sha256"] is not None,
            )
            return data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise FileError(422, "invalid_report_utf8", "Report is not valid UTF-8") from exc
        except OSError as exc:
            raise FileError(
                503, "report_storage_unavailable", "Report storage is unavailable"
            ) from exc

    def _complete_report(self, row):
        final = self.path(row)
        if row["state"] == "ready" or final.exists():
            if not self._matches_report(final, row):
                raise interrupted()
            return True
        return self._matches_report(self.path(row, staged=True), row)

    async def publish_report(self, row):
        if row["artifact_sha256"] is None:
            await self.move_into_place(row)
            return
        if not await disk_call(self._complete_report, row):
            raise OSError("Staged report is missing or incomplete")
        if self.path(row).exists():
            await disk_call(self.path(row, staged=True).unlink, True)
        else:
            await self.move_into_place(row)

    async def _write_staged_report(self, row, content):
        def write():
            if self._complete_report(row):
                return
            staged = self.path(row, staged=True)
            with staged.open("wb") if staged.exists() else self.open_stage(row) as output:
                output.write(content)

        # 与终态发布和 cleanup 使用同一文件锁。失去 staged 行后不能重建文件。
        async with self.store.transaction() as db:
            await self.store.require_lease(db, row["lease"])
            eligible = await db.scalar(
                sa.select(files.c.id)
                .where(files.c.id == row["id"], files.c.state == "staged")
                .with_for_update()
            )
            if eligible is None:
                raise LeaseLost(row["run_id"])
            await disk_call(write)

    async def discard_file(self, file_id, expected_state):
        # 提交结果不确定时先读持久状态，避免删除已发布文件。
        row = None
        try:
            async with self.store.transaction() as db:
                row = (
                    (
                        await db.execute(
                            sa.select(files)
                            .where(files.c.id == file_id, files.c.state == expected_state)
                            .with_for_update(skip_locked=True)
                        )
                    )
                    .mappings()
                    .first()
                )
                if row:
                    await disk_call(self._unlink_record, dict(row))
                    await db.execute(files.delete().where(files.c.id == file_id))
            if row and row["run_id"]:
                logger.info("Report cleaned run_id=%s file_id=%s", row["run_id"], file_id)
        except (OSError, sa.exc.SQLAlchemyError):
            logger.exception(
                "Could not clean workspace file run_id=%s file_id=%s",
                row["run_id"] if row else None,
                file_id,
            )

    async def collect(self, state, run_id=None):
        query = sa.select(files.c.id).where(files.c.state == state)
        if run_id is not None:
            query = query.where(files.c.run_id == run_id)
        async with self.store.engine.connect() as db:
            ids = list((await db.execute(query)).scalars())
        for file_id in ids:
            await self.discard_file(file_id, state)

    def _unlink_record(self, row):
        for staged in (True, False):
            self.path(row, staged=staged).unlink(missing_ok=True)

    async def collect_deleted(self, storage_keys=None):
        if storage_keys is None:
            async with self.store.engine.connect() as db:
                storage_keys = list(
                    (await db.execute(sa.select(file_cleanup.c.storage_key))).scalars()
                )
        for key in storage_keys:
            try:
                async with self.store.transaction() as db:
                    row = (
                        (
                            await db.execute(
                                sa.select(file_cleanup)
                                .where(
                                    file_cleanup.c.storage_key == key,
                                )
                                .with_for_update(skip_locked=True)
                            )
                        )
                        .mappings()
                        .first()
                    )
                    if row is not None:
                        await disk_call(self._unlink_record, dict(row))
                        await db.execute(
                            file_cleanup.delete().where(file_cleanup.c.storage_key == key)
                        )
            except (OSError, sa.exc.SQLAlchemyError):
                logger.exception("Could not clean a deleted report")

    async def list_files(self, auth, conversation_id):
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

    async def file_details(self, auth, file_id):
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

    async def download(self, auth, file_id, request_id=None):
        try:
            row, _ = await self._authorize_file_read(auth, file_id, request_id=request_id)
        except AuditUnavailable as exc:
            raise FileError(503, "audit_unavailable", "File temporarily unavailable") from exc
        path = self.path(row)
        if not path.is_file():
            logger.error("Published workspace file unavailable id=%s", file_id)
            raise FileError(503, "file_unavailable", "Published file is unavailable")
        return row, path

    async def parse(self, path: Path, start=0, end=0, limit=0):
        async with self.parsers:
            with path.open("rb") as source:
                child = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-I",
                    str(Path(__file__).with_name("pdf_worker.py")),
                    str(self.settings.pdf_memory_mb),
                    str(start),
                    str(end),
                    str(limit),
                    stdin=source,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                    env={
                        key: os.environ[key]
                        for key in ("SystemRoot", "WINDIR")
                        if key in os.environ
                    },
                )
            try:
                async with asyncio.timeout(self.settings.pdf_timeout):
                    data, _ = await child.communicate()
            except TimeoutError as exc:
                raise FileError(422, "pdf_timeout", "PDF parsing time limit exceeded") from exc
            finally:
                if child.returncode is None:
                    try:
                        child.kill()
                    except ProcessLookupError:
                        pass
                    await child.wait()
            if child.returncode:
                raise FileError(503, "pdf_parser_unavailable", "PDF parser is unavailable")
            result = json.loads(data)
            if code := result.get("error"):
                message = {
                    "encrypted_pdf": "Encrypted PDFs are unsupported",
                    "pdf_page_limit": "PDF must contain 1 to 2000 pages",
                    "pdf_resource_limit": "PDF parsing memory limit exceeded",
                    "invalid_pdf": "PDF is damaged or invalid",
                }[code]
                raise FileError(422, code, message)
            return result
