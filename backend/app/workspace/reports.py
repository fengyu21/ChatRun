"""A Step owns one logical reservation. Only immutable object attempts cross the network."""

import asyncio
import hashlib
from collections.abc import Mapping
from typing import Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from app.agent.tools import ToolExecutionContext
from app.auth import AuthContext
from app.db import quota, report_repository
from app.db.execution import interrupted
from app.db.file_access import MARKDOWN_TYPE
from app.db.report_repository import Intent, Selection, frozen, report_steps
from app.db.schema import file_objects as objects
from app.db.schema import files, steps
from app.db.store import Store, new_id, timestamp
from app.workspace.io import FileError
from app.workspace.objects import (
    ConfigurationError,
    Conflict,
    IntegrityError,
    Missing,
    ObjectError,
    ObjectInfo,
    ObjectStore,
    Unknown,
)

Record = Mapping[str, Any]


class ReportVerificationPending(Exception):
    """Keep the registered object for recovery when HEAD has no definite answer."""


def unavailable() -> FileError:
    return FileError(503, "report_storage_unavailable", "Report storage is unavailable")


def rejected(error: ObjectError) -> FileError:
    if isinstance(error, IntegrityError):
        return FileError(422, "report_integrity_failed", "Report failed storage verification")
    return FileError(403, "report_storage_rejected", "Report storage rejected the operation")


class Reports:
    def __init__(
        self,
        store: Store,
        objects: ObjectStore | None,
        timeout: float = 45,
        *,
        probe_timeout: float = 1,
    ):
        self.store = store
        self.objects = objects
        self.timeout = timeout
        self.probe_timeout = probe_timeout

    async def _guard(self, db, context, intent, *, writing):
        auth = AuthContext(context.user_id, context.tenant_id, (context.tenant_id,))
        lease = context.require_lease()
        if writing:
            await self.store.lock_membership_key(db, auth)
        run = self.store._resource(await self.store.require_lease(db, lease), auth)
        step = (
            (
                await db.execute(
                    report_steps(run["id"])
                    .where(
                        steps.c.id == context.step_id,
                        steps.c.state == "running",
                        steps.c.output_message_id.is_(None),
                        steps.c.tool_call_id == context.tool_call_id,
                    )
                    .with_for_update(of=steps)
                )
            )
            .mappings()
            .one_or_none()
        )
        if (
            not step
            or step["attempt_token"] is None
            or (writing and step["attempt_token"] != lease.token)
            or frozen(step) != intent
        ):
            raise interrupted()
        # P4.3 authorizes new work at begin_attempt. Verification may finish that attempt.
        return auth

    async def _prepare(self, context, intent, *, reserve=False, replace=None):
        """Return the existing candidate or commit a fresh key before the first PUT."""
        async with self.store.transaction() as db:
            auth = await self._guard(db, context, intent, writing=reserve)
            row = (
                (
                    await db.execute(
                        sa.select(files).where(files.c.step_id == context.step_id).with_for_update()
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                if replace:
                    raise interrupted()
                if not reserve:
                    return None
                row = dict(
                    id=new_id("file"),
                    tenant_id=auth.tenant_id,
                    user_id=auth.user_id,
                    name=intent.name,
                    size_bytes=intent.size,
                    created_at=timestamp(),
                    kind="artifact",
                    media_type=MARKDOWN_TYPE,
                    state="staged",
                    run_id=context.run_id,
                    step_id=context.step_id,
                    artifact_sha256=intent.digest,
                )
                await db.execute(files.insert().values(**row))
                await quota.reserve(db, auth, intent.size)
            intent.check(row)
            if (row["run_id"], row["tenant_id"], row["user_id"]) != (
                context.run_id,
                auth.tenant_id,
                auth.user_id,
            ):
                raise interrupted()
            obj = (
                (
                    await db.execute(
                        sa.select(objects)
                        .where(objects.c.file_id == row["id"], objects.c.state != "cleanup")
                        .order_by(objects.c.id)
                        .with_for_update()
                    )
                )
                .mappings()
                .one_or_none()
            )
            if replace and not obj:
                raise interrupted()
            if obj:
                if obj["sha256"] != intent.digest or obj["size_bytes"] != intent.size:
                    raise interrupted()
                if not replace:
                    return dict(row), dict(obj), False
                if any(
                    obj[field] != replace[field]
                    for field in ("id", "file_id", "storage_key", "state")
                ):
                    raise interrupted()
                if not reserve and obj["state"] != "writing":
                    raise interrupted()
                await self.store.require_lease(db, context.require_lease())
                if not await db.scalar(
                    objects.update()
                    .where(objects.c.id == obj["id"], objects.c.state == obj["state"])
                    .values(state="cleanup")
                    .returning(objects.c.id)
                ):
                    raise interrupted()
            if not reserve:
                return None
            if not self.objects:
                raise unavailable()
            obj = dict(
                id=new_id("object"),
                file_id=row["id"],
                state="writing",
                storage_key=self.objects.new_key(),
                size_bytes=intent.size,
                sha256=intent.digest,
            )
            await self.store.require_lease(db, context.require_lease())
            await db.execute(objects.insert().values(**obj))
            return dict(row), obj, True

    async def _select(self, context, intent, row, obj):
        async with self.store.transaction() as db:
            await self._guard(db, context, intent, writing=False)
            locked = (
                (
                    await db.execute(
                        sa.select(files)
                        .where(
                            files.c.id == row["id"],
                            files.c.step_id == context.step_id,
                            files.c.run_id == context.run_id,
                            files.c.tenant_id == context.tenant_id,
                            files.c.user_id == context.user_id,
                        )
                        .with_for_update()
                    )
                )
                .mappings()
                .one_or_none()
            )
            if not locked:
                raise interrupted()
            intent.check(locked)
            match = sa.and_(
                objects.c.id == obj["id"],
                objects.c.file_id == row["id"],
                objects.c.storage_key == obj["storage_key"],
                objects.c.size_bytes == intent.size,
                objects.c.sha256 == intent.digest,
            )
            state = await db.scalar(sa.select(objects.c.state).where(match).with_for_update())
            if state not in ("writing", "available", "active"):
                raise interrupted()
            await self.store.require_lease(db, context.require_lease())
            for old, new in (("writing", "available"), ("available", "active")):
                if state == old:
                    if not await db.scalar(
                        objects.update()
                        .where(match, objects.c.state == old)
                        .values(state=new)
                        .returning(objects.c.id)
                    ):
                        raise interrupted()
                    state = new

    async def _write_staged_report(self, row, content):
        await self.objects.put(row["object_key"], content, row["artifact_sha256"])

    async def _head(self, key: str) -> ObjectInfo:
        try:
            return await self.objects.head(key)
        except (TimeoutError, Unknown):
            raise ReportVerificationPending from None

    async def _matches(self, obj, intent, *, recovering=False, fresh=False):
        if not self.objects:
            raise unavailable()
        try:
            info = await self._head(obj["storage_key"])
        except Missing:
            return False
        except ReportVerificationPending:
            if recovering:
                raise
            # The first dispatch records a retryable error before invoking recovery.
            raise unavailable() from None
        except (ConfigurationError, IntegrityError) as exc:
            raise rejected(exc) from None
        except ObjectError:
            raise unavailable() from None
        matches = info == ObjectInfo(intent.size, intent.digest)
        if fresh and not matches:
            raise rejected(IntegrityError())
        return matches

    async def stage_report(
        self, context: ToolExecutionContext, name: str, content: bytes
    ) -> dict[str, Any]:
        intent = Intent.from_content(name, content)
        row, obj, created = await self._prepare(context, intent, reserve=True)
        if not created:
            if await self._matches(obj, intent):
                await self._select(context, intent, row, obj)
                return row
            row, obj, _ = await self._prepare(context, intent, reserve=True, replace=obj)
        # A transport library may reconnect internally. Only a failure before
        # entering PUT proves this fresh attempt was never sent.
        try:
            async with asyncio.timeout(self.probe_timeout):
                await self.objects.probe()
        except (ConfigurationError, IntegrityError) as exc:
            await self._prepare(context, intent, replace=obj)
            raise rejected(exc) from None
        except (ObjectError, OSError):
            await self._prepare(context, intent, replace=obj)
            raise unavailable() from None
        try:
            await self._write_staged_report(row | {"object_key": obj["storage_key"]}, content)
        except (Unknown, Conflict, TimeoutError):
            candidate = await self._prepare(context, intent)
            if not candidate or candidate[1]["id"] != obj["id"]:
                raise interrupted() from None
        except (ConfigurationError, IntegrityError) as exc:
            # A prior ambiguous transport attempt is surfaced as Unknown by the adapter.
            raise rejected(exc) from None
        except ObjectError:
            raise unavailable() from None
        if not await self._matches(obj, intent, fresh=True):
            raise unavailable()
        await self._select(context, intent, row, obj)
        return row

    async def verify_report(self, context: ToolExecutionContext, name: str, content: bytes):
        intent = Intent.from_content(name, content)
        prior = await self._prepare(context, intent)
        if not prior:
            return None
        row, obj, _ = prior
        if not await self._matches(obj, intent, recovering=True):
            return None
        await self._select(context, intent, row, obj)
        return row

    async def preflight(self, manifest: list[Selection]) -> None:
        if not self.objects:
            raise interrupted()
        for report in manifest:
            try:
                info = await self._head(report.key)
                info.verify(ObjectInfo(report.intent.size, report.intent.digest))
            except ObjectError:
                raise interrupted() from None

    async def publish_locked(self, db: AsyncConnection, row: Record) -> None:
        await report_repository.publish_locked(db, row)

    async def read_report(self, row: Record) -> str:
        if (
            not self.objects
            or not row["object_key"]
            or row["size_bytes"] > 64000
            or row["object_size"] != row["size_bytes"]
            or row["object_sha256"] != row["artifact_sha256"]
        ):
            raise unavailable()
        data = bytearray()
        try:
            async with (
                asyncio.timeout(self.timeout),
                self.objects.stream(row["object_key"]) as chunks,
            ):
                async for chunk in chunks:
                    if len(data) + len(chunk) > row["size_bytes"]:
                        raise FileError(422, "report_size_mismatch", "Unexpected report length")
                    data.extend(chunk)
        except Missing:
            raise FileError(422, "report_file_missing", "Report file is missing") from None
        except IntegrityError:
            raise FileError(422, "report_digest_mismatch", "Report failed verification") from None
        except (ObjectError, OSError):
            raise unavailable() from None
        if len(data) != row["size_bytes"]:
            raise FileError(422, "report_size_mismatch", "Unexpected report length")
        if hashlib.sha256(data).hexdigest() != row["artifact_sha256"]:
            raise FileError(422, "report_digest_mismatch", "Report failed verification")
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError:
            raise FileError(422, "invalid_report_utf8", "Report is not valid UTF-8") from None
