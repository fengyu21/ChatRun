"""Upload attempt transitions. Network calls always run after transaction exit."""

from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncConnection

from app.auth import AuthContext
from app.config import Settings
from app.db import quota
from app.db.file_access import PDF_TYPE
from app.db.schema import file_objects as objects
from app.db.schema import files
from app.db.store import IdempotencyConflict, Store, new_id, timestamp
from app.workspace.cleanup import due, retire
from app.workspace.io import FileError, disk_call, unavailable
from app.workspace.objects import Conflict, ObjectError, ObjectInfo, ObjectStore, Unknown


def expired() -> FileError:
    return FileError(409, "upload_expired", "Upload reservation expired")


class Uploads:
    def __init__(self, store: Store, settings: Settings, objects: ObjectStore | None):
        self.store = store
        self.settings = settings
        self.objects = objects

    async def reserve_upload(
        self,
        auth: AuthContext,
        key: str,
        name: str,
        size: int,
        digest: str,
        attempt: str | None = None,
    ) -> tuple[dict[str, Any], bool]:
        attempt = attempt or new_id("attempt")
        deadline = sa.func.clock_timestamp() + timedelta(seconds=self.settings.upload_timeout)
        query = (
            sa.select(files)
            .where(self.store._scope(files, auth), files.c.upload_key == key)
            .with_for_update()
        )
        async with self.store.transaction() as db:
            await self.store.lock_membership_key(db, auth)
            await self.store.revalidate_chat_actor(db, auth)
            while True:
                previous = (await db.execute(query)).mappings().first()
                if previous:
                    if (previous["name"], previous["size_bytes"], previous["sha256"]) != (
                        name,
                        size,
                        digest,
                    ):
                        raise IdempotencyConflict()
                    if previous["state"] == "ready":
                        return dict(previous), False
                    if not await db.scalar(sa.select(due()).where(files.c.id == previous["id"])):
                        raise FileError(
                            409, "upload_in_progress", "Upload is still being processed"
                        )
                    await retire(db, previous["id"])
                    row = (
                        (
                            await db.execute(
                                files.update()
                                .where(files.c.id == previous["id"])
                                .values(upload_attempt=attempt, upload_deadline=deadline)
                                .returning(files)
                            )
                        )
                        .mappings()
                        .one()
                    )
                    return dict(row), True

                # Win the unique fingerprint key before acquiring the quota lock.
                fields = dict(
                    id=new_id("file"),
                    tenant_id=auth.tenant_id,
                    user_id=auth.user_id,
                    name=name,
                    size_bytes=size,
                    created_at=timestamp(),
                    kind="upload",
                    media_type=PDF_TYPE,
                    upload_key=key,
                    sha256=digest,
                    state="uploading",
                    upload_attempt=attempt,
                    upload_deadline=deadline,
                )
                row = (
                    (
                        await db.execute(
                            insert(files)
                            .values(**fields)
                            .on_conflict_do_nothing(
                                index_elements=["tenant_id", "user_id", "upload_key"]
                            )
                            .returning(files)
                        )
                    )
                    .mappings()
                    .first()
                )
                if row:
                    await quota.reserve(db, auth, size)
                    return dict(row), True

    async def _eligible(
        self, db: AsyncConnection, auth: AuthContext, row: Mapping[str, Any]
    ) -> RowMapping:
        await self.store._active_membership(db, auth, lock=True)
        current = (
            (
                await db.execute(
                    sa.select(files)
                    .where(self.store._scope(files, auth), files.c.id == row["id"])
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        if (
            not current
            or current["state"] != "uploading"
            or not current["upload_attempt"]
            or current["upload_attempt"] != row["upload_attempt"]
            or current["upload_deadline"] <= await db.scalar(sa.select(sa.func.clock_timestamp()))
        ):
            raise expired()
        return current

    async def register_object(self, auth: AuthContext, row: Mapping[str, Any]) -> str:
        if not self.objects:
            raise unavailable()
        key = self.objects.new_key()
        async with self.store.transaction() as db:
            current = await self._eligible(db, auth, row)
            await db.execute(
                objects.insert().values(
                    id=current["upload_attempt"],
                    file_id=current["id"],
                    storage_key=key,
                    size_bytes=current["size_bytes"],
                    sha256=current["sha256"],
                    state="writing",
                )
            )
        return key

    async def publish_upload(self, auth: AuthContext, row: Mapping[str, Any], key: str) -> None:
        async with self.store.transaction() as db:
            current = await self._eligible(db, auth, row)
            match = sa.and_(
                objects.c.id == row["upload_attempt"],
                objects.c.file_id == row["id"],
                objects.c.storage_key == key,
                objects.c.size_bytes == current["size_bytes"],
                objects.c.sha256 == current["sha256"],
            )
            for old, new in (("writing", "available"), ("available", "active")):
                if not await db.scalar(
                    objects.update()
                    .where(match, objects.c.state == old)
                    .values(state=new)
                    .returning(objects.c.id)
                ):
                    raise expired()
            if not await db.scalar(
                files.update()
                .where(
                    files.c.id == row["id"], files.c.upload_attempt == row["upload_attempt"], ~due()
                )
                .values(state="ready", upload_attempt=None, upload_deadline=None)
                .returning(files.c.id)
            ):
                raise expired()

    async def store_upload(self, auth: AuthContext, row: Mapping[str, Any], path: Path) -> None:
        data = await disk_call(path.read_bytes)
        key = await self.register_object(auth, row)
        try:
            try:
                await self.objects.put(key, data, row["sha256"])
            except (Unknown, Conflict):
                pass
            (await self.objects.head(key)).verify(ObjectInfo(row["size_bytes"], row["sha256"]))
        except ObjectError:
            raise unavailable() from None
        try:
            await self.publish_upload(auth, row, key)
        except (sa.exc.SQLAlchemyError, OSError):
            async with self.store.engine.connect() as db:
                if not await db.scalar(
                    sa.select(files.c.id)
                    .join(objects)
                    .where(
                        files.c.id == row["id"],
                        files.c.state == "ready",
                        objects.c.id == row["upload_attempt"],
                        objects.c.state == "active",
                    )
                ):
                    raise
