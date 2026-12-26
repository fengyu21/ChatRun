"""Retire failed upload and report attempts and refund the final reservation under the file lock."""

import logging
from datetime import timedelta
from time import monotonic

import sqlalchemy as sa
from sqlalchemy.engine import Row
from sqlalchemy.ext.asyncio import AsyncConnection

from app.db import quota
from app.db.schema import file_objects as objects
from app.db.schema import files
from app.db.store import Store
from app.workspace.objects import ObjectStore

logger = logging.getLogger(__name__)
BATCH = 32
RETRY_SECONDS = 5
DELETE_CLAIM_SECONDS = 60


def due() -> sa.ColumnElement[bool]:
    return sa.or_(
        files.c.upload_deadline.is_(None), files.c.upload_deadline <= sa.func.clock_timestamp()
    )


async def retire(db: AsyncConnection, file_id: str) -> None:
    # The locked parent excludes publication and new attempts for this file.
    await db.execute(
        objects.update()
        .where(objects.c.file_id == file_id, objects.c.state.in_(("writing", "available")))
        .values(state="cleanup")
    )


async def finish_empty(db: AsyncConnection, file_id: str) -> None:
    if not await db.scalar(sa.select(objects.c.id).where(objects.c.file_id == file_id)):
        await quota.release_deleted(
            db,
            files,
            sa.and_(
                files.c.id == file_id,
                sa.or_(
                    files.c.state == "deleted",
                    sa.and_(files.c.state == "uploading", files.c.upload_attempt.is_(None)),
                ),
            ),
        )


class ObjectCleanup:
    def __init__(self, store: Store, objects: ObjectStore | None):
        self.store = store
        self.objects = objects
        self._cursor: dict[str, str] = {}
        self._retry: dict[str, float] = {}

    async def _batch(self, query, column, queue: str | None):
        """Rotate past locked or broken rows. Targeted requests never advance a worker scan."""
        query = query.order_by(column).limit(BATCH)
        cursor = self._cursor.get(queue) if queue else None
        async with self.store.engine.connect() as db:
            rows = (await db.execute(query.where(column > cursor) if cursor else query)).all()
            if cursor and not rows:
                rows = (await db.execute(query)).all()
        if queue:
            if len(rows) == BATCH:
                self._cursor[queue] = rows[-1].id
            else:
                self._cursor.pop(queue, None)
        return rows

    async def _sweep_files(self, kind: str, file_ids: list[str] | None = None):
        empty = ~sa.exists().where(objects.c.file_id == files.c.id)
        if kind == "upload":
            condition = sa.and_(
                files.c.state == "uploading",
                due(),
                sa.or_(files.c.upload_attempt.is_not(None), empty),
            )
        else:
            condition = sa.and_(files.c.state == "deleted", empty)
        query = sa.select(files.c.id).where(condition)
        if file_ids is not None:
            query = query.where(files.c.id.in_(file_ids))
        queue = "files:" + kind if file_ids is None else None
        for (fid,) in await self._batch(query, files.c.id, queue):
            if self._retry.get(fid, 0) > monotonic():
                continue
            self._retry.pop(fid, None)
            try:
                if kind == "upload":
                    await self.invalidate(file_id=fid)
                else:
                    async with self.store.transaction() as db:
                        locked = await db.scalar(
                            sa.select(files.c.id)
                            .where(files.c.id == fid, files.c.state == "deleted")
                            .with_for_update(skip_locked=True)
                        )
                        if locked:
                            await finish_empty(db, locked)
            except Exception as exc:
                # No object row on which to store cleanup_after. Keep only a bounded hint.
                if len(self._retry) >= 4 * BATCH:
                    self._retry.pop(next(iter(self._retry)))
                self._retry[fid] = monotonic() + RETRY_SECONDS
                logger.warning("File cleanup deferred: %s", type(exc).__name__)

    async def invalidate(
        self, attempt: str | None = None, *, file_id: str | None = None
    ) -> str | None:
        async with self.store.transaction() as db:
            match = files.c.upload_attempt == attempt if attempt else files.c.id == file_id
            locked = await db.scalar(
                sa.select(files.c.id)
                .where(match, files.c.state == "uploading")
                .with_for_update(skip_locked=not attempt)
            )
            if not locked:
                return
            updated = await db.scalar(
                files.update()
                .where(files.c.id == locked, match if attempt else due())
                .values(upload_attempt=None, upload_deadline=None)
                .returning(files.c.id)
            )
            if updated:
                await retire(db, locked)
                await finish_empty(db, locked)
            return updated

    async def _remove_object(self, record: Row) -> None:
        if not self.objects or record.state != "cleanup":
            return
        await self.objects.delete(record.storage_key)
        async with self.store.transaction() as db:
            locked = await db.scalar(
                sa.select(files.c.id).where(files.c.id == record.file_id).with_for_update()
            )
            if not locked:
                return
            removed = await db.scalar(
                objects.delete()
                .where(
                    objects.c.id == record.id,
                    objects.c.file_id == locked,
                    objects.c.storage_key == record.storage_key,
                    objects.c.state == "cleanup",
                )
                .returning(objects.c.id)
            )
            if removed:
                await finish_empty(db, locked)

    async def collect_uploads(self, attempt: str | None = None) -> None:
        if attempt:
            await self.invalidate(attempt)
        else:
            await self._sweep_files("upload")
        await self._collect("upload", attempt=attempt)

    async def collect_deleted(self, file_ids: list[str] | None = None) -> None:
        if file_ids == []:
            return
        await self._sweep_files("artifact", file_ids)
        await self._collect("artifact", file_ids=file_ids)

    async def _claim_delete(self, record: Row):
        # Claim immediately before I/O so slow siblings do not age a whole batch.
        # An expired claim may cause a duplicate DELETE, which remains idempotent.
        async with self.store.engine.begin() as db:
            return await db.scalar(
                objects.update()
                .where(
                    objects.c.id == record.id,
                    objects.c.storage_key == record.storage_key,
                    objects.c.state == "cleanup",
                    sa.or_(
                        objects.c.cleanup_after.is_(None),
                        objects.c.cleanup_after <= sa.func.clock_timestamp(),
                    ),
                )
                .values(
                    cleanup_after=sa.func.clock_timestamp()
                    + timedelta(seconds=DELETE_CLAIM_SECONDS)
                )
                .returning(objects.c.cleanup_after)
            )

    async def _collect(
        self, kind: str, *, attempt: str | None = None, file_ids: list[str] | None = None
    ) -> None:
        if self.objects is None:
            return
        query = (
            sa.select(objects)
            .join(files)
            .where(
                files.c.kind == kind,
                objects.c.state == "cleanup",
                sa.or_(
                    objects.c.cleanup_after.is_(None),
                    objects.c.cleanup_after <= sa.func.clock_timestamp(),
                ),
            )
        )
        if file_ids is not None:
            query = query.where(files.c.id.in_(file_ids))
        if attempt:
            query = query.where(objects.c.id == attempt)
        queue = "objects:" + kind if file_ids is None and not attempt else None
        records = await self._batch(query, objects.c.id, queue)
        for record in records:
            try:
                claim = await self._claim_delete(record)
            except Exception as exc:
                logger.warning("Object cleanup claim deferred: %s", type(exc).__name__)
                continue
            if claim is None:
                continue
            try:
                await self._remove_object(record)
            except Exception as exc:
                logger.warning("Object cleanup deferred: %s", type(exc).__name__)
                try:
                    async with self.store.transaction() as db:
                        await db.execute(
                            objects.update()
                            .where(
                                objects.c.id == record.id,
                                objects.c.state == "cleanup",
                                objects.c.cleanup_after == claim,
                            )
                            .values(
                                cleanup_after=sa.func.clock_timestamp()
                                + timedelta(seconds=RETRY_SECONDS)
                            )
                        )
                except Exception as retry_error:
                    logger.warning("Cleanup backoff failed: %s", type(retry_error).__name__)
