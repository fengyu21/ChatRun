"""One-shot operator cleanup for a private prefix paired with one primary schema."""

import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from app.db.schema import SCHEMA_REVISION, file_objects
from app.workspace.objects import ConfigurationError, ListedObject, Missing, ObjectStore, S3Objects

DAY = 86400
MAX_DELETE = 100


@asynccontextmanager
async def primary(engine: AsyncEngine):
    async with engine.begin() as db:
        await db.execute(sa.text("SET TRANSACTION READ ONLY"))
        if await db.scalar(sa.text("SELECT pg_is_in_recovery()")) is not False:
            raise RuntimeError("Primary required")
        revisions = await db.scalars(sa.text("SELECT version_num FROM alembic_version"))
        if revisions.all() != [SCHEMA_REVISION]:
            raise RuntimeError("Schema mismatch")
        yield db


async def identity(db):
    result = await db.execute(
        sa.text("""
        SELECT pg_postmaster_start_time(), inet_server_addr(), inet_server_port(),
               current_database(), current_schema(), 'file_objects'::regclass::oid
    """)
    )
    return result.one()


async def registered(engine, keys, expected=None):
    async with primary(engine) as db:
        if expected is not None and await identity(db) != expected:
            raise RuntimeError("Primary changed")
        return set(
            await db.scalars(
                sa.select(file_objects.c.storage_key).where(file_objects.c.storage_key.in_(keys))
            )
        )


async def unregistered(engine, pages, cutoff, expected=None):
    async for page in pages:
        eligible = [item for item in page if item.modified < cutoff]
        if expected is None:
            # Preserve the diagnostic command's per-page output. Deletion checks
            # every occurrence so contradictory identities cannot be collapsed.
            eligible = list({item.key: item for item in eligible}.values())
        if eligible:
            known = await registered(engine, [item.key for item in eligible], expected)
            for item in eligible:
                if item.key not in known:
                    yield item


async def candidates(engine: AsyncEngine, objects: ObjectStore, age: timedelta, page_size: int):
    if age <= timedelta(0):
        raise ValueError("Positive minimum age required")
    async with primary(engine) as db:
        cutoff = await db.scalar(sa.select(sa.func.clock_timestamp())) - age
    async for item in unregistered(engine, objects.pages(page_size), cutoff):
        yield {"candidate": item.key, "last_modified": item.modified.isoformat()}


@dataclass
class Progress:
    phase: str = "preflight"
    candidates: int = 0
    deleted: int = 0
    skipped: int = 0
    unknown: int = 0

    def summary(self, complete):
        return dict(
            vars(self),
            complete=complete,
            unprocessed=self.candidates - self.deleted - self.skipped - self.unknown,
        )


def require_enabled():
    if os.getenv("P1_ORPHAN_DELETE_PAUSED", "0") != "0":
        raise RuntimeError("Deletion paused")


async def clean(
    engine, objects: S3Objects, age: timedelta, page_size: int, limit: int, progress: Progress
):
    require_enabled()
    if age < timedelta(days=1) or type(limit) is not int or not 1 <= limit <= MAX_DELETE:
        raise ValueError("Unsafe deletion parameters")
    async with primary(engine) as db:
        cutoff = await db.scalar(sa.select(sa.func.clock_timestamp())) - age
        expected = await identity(db)
    await objects.require_unversioned()
    pending: dict[str, ListedObject] = {}
    progress.phase = "scan"
    pages = objects.pages(page_size, strict=True)
    async for item in unregistered(engine, pages, cutoff, expected):
        previous = pending.setdefault(item.key, item)
        progress.candidates = len(pending)
        if len(pending) > limit:
            progress.phase = "limit_exceeded"
            raise RuntimeError("Too many candidates")
        if previous != item:
            raise RuntimeError("Conflicting listings")

    # Only ever delete after an exhaustive scan. Reopen a read-only transaction
    # after each HEAD. Keys are immutable and registered before first write.
    for item in pending.values():
        progress.phase = "verify"
        if not await objects.unchanged(item) or await registered(engine, [item.key], expected):
            progress.skipped += 1
            continue
        require_enabled()
        progress.phase = "delete"
        progress.unknown = 1
        try:
            await objects.delete_orphan(item)
        except (ConfigurationError, Missing):
            progress.phase = "rejected"
            progress.unknown = 0
            progress.skipped += 1
            raise
        progress.unknown = 0
        progress.deleted += 1
    progress.phase = "finished"
