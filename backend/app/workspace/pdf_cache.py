"""Serial read_document borrows. One cache lives exactly as long as one claimed Run generation."""

import hashlib
import logging
from collections import OrderedDict
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from app.db.run_lease import RunLease
from app.workspace.cache_dirs import CacheDirectories, checked, remove_copy
from app.workspace.io import disk_call, unavailable

logger = logging.getLogger(__name__)
_current = ContextVar("pdf_generation", default=None)


@dataclass(frozen=True)
class Copy:
    path: Path
    size: int
    digest: str

    def valid(self, size, digest):
        try:
            if (self.size, self.digest) != (size, digest) or checked(self.path).st_size != size:
                return False
            with self.path.open("rb") as source:
                return hashlib.file_digest(source, "sha256").hexdigest() == digest
        except FileNotFoundError:
            return False


class Generation:
    def __init__(self, directories: CacheDirectories, lease: RunLease, limit: int):
        self.owner = directories
        self.lease = lease
        self.limit = limit
        self.path = directories.directory / f"run-{uuid4().hex}-{lease.token}"
        self.entries: OrderedDict[str, Copy] = OrderedDict()
        self.used = 0
        self.reserved = 0
        self.created = False
        self.borrowed = False
        self.closed = False
        self.unfinished = None

    def _discard(self, key):
        entry = self.entries[key]
        remove_copy(entry.path)
        self.used -= entry.size
        del self.entries[key]

    def _clear_partial(self):
        if self.unfinished:
            part = self.unfinished
            remove_copy(part)
            remove_copy(part.with_suffix(".pdf"))
            self.unfinished = None

    def _prepare(self, key, size, digest):
        if not self.created:
            self.owner.create(self.path)
            self.created = True
        self.owner.check()
        checked(self.path, directory=True)
        self._clear_partial()
        if key in self.entries:
            entry = self.entries[key]
            if entry.valid(size, digest):
                self.entries.move_to_end(key)
                return entry.path
            self._discard(key)
        while self.used + size > self.limit:
            self._discard(next(iter(self.entries)))
        self.reserved = size
        self.unfinished = self.path / (uuid4().hex + ".part")
        return None

    @asynccontextmanager
    async def borrow(self, row, download):
        key, size, digest = row["object_id"], row["size_bytes"], row["sha256"]
        if self.closed or self.borrowed or not key or not 0 < size <= self.limit:
            raise unavailable()
        self.borrowed = True
        try:
            try:
                path = await disk_call(self._prepare, key, size, digest)
                if path is None:
                    part = self.unfinished
                    await download(row, part)
                    path = part.with_suffix(".pdf")
                    await disk_call(part.replace, path)
                    self.entries[key] = Copy(path, size, digest)
                    self.used += size
                    self.unfinished = None
            finally:
                self.reserved = 0
                if self.unfinished:
                    # If unlink fails, the next acquisition must remove it before reserving.
                    try:
                        await disk_call(self._clear_partial)
                    except OSError as exc:
                        logger.warning("Partial PDF cleanup deferred: %s", type(exc).__name__)
            yield path
        finally:
            self.borrowed = False

    async def close(self):
        if self.borrowed:
            raise RuntimeError("Cannot release a borrowed PDF")
        self.closed = True
        self.entries.clear()
        self.used = 0
        if self.created:
            await disk_call(self.owner.release, self.path)


@asynccontextmanager
async def execution(directories, lease, limit):
    generation = Generation(directories, lease, limit)
    token = _current.set(generation)
    try:
        yield
    finally:
        _current.reset(token)
        await generation.close()


def current(lease):
    generation = _current.get()
    if generation is not None and generation.lease != lease:
        raise unavailable()
    return generation
