"""Bounded temporary PDF copies and isolated parsing."""

import asyncio
import hashlib
import json
import os
import sys
from collections.abc import AsyncIterator, Mapping
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, BinaryIO

from app.config import Settings
from app.workspace import pdf_cache
from app.workspace.cache_dirs import lock_input
from app.workspace.io import MAX_UPLOAD, FileError, disk_call, unavailable
from app.workspace.objects import ObjectError, ObjectStore


class PdfFiles:
    def __init__(self, settings: Settings, objects: ObjectStore | None):
        self.settings = settings
        self.objects = objects
        self.root = settings.file_root.absolute()
        self.parsers = asyncio.Semaphore(settings.pdf_slots)
        self.download_slots = asyncio.Semaphore(settings.download_slots)

    @asynccontextmanager
    async def temporary_pdf(self) -> AsyncIterator[Path]:
        await disk_call(self.root.mkdir, 0o700, True, True)
        stack = ExitStack()
        try:
            name = await disk_call(lambda: stack.enter_context(TemporaryDirectory(dir=self.root)))
            yield Path(name) / "document.pdf"
        finally:
            await disk_call(stack.close)

    @asynccontextmanager
    async def open_copy(self, path: Path, mode: str = "xb") -> AsyncIterator[BinaryIO]:
        stack = ExitStack()
        try:
            yield await disk_call(lambda: stack.enter_context(path.open(mode)))
        finally:
            await disk_call(stack.close)

    @asynccontextmanager
    async def local_copy(self, row: Mapping[str, Any]) -> AsyncIterator[Path]:
        self._validate(row)
        async with self.temporary_pdf() as path:
            await self.download(row, path)
            yield path

    @asynccontextmanager
    async def tool_copy(self, row, lease):
        self._validate(row)
        generation = pdf_cache.current(lease)
        source = generation.borrow(row, self.download) if generation else self.local_copy(row)
        async with source as path:
            yield path

    def _validate(self, row):
        expected = row["sha256"] or row["artifact_sha256"]
        if (
            not self.objects
            or not row["object_key"]
            or not 0 < row["size_bytes"] <= MAX_UPLOAD
            or row["object_sha256"] != expected
            or row["object_size"] != row["size_bytes"]
        ):
            raise unavailable()
        return expected

    async def download(self, row, path):
        try:
            async with asyncio.timeout(self.settings.download_timeout):
                async with self.download_slots:
                    await self._download(row, path)
        except TimeoutError:
            raise unavailable() from None

    async def _download(self, row, path):
        expected = self._validate(row)
        digest = hashlib.sha256()
        count = 0
        try:
            async with asyncio.timeout(self.settings.download_timeout):
                async with self.open_copy(path) as output:
                    async with self.objects.stream(row["object_key"]) as chunks:
                        async for chunk in chunks:
                            count += len(chunk)
                            if count > row["size_bytes"]:
                                raise unavailable()
                            digest.update(chunk)
                            await disk_call(output.write, chunk)
                if count != row["size_bytes"] or digest.hexdigest() != expected:
                    raise unavailable()
        except (ObjectError, OSError):
            raise unavailable() from None

    async def parse(
        self, path: Path, start: int = 0, end: int = 0, limit: int = 0
    ) -> dict[str, Any]:
        async with self.parsers:
            async with self.open_copy(path, "rb") as source:
                await disk_call(lock_input, source)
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
