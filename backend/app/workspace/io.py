import asyncio
from contextlib import suppress

from anyio import to_thread

MAX_UPLOAD = 10_000_000
MAX_MULTIPART = MAX_UPLOAD + 16_384


class FileError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code = status, code


def unavailable() -> FileError:
    return FileError(503, "file_storage_unavailable", "Workspace storage is unavailable")


async def disk_call(operation, *args):
    # Keep handles alive until the thread returns, even across cancellation.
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
