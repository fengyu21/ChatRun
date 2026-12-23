"""Local worker ownership. Only the short registration and retirement steps share a root lock."""

import logging
import os
import re
import stat
from contextlib import contextmanager, suppress
from pathlib import Path
from threading import Lock
from time import monotonic, sleep, time
from uuid import uuid4

logger = logging.getLogger(__name__)
INSTANCE = re.compile(r"worker-[0-9a-f]{32}")
GENERATION = re.compile(r"run-[0-9a-f]{32}-[0-9]+")
COPY = re.compile(r"[0-9a-f]{32}\.(?:pdf|part)")
MARKER = "owner.lock"


def checked(path: Path, *, directory=False):
    info = path.lstat()
    if getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT or not (
        stat.S_ISDIR(info.st_mode)
        if directory
        else stat.S_ISREG(info.st_mode) and info.st_nlink == 1
    ):
        raise OSError("Unexpected cache entry")
    return info


def lock_input(source):
    # Windows' ordinary read handle denies FILE_SHARE_DELETE. On Unix the inherited
    # open file description retains this lock until the last close. Never call LOCK_UN.
    if os.name != "nt":
        import fcntl

        fcntl.flock(source, fcntl.LOCK_SH | fcntl.LOCK_NB)


def _exclusive(handle):
    if os.name == "nt":
        import msvcrt

        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl

        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _lock(path, mode):
    if mode != "xb+":
        try:
            checked(path)
        except FileNotFoundError:
            if mode != "ab+":
                raise
    handle = path.open(mode)
    try:
        if mode == "xb+":
            handle.write(path.parent.name.encode("ascii"))
            handle.flush()
        _exclusive(handle)
        if mode == "rb+":
            handle.seek(0)
            expected = path.parent.name.encode("ascii")
            if handle.read(len(expected) + 1) != expected:
                raise OSError("Unknown cache owner")
        if not os.path.samestat(checked(path), os.fstat(handle.fileno())):
            raise OSError("Changed cache lock")
        return handle
    except BaseException:
        handle.close()
        raise


@contextmanager
def _registry(root, *, wait=False):
    checked(root.parent, directory=True)
    checked(root, directory=True)
    deadline = monotonic() + 0.5
    while True:
        try:
            handle = _lock(root / "registry.lock", "ab+")
            break
        except (PermissionError, BlockingIOError):
            if not wait or monotonic() >= deadline:
                raise
            sleep(0.01)
    with handle:
        yield


def remove_copy(path: Path):
    if not COPY.fullmatch(path.name):
        raise OSError("Unexpected cache file")
    try:
        for parent in (path.parents[3], path.parents[2], path.parents[1], path.parent):
            checked(parent, directory=True)
        checked(path)
        if os.name == "nt":
            path.unlink()
        else:
            with path.open("rb") as source:
                _exclusive(source)
                path.unlink()
    except FileNotFoundError:
        pass


def _remove_generation(path):
    if not GENERATION.fullmatch(path.name):
        raise OSError("Unexpected generation")
    checked(path.parent.parent, directory=True)
    checked(path.parent, directory=True)
    checked(path, directory=True)
    for child in path.iterdir():
        remove_copy(child)
    path.rmdir()


def _retire(directory, handle):
    # While an instance lock exists, only its holder may touch payloads. On Windows
    # closing before unlink is mandatory, so serialize that gap with registration.
    try:
        with _registry(directory.parent):
            checked(directory, directory=True)
            marker = directory / MARKER
            if not os.path.samestat(checked(marker), os.fstat(handle.fileno())):
                return
            handle.close()
            marker.unlink()
            directory.rmdir()
    finally:
        handle.close()


def sweep(root: Path, min_age: float):
    try:
        checked(root.parent, directory=True)
        checked(root, directory=True)
        entries = list(root.iterdir())
    except FileNotFoundError:
        return
    for directory in entries:
        if not INSTANCE.fullmatch(directory.name):
            continue
        try:
            with _registry(root):
                if time() - checked(directory, directory=True).st_mtime < min_age:
                    continue
                # Never create a missing marker on a path discovered by scanning.
                handle = _lock(directory / MARKER, "rb+")
            with handle:
                for child in directory.iterdir():
                    if child.name != MARKER:
                        _remove_generation(child)
                _retire(directory, handle)
        except OSError:
            # Busy instance, inherited PDF descriptor, unknown entry or changed identity.
            continue


class CacheDirectories:
    def __init__(self, file_root: Path, min_age: float):
        self.root = file_root.absolute() / ".worker-pdf-v1"
        self.directory = self.root / ("worker-" + uuid4().hex)
        self.min_age = min_age
        self._mutex = Lock()
        self._handle = None
        self._pending = set()
        self._active = set()
        self._next_scan = 0.0

    def create(self, path):
        with self._mutex:
            if path.parent != self.directory or not GENERATION.fullmatch(path.name):
                raise OSError("Invalid cache generation path")
            if self._handle is None:
                self.root.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                checked(self.root.parent, directory=True)
                self.root.mkdir(mode=0o700, exist_ok=True)
                with _registry(self.root, wait=True):
                    self.directory.mkdir(mode=0o700)
                    try:
                        self._handle = _lock(self.directory / MARKER, "xb+")
                    except OSError:
                        with suppress(OSError):
                            self.directory.rmdir()
                        raise
            self.check()
            path.mkdir(mode=0o700)
            self._active.add(path)

    def check(self):
        for path in (self.root.parent, self.root, self.directory):
            checked(path, directory=True)
        if not self._handle or not os.path.samestat(
            checked(self.directory / MARKER), os.fstat(self._handle.fileno())
        ):
            raise OSError("Instance no longer owned")

    def release(self, path):
        with self._mutex:
            if path not in self._active and path not in self._pending:
                return
            self._active.discard(path)
            try:
                self.check()
                _remove_generation(path)
            except FileNotFoundError:
                self._pending.discard(path)
            except OSError as exc:
                self._pending.add(path)
                logger.warning("Cache cleanup deferred: %s", type(exc).__name__)
            else:
                self._pending.discard(path)

    def maintain(self):
        with self._mutex:
            pending = list(self._pending)
        for directory in pending:
            self.release(directory)
        if monotonic() >= self._next_scan:
            self._next_scan = monotonic() + 60
            sweep(self.root, self.min_age)

    def close(self):
        if self._active:
            raise RuntimeError("Cache still in use")
        for directory in list(self._pending):
            self.release(directory)
        if self._handle:
            try:
                self.check()
                if not self._pending:
                    _retire(self.directory, self._handle)
            except OSError as exc:
                logger.warning("Instance cleanup deferred: %s", type(exc).__name__)
            finally:
                self._handle.close()
                self._handle = None
