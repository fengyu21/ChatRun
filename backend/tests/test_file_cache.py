import asyncio
import errno
import hashlib
import os
import site
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest
from app.config import Settings
from app.db.run_lease import RunLease
from app.workspace.cache_dirs import CacheDirectories, sweep
from app.workspace.io import MAX_UPLOAD, FileError
from app.workspace.objects import Unknown
from app.workspace.pdf_cache import current, execution
from app.workspace.pdf_files import PdfFiles
from conftest import ROOT, MemoryObjects

LEASE = RunLease("run", "worker", 1)


def source(objects, key, content):
    objects.data[key] = content
    digest = hashlib.sha256(content).hexdigest()
    return dict(
        object_id=key,
        object_key=key,
        sha256=digest,
        object_sha256=digest,
        size_bytes=len(content),
        object_size=len(content),
    )


def local(root):
    objects = MemoryObjects()
    objects.stream = Mock(wraps=objects.stream)
    return CacheDirectories(root, 1), objects, PdfFiles(Settings(file_root=root), objects)


def test_cache_settings(monkeypatch):
    assert Settings().pdf_cache_bytes == 32 * 1024 * 1024
    with pytest.raises(ValueError):
        Settings(pdf_cache_bytes=MAX_UPLOAD - 1)
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("P1_PDF_CACHE_BYTES", str(MAX_UPLOAD))
    assert Settings.from_env().pdf_cache_bytes == MAX_UPLOAD


async def test_byte_lru_pinning_and_per_lease_isolation(tmp_path):
    dirs, objects, pdf = local(tmp_path)
    a, b, c = [source(objects, k, v) for k, v in [("a", b"aa"), ("b", b"bbb"), ("c", b"ccc")]]
    async with execution(dirs, LEASE, 5):
        cache = current(LEASE)
        paths = {}
        for row in [a, b, a, c]:
            async with pdf.tool_copy(row, LEASE) as path:
                paths[row["object_id"]] = path
                assert path.read_bytes() == objects.data[row["object_key"]]
                with pytest.raises(FileError):
                    async with pdf.tool_copy(b, LEASE):
                        pytest.fail("Borrow while pinned")
                with pytest.raises(RuntimeError):
                    await cache.close()
                with pytest.raises(RuntimeError):
                    dirs.close()
        assert not paths["b"].exists() and paths["a"].exists() and paths["c"].exists()
        assert cache.used == 5 and not cache.reserved and objects.stream.call_count == 3
        with pytest.raises(FileError):
            async with pdf.tool_copy(a, RunLease("run", "worker", 2)):
                pytest.fail("Wrong generation")
    assert not cache.path.exists()
    for lease in (RunLease("run", "worker", 2), RunLease("other", "worker", 1)):
        async with execution(dirs, lease, 5):
            async with pdf.tool_copy(a, lease) as path:
                assert path.parent != cache.path
        assert not path.exists()
    assert objects.stream.call_count == 5
    dirs.close()
    assert not dirs.directory.exists()


async def test_object_change_same_name_tampering_and_missing(tmp_path):
    dirs, objects, pdf = local(tmp_path)
    row = source(objects, "a", b"body") | {"id": "file", "name": "same.pdf"}
    async with execution(dirs, LEASE, 8):
        async with pdf.tool_copy(row, LEASE) as path:
            assert path.read_bytes() == b"body"
        path.write_bytes(b"fake")
        async with pdf.tool_copy(row, LEASE) as path:
            assert path.read_bytes() == b"body"
        path.unlink()
        async with pdf.tool_copy(row, LEASE) as path:
            assert path.read_bytes() == b"body"
        async with pdf.tool_copy(row | {"object_id": "new"}, LEASE) as fresh:
            assert fresh != path
        assert objects.stream.call_count == 4
        with pytest.raises(FileError):
            async with pdf.tool_copy(row | {"object_sha256": "0" * 64}, LEASE):
                pytest.fail("Invalid snapshot")
    dirs.close()


@pytest.mark.parametrize(
    "fault", ["cancel", "stream", "rename", "quota", "digest", "excess", "short"]
)
async def test_failed_fill_releases_bytes(tmp_path, monkeypatch, fault):
    dirs, objects, pdf = local(tmp_path)
    row = source(objects, "a", b"body")
    started = asyncio.Event()
    closed = asyncio.Event()

    @asynccontextmanager
    async def stream(key):
        async def chunks():
            yield b"b"
            started.set()
            if fault == "cancel":
                await asyncio.Event().wait()
            if fault == "stream":
                raise Unknown
            yield {"digest": b"aaa", "excess": b"ody!", "short": b""}.get(fault, b"ody")

        try:
            yield chunks()
        finally:
            closed.set()

    def fail(*args):
        raise OSError("disk failure")

    async with execution(dirs, LEASE, 4):
        cache = current(LEASE)

        async def read():
            async with pdf.tool_copy(row, LEASE):
                pytest.fail("invalid copy accepted")

        with monkeypatch.context() as patch:
            patch.setattr(objects, "stream", stream)
            if fault == "rename":
                patch.setattr(Path, "replace", fail)
            if fault == "quota":
                original = Path.open

                def no_space(self, *args, **kwargs):
                    if self.suffix == ".part":
                        raise OSError(errno.ENOSPC, "no space")
                    return original(self, *args, **kwargs)

                patch.setattr(Path, "open", no_space)
            task = asyncio.create_task(read())
            if fault == "cancel":
                await asyncio.wait_for(started.wait(), 3)
                assert cache.reserved == 4 and not cache.entries
                task.cancel()
            with pytest.raises(
                asyncio.CancelledError if fault == "cancel" else (FileError, OSError)
            ):
                await task
        if fault != "quota":
            assert closed.is_set()
        assert cache.used == cache.reserved == 0 and not cache.entries
        if cache.created:
            assert not list(cache.path.iterdir())
        async with pdf.tool_copy(row, LEASE) as path:
            assert path.read_bytes() == b"body"
    dirs.close()


async def test_failed_unlink_counts_bytes_and_cleanup_retries(tmp_path, monkeypatch):
    dirs, objects, pdf = local(tmp_path)
    a = source(objects, "a", b"abcd")
    b = source(objects, "b", b"x")
    async with execution(dirs, LEASE, 4):
        cache = current(LEASE)
        async with pdf.tool_copy(a, LEASE) as path:
            pass
        unlink = Path.unlink

        def denied(self, *args, **kwargs):
            if self == path:
                raise PermissionError
            return unlink(self, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", denied)
        with pytest.raises(PermissionError):
            async with pdf.tool_copy(b, LEASE):
                pytest.fail("Eviction did not free space")
        assert cache.used == 4 and not cache.reserved and objects.stream.call_count == 1
    assert path.exists()
    monkeypatch.undo()
    dirs.maintain()
    assert not path.exists()
    dirs.close()


def test_sweep_preserves_unowned_paths_and_links(tmp_path):
    dirs = CacheDirectories(tmp_path, 1)
    path = dirs.directory / ("run-" + "a" * 32 + "-1")
    dirs.create(path)
    outside = tmp_path / "request"
    outside.mkdir()
    target = outside / ("a" * 32 + ".pdf")
    target.write_bytes(b"api")
    link = dirs.root / ("worker-" + "b" * 32)
    inner = dirs.directory / ("run-" + "c" * 32 + "-2")
    for name in (link, inner):
        if os.name == "nt":
            import _winapi

            _winapi.CreateJunction(str(outside), str(name))
        else:
            name.symlink_to(outside, target_is_directory=True)
    unrelated = dirs.root / "another-app"
    unrelated.mkdir()
    (unrelated / "keep").touch()
    dirs._handle.close()
    sweep(dirs.root, 0)
    assert target.read_bytes() == b"api" and (unrelated / "keep").exists()
    assert link.exists() and inner.exists()


async def spawn(mode, root):
    paths = [str(ROOT / "backend")]
    executable = sys.executable
    if os.name == "nt" and sys.prefix != sys.base_prefix:
        executable = sys._base_executable
        paths.extend(site.getsitepackages([sys.prefix]))
    return await asyncio.create_subprocess_exec(
        executable,
        str(ROOT / "backend/tests/r14_cache_probe.py"),
        mode,
        str(root),
        env=os.environ | {"PYTHONPATH": os.pathsep.join(paths), "PYTHON_DOTENV_DISABLED": "1"},
    )


async def scan(root):
    child = await spawn("scan", root)
    assert await asyncio.wait_for(child.wait(), 10) == 0


async def wait_for_file(path):
    async with asyncio.timeout(12):
        while not path.exists():  # noqa: ASYNC110
            await asyncio.sleep(0.025)


@pytest.mark.parametrize("mode", ["hold", "child"])
async def test_kill_owner_while_scanners_compete(tmp_path, mode):
    data = b"PDF" * 65536
    (tmp_path / "fixture").write_bytes(data)
    owner = await spawn(mode, tmp_path)
    try:
        await wait_for_file(tmp_path / ("reading" if mode == "child" else "active"))
        pdf = Path((tmp_path / "active").read_text())
        await scan(tmp_path)
        assert await asyncio.to_thread(pdf.exists)
        owner.kill()
        await owner.wait()
        if mode == "child":
            await scan(tmp_path)
            assert await asyncio.to_thread(pdf.exists)
            (tmp_path / "go").touch()
            await wait_for_file(tmp_path / "bytes")
            assert (tmp_path / "bytes").read_bytes() == data
        await asyncio.gather(scan(tmp_path), scan(tmp_path))
        assert not pdf.parent.parent.exists()
    finally:
        (tmp_path / "go").touch()
        if owner.returncode is None:
            owner.kill()
            await owner.wait()


def test_recent_and_unmarked_instances_are_not_reaped(tmp_path):
    dirs = CacheDirectories(tmp_path, 3600)
    generation = dirs.directory / ("run-" + "a" * 32 + "-9")
    dirs.create(generation)
    dirs._handle.close()
    sweep(dirs.root, 3600)
    assert generation.exists()
    sweep(dirs.root, 0)
    assert not dirs.directory.exists()
    for i in ("1", "2"):
        foreign = dirs.root / ("worker-" + i * 32)
        foreign.mkdir()
        if i == "2":
            (foreign / "owner.lock").write_bytes(b"not a cache instance")
        copy = foreign / generation.name
        copy.mkdir()
        sentinel = copy / ("1" * 32 + ".pdf")
        sentinel.write_bytes(b"untouched")
        sweep(dirs.root, 0)
        assert sentinel.read_bytes() == b"untouched"


async def test_stream_cancel_survives_deferred_partial_cleanup(tmp_path, monkeypatch):
    dirs, objects, pdf = local(tmp_path)
    row = source(objects, "a", b"body")
    started = asyncio.Event()

    @asynccontextmanager
    async def blocked(key):
        async def chunks():
            yield b"b"
            started.set()
            await asyncio.Event().wait()

        yield chunks()

    def denied(path):
        raise PermissionError

    async with execution(dirs, LEASE, 4):
        generation = current(LEASE)

        async def load():
            async with pdf.tool_copy(row, LEASE):
                pytest.fail("Unexpected hit")

        with monkeypatch.context() as patch:
            patch.setattr(objects, "stream", blocked)
            patch.setattr("app.workspace.pdf_cache.remove_copy", denied)
            task = asyncio.create_task(load())
            await asyncio.wait_for(started.wait(), 3)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert generation.reserved == generation.used == 0
            with pytest.raises(PermissionError):
                await load()
        async with pdf.tool_copy(row, LEASE) as path:
            assert list(path.parent.iterdir()) == [path]
    dirs.close()


@pytest.mark.parametrize("end", ["cancel", "lease", "timeout", "error"])
async def test_execution_releases_copy_after_authorized_borrow_exits(tmp_path, end):
    from app.db.run_lease import LeaseLost

    dirs, objects, pdf = local(tmp_path)
    row = source(objects, "a", b"data")
    failure = dict(
        cancel=asyncio.CancelledError, lease=LeaseLost, timeout=TimeoutError, error=ValueError
    )[end]
    with pytest.raises(failure):
        async with execution(dirs, LEASE, 4):
            async with pdf.tool_copy(row, LEASE) as path:
                raise failure
    assert current(LEASE) is None and not path.parent.exists()
    dirs.close()


async def test_worker_handoff_releases_cache_before_expiring_lease(tmp_path, monkeypatch):
    from dataclasses import replace

    from app.contracts import ModelResponse, ToolCall
    from app.worker import running_worker
    from conftest import StubModel, conversation, headers, running_app, submit_with_headers
    from test_file_upload_http import paper, pdf_upload

    entered = asyncio.Event()

    class Hold(StubModel):
        async def complete(self, request):
            if request.tool_results:
                assert request.tool_results[0].result["pages"][0]["text"] == "handoff"
                entered.set()
                await asyncio.Event().wait()
            return ModelResponse(
                tool_calls=[ToolCall(id="read", name="read_document", arguments={"file_id": fid})]
            )

    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        settings = replace(store.workspace.settings, shutdown_timeout=0.1)
        fid = (await pdf_upload(client, paper("handoff"))).json()["id"]
        response = await submit_with_headers(
            client, await conversation(client), "read", headers(), attachment_ids=[fid]
        )
        rid = response.json()["run_id"]
        handoff = store.relinquish_lease
        expired = []

        async def check(lease):
            assert not list(settings.file_root.rglob("*.pdf"))
            result = await handoff(lease)
            expired.append((lease.run_id, result))
            return result

        monkeypatch.setattr(store, "relinquish_lease", check)
        async with running_worker(store, settings, model=Hold()) as worker:
            await asyncio.wait_for(entered.wait(), 8)
            assert len(list(worker.cache_dirs.directory.rglob("*.pdf"))) == 1
        assert expired == [(rid, True)]
        assert not worker.cache_dirs.directory.exists()
