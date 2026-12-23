import asyncio
import ctypes
import hashlib
import json
import os
import signal
import site
import socket
import subprocess
import sys
from collections import Counter, defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import sqlalchemy as sa
import uvicorn
from app.auth import FakeIdentity
from app.auth_api import COOKIE_PREFIX
from app.db import quota
from app.db.schema import file_objects, files, runs, schedules, task_proposals
from app.db.store import Store
from app.workspace.objects import Missing, S3Config, open_objects
from app.workspace.storage import Workspace
from conftest import (
    FIXTURE_PASSWORD,
    ROOT,
    TEST_ORIGIN,
    auth,
    chat_chunk,
    conversation,
    database_settings,
    headers,
    seed_login_credentials,
    submit,
    wait_run,
)
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from r04_fixtures import redis_container as redis_container
from r04_fixtures import requires_redis
from test_p1_documents import run_events
from test_p1_schedules import create
from test_p31_tasks import act, legacy_form_draft

pytestmark = pytest.mark.skipif(
    os.getenv("P32_PROCESS_ACCEPTANCE") != "1",
    reason="Set P32_PROCESS_ACCEPTANCE=1 for process tests",
)
LEASE = 2.2
REPORT = "# P3.2 fixture report\n"


class Upstream:
    def __init__(self):
        self.started = defaultdict(asyncio.Event)
        self.release = defaultdict(asyncio.Event)
        self.calls = Counter()
        self.report_markers = {"restart", "stale-report"}
        self.proposal_markers = {"stale-proposal", "renew-ack", "renew-lost"}
        self.waiting = {
            "restart",
            "parallel",
            "u2",
            "schedule",
            "busy",
            "within-grace",
            "beyond-grace",
            "renew-ack",
            "renew-lost",
        }

    async def complete(self, request: Request):
        body = await request.json()
        prompt = [item["content"] for item in body["messages"] if item["role"] == "user"]
        marker = next(text.rsplit("P32 ", 1)[1] for text in reversed(prompt) if "P32 " in text)
        self.calls[marker] += 1
        has_result = any(item["role"] == "tool" for item in body["messages"])

        async def stream():
            def frame(**chunk):
                return "data: " + json.dumps(chat_chunk(**chunk)) + "\n\n"

            if not has_result and marker in self.report_markers | self.proposal_markers:
                if marker.startswith("renew"):
                    self.started[marker].set()
                    await self.release[marker].wait()
                if marker in self.report_markers:
                    name, args = "create_report", {"title": marker, "markdown": REPORT}
                else:
                    name, args = (
                        "create_task",
                        {
                            "title": marker,
                            "instruction": "Read the synthetic fixture.",
                            "mode": "immediate",
                        },
                    )
                yield frame(
                    delta={
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "test-tool",
                                "type": "function",
                                "function": {"name": name, "arguments": json.dumps(args)},
                            }
                        ]
                    }
                )
                yield frame(finish="tool_calls")
            else:
                self.started[marker].set()
                if marker.startswith("pre-output-"):
                    await self.release[marker].wait()
                yield frame(delta={"content": f"Started {marker}. "})
                if marker in self.waiting:
                    await self.release[marker].wait()
                yield frame(delta={"content": "Finished."})
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")


async def until(predicate, description, *, seconds=9):
    try:
        async with asyncio.timeout(seconds):
            while True:
                if value := await predicate():
                    return value
                await asyncio.sleep(0.025)
    except TimeoutError as exc:
        raise AssertionError(description) from exc


@asynccontextmanager
async def upstream_server(upstream, *, search=None):
    api = FastAPI()
    api.post("/v1/chat/completions")(upstream.complete)
    if search is not None:
        api.post("/search")(search)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(api, log_config=None, access_log=False, ws="none"))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:  # noqa: ASYNC110
                    await asyncio.sleep(0.02)
            yield f"http://127.0.0.1:{port}/v1"
        finally:
            for gate in upstream.release.values():
                gate.set()
            server.should_exit = True
            await asyncio.wait_for(task, timeout=8)


@dataclass
class Child:
    process: asyncio.subprocess.Process
    log: Path
    suspended: bool = False

    def pause(self):
        suspend(self.process.pid, True)
        self.suspended = True

    def resume(self):
        if self.suspended:
            suspend(self.process.pid, False)
            self.suspended = False

    def stop(self):
        self.process.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)

    async def kill(self):
        if self.process.returncode is None:
            self.resume()
            self.process.kill()
        await asyncio.wait_for(self.process.wait(), 8)


def suspend(pid, pause):
    if os.name != "nt":
        os.kill(pid, signal.SIGSTOP if pause else signal.SIGCONT)
        return
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = (ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong)
    kernel.OpenProcess.restype = ctypes.c_void_p
    kernel.CloseHandle.argtypes = (ctypes.c_void_p,)
    handle = kernel.OpenProcess(0x0800, False, pid)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        ntdll = ctypes.WinDLL("ntdll")
        operation = ntdll.NtSuspendProcess if pause else ntdll.NtResumeProcess
        operation.argtypes = (ctypes.c_void_p,)
        status = operation(handle)
        if status:
            raise OSError(
                f"Could not {'suspend' if pause else 'resume'} fixture pid={pid}: {status}"
            )
    finally:
        kernel.CloseHandle(handle)


class ProcessHarness:
    probe_file = "p32_worker_probe.py"

    def __init__(self, settings, directory, upstream_url):
        self.store = Store(settings.database_url, settings.database_schema)
        self.store.workspace = Workspace(self.store, settings)
        self.directory = directory
        self.children = []
        self.login_cookies = {}
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]
        self.client = httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{self.port}",
            trust_env=False,
            timeout=12,
            event_hooks={"request": [self.fixture_identity]},
        )
        python_paths = [str(ROOT / "backend")]
        self.python = sys.executable
        if os.name == "nt" and sys.prefix != sys.base_prefix:
            # The venv launcher starts a second PID. Run the interpreter in the process we control.
            self.python = sys._base_executable
            python_paths.extend(site.getsitepackages([sys.prefix]))
        self.env = os.environ | {
            "PYTHONPATH": os.pathsep.join(python_paths),
            "PYTHONIOENCODING": "utf-8",
            "DATABASE_URL": settings.database_url,
            "P0_DATABASE_SCHEMA": settings.database_schema,
            "P1_FILE_ROOT": str(settings.file_root),
            "OPENAI_BASE_URL": upstream_url,
            "OPENAI_MODEL": "p32-fixture",
            "OPENAI_API_KEY": "fixture-key",
            "TAVILY_API_KEY": "",
            "P0_MODEL_TIMEOUT": "30",
            "P04_REDIS_URL": settings.redis_url,
            "P1_SCHEDULE_SCAN_INTERVAL": "0.06",
            "P32_LEASE_SECONDS": str(LEASE),
            "P32_LEASE_HEARTBEAT": "0.25",
            "P32_WORKER_CONCURRENCY": "1",
            "P32_WORKER_POLL": "0.04",
            "P32_DB_TIMEOUT": "0.7",
            "P32_SHUTDOWN_GRACE": "1",
            "P32_PROBE_DIR": str(directory),
            "NO_PROXY": "127.0.0.1,localhost",
            "P41_PUBLIC_ORIGINS": TEST_ORIGIN,
            "P41_COOKIE_SECURE": "0",
        }

        self.env = {key: value for key, value in self.env.items() if not key.startswith("P1_S3_")}
        self.env["PYTHON_DOTENV_DISABLED"] = "1"
        self.s3 = None
        if os.getenv("R13_TEST_BUCKET"):
            config = self.s3 = S3Config(
                "http://127.0.0.1:" + str(int(os.environ["R11_PORT"])),
                os.environ["R13_TEST_BUCKET"],
                "r13/" + uuid4().hex + "/",
                os.environ["R11_ACCESS"],
                os.environ["R11_SECRET"],
            )
            assert config.bucket.startswith("r13-test-")
            self.env.update(
                P1_S3_ENDPOINT=config.endpoint,
                P1_S3_BUCKET=config.bucket,
                P1_S3_PREFIX=config.prefix,
                P1_S3_ACCESS_KEY=config.access_key,
                P1_S3_SECRET_KEY=config.secret_key,
            )

    async def object_key(self, fid, state="active"):
        async with self.store.engine.connect() as db:
            key = (
                await db.scalars(
                    sa.select(file_objects.c.storage_key).where(
                        file_objects.c.file_id == fid, file_objects.c.state == state
                    )
                )
            ).one()
        assert key.startswith(self.s3.prefix)
        return key

    async def read_object(self, key):
        async with open_objects(self.s3) as objects:
            try:
                async with objects.stream(key) as chunks:
                    return b"".join([chunk async for chunk in chunks])
            except Missing:
                return None

    async def damage_object(self, key, data):
        assert key.startswith(self.s3.prefix)
        async with open_objects(self.s3) as objects:
            await objects.delete(key)
            if data is not None:
                await objects.put(key, data, hashlib.sha256(data).hexdigest())

    async def fixture_identity(self, request):
        user = request.headers.pop("X-Demo-User", None)
        if user is not None:
            cookie, tenant_id = self.login_cookies[user]
            request.headers["Cookie"] = cookie
            request.headers["X-Expected-Tenant"] = tenant_id
            request.headers["X-Expected-User"] = user

    async def login_fixtures(self):
        await seed_login_credentials(self.store)
        origin = {"Origin": TEST_ORIGIN}
        for user, context in FakeIdentity().identities.items():
            response = await self.client.post(
                "/auth/login",
                json={
                    "username": user,
                    "password": FIXTURE_PASSWORD,
                },
                headers=origin,
            )
            assert response.status_code == 200, response.text
            if response.json()["tenant_id"] != context.tenant_id:
                switched = await self.client.post(
                    "/auth/tenant",
                    json={"tenant_id": context.tenant_id},
                    headers=origin,
                )
                assert switched.status_code == 200, switched.text
            (name,) = [name for name in self.client.cookies if name.startswith(COOKIE_PREFIX)]
            self.login_cookies[user] = (f"{name}={self.client.cookies[name]}", context.tenant_id)
            self.client.cookies.clear()

    async def spawn(self, name, *args, **overrides):
        log = self.directory / f"{name}.log"
        flags = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {}
        with log.open("wb") as stream:
            process = await asyncio.create_subprocess_exec(
                self.python,
                *args,
                cwd=str(ROOT),
                env=self.env
                | overrides
                | {"P1_FILE_ROOT": str(self.directory / "workspaces" / name)},
                stdout=stream,
                stderr=subprocess.STDOUT,
                **flags,
            )
        child = Child(process, log)
        self.children.append(child)
        return child

    async def start_api(self, name="api", *, local_frontend=False, fixture_logins=True):
        child = await self.spawn(
            name,
            "-m",
            "uvicorn",
            "app.main:local_app" if local_frontend else "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            OPENAI_API_KEY="",
            LLM_API_KEY="",
        )

        async def ready():
            assert child.process.returncode is None, child.log.read_text(encoding="utf-8")
            try:
                path = "/api/healthz" if local_frontend else "/healthz"
                return (await self.client.get(path)).status_code == 200
            except httpx.TransportError:
                return False

        await until(ready, "API did not start")
        if fixture_logins and not self.login_cookies:
            await self.login_fixtures()
        return child

    async def worker(self, name, probe=None, **options):
        args = ("-m", "app.worker")
        if probe:
            args = (str(ROOT / "backend/tests" / self.probe_file),)
            options["P32_PROBE_MODE"] = probe
        child = await self.spawn(name, *args, **options)

        async def ready():
            log = child.log.read_text(encoding="utf-8")
            assert child.process.returncode is None, log
            return "Worker started worker_id=" in log

        await until(ready, f"{name} did not start")
        return child

    async def row(self, table, identifier):
        async with self.store.engine.connect() as db:
            return (
                (await db.execute(sa.select(table).where(table.c.id == identifier)))
                .mappings()
                .first()
            )

    async def send(self, conv, marker, *, key=None):
        result = await submit(self.client, conv, f"P32 {marker}", key=key)
        assert result.status_code == 202, result.text
        return result.json()["run_id"]

    async def queue_manual_task(self, conv, marker):
        plan = await self.client.post(
            "/schedules",
            headers=headers(key=f"plan-{conv}-{marker}"),
            json=dict(
                conversation_id=conv,
                instruction=f"P32 {marker}",
                weekday=1,
                local_time="09:00",
                timezone="UTC",
            ),
        )
        assert plan.status_code == 201, plan.text
        task_id = plan.json()["task_id"]
        accepted = await self.client.post(
            f"/tasks/{task_id}/runs", headers=headers(key=f"manual-{conv}-{marker}")
        )
        assert accepted.status_code == 202, accepted.text
        return accepted.json()["run_id"]

    async def close(self):
        try:
            await asyncio.gather(*(child.kill() for child in reversed(self.children)))
        finally:
            await self.client.aclose()
            await self.store.close()
            if self.s3:
                async with open_objects(self.s3) as objects:
                    keys = [key async for key in objects.keys()]
                    for key in keys:
                        assert key.startswith(self.s3.prefix)
                        await objects.delete(key)


@pytest.fixture
async def p32(tmp_path):
    upstream = Upstream()
    settings = await database_settings(tmp_path)
    async with upstream_server(upstream) as base:
        harness = ProcessHarness(settings, tmp_path, base)
        try:
            yield harness, upstream
        finally:
            await harness.close()


async def reached(upstream, *markers):
    await asyncio.wait_for(asyncio.gather(*(upstream.started[name].wait() for name in markers)), 10)


async def first_model_request(client, run_id):
    async with client.stream("GET", f"/runs/{run_id}/events", headers=headers()) as response:
        assert response.status_code == 200
        async for line in response.aiter_lines():
            if line.startswith("data: "):
                event = json.loads(line[6:])
                if event["type"] == "context.stats":
                    return event["seq"]
    raise AssertionError("No registered model request")


async def expire_stopped_lease(h, run_id, token, *, pause=None):
    """Lock before pausing so a suspended heartbeat cannot hold the Run row."""
    async with h.store.transaction() as db:
        target = sa.and_(
            runs.c.id == run_id, runs.c.state == "running", runs.c.fencing_token == token
        )
        if pause:
            assert await db.scalar(sa.select(runs.c.id).where(target).with_for_update()) == run_id
            pause()
        changed = await db.execute(
            runs.update().where(target).values(lease_until=sa.func.clock_timestamp())
        )
        assert changed.rowcount == 1, (run_id, token)


async def wait_marker(h, name):
    path = h.directory / f"{name}.json"

    async def exists():
        return path if path.exists() else None

    found = await until(exists, f"Missing process marker {name}")
    return json.loads(found.read_text(encoding="utf-8"))


def release_marker(h, name):
    (h.directory / f"{name}.json").write_text("true", encoding="utf-8")


async def test_real_processes_parallel_priority_api_restart_and_sse_resume(p32):
    h, upstream = p32
    api = await h.start_api()
    left, right = await conversation(h.client), await conversation(h.client)
    plan = (await create(h.client, left, instruction="P32 schedule")).json()
    async with h.store.transaction() as db:
        await db.execute(
            schedules.update()
            .where(schedules.c.id == plan["id"])
            .values(next_run_at=sa.func.clock_timestamp() - sa.text("interval '1 second'"))
        )

    async def scheduled():
        async with h.store.engine.connect() as db:
            return await db.scalar(sa.select(runs.c.id).where(runs.c.schedule_id == plan["id"]))

    schedule_id = await until(scheduled, "Schedule was not queued")
    u1 = await h.send(left, "restart", key="restart-first")
    u2 = await h.queue_manual_task(left, "u2")
    parallel = await h.send(right, "parallel")
    a, b = await h.worker("a"), await h.worker("b")
    await reached(upstream, "restart", "parallel")
    before, other = await h.row(runs, u1), await h.row(runs, parallel)
    assert {int(row["worker_id"].split("_")[1]) for row in (before, other)} == {
        a.process.pid,
        b.process.pid,
    }
    assert before["fencing_token"] == other["fencing_token"] == 1
    for waiting in (u2, schedule_id):
        assert (await h.row(runs, waiting))["state"] == "queued"

    proposal_id = await legacy_form_draft(h.store, "restart-draft", instruction="P32 confirmed")
    confirmation = await act(h.client, proposal_id)
    assert confirmation.status_code == 200, confirmation.text
    confirmed = confirmation.json()["run_id"]
    queued_task = await h.row(runs, confirmed)
    assert queued_task["state"] == "queued"

    cursor = await first_model_request(h.client, u1)
    await api.kill()
    upstream.release["parallel"].set()
    await asyncio.sleep(LEASE + 0.3)
    alive = await h.row(runs, u1)
    assert alive["state"] == "running" and alive["worker_id"] == before["worker_id"]
    assert alive["lease_until"] > before["lease_until"]
    assert (await h.row(runs, parallel))["state"] == "succeeded"
    await h.start_api("api-restarted")
    assert await h.send(left, "restart", key="restart-first") == u1
    assert (await act(h.client, proposal_id)).json() == confirmation.json()
    assert (await wait_run(h.client, confirmed))["state"] == "succeeded"
    finished_task = await h.row(runs, confirmed)
    assert queued_task["history_cutoff"] is None and finished_task["history_cutoff"] is not None
    assert finished_task["task_snapshot"] == queued_task["task_snapshot"]
    assert upstream.calls["confirmed"] == 1
    upstream.release["restart"].set()
    assert (await wait_run(h.client, u1))["state"] == "succeeded"
    resumed = await run_events(h.client, u1, cursor)
    assert resumed[0]["seq"] == cursor + 1 and resumed[-1]["type"] == "run.finished"
    artifacts = [
        event["data"]["file_id"] for event in resumed if event["type"] == "artifact.created"
    ]
    (report_id,) = artifacts
    response = await h.client.get(f"/files/{report_id}/content", headers=headers())
    assert response.text == REPORT and upstream.calls["restart"] == 2
    assert len([e for e in await run_events(h.client, u1) if e["type"] == "run.state"]) == 1
    await reached(upstream, "u2")
    assert (await h.row(runs, schedule_id))["state"] == "queued"
    upstream.release["u2"].set()
    await reached(upstream, "schedule")
    u3 = await h.send(left, "u3")
    assert (await h.row(runs, schedule_id))["state"] == "running"
    assert (await h.row(runs, u3))["state"] == "queued"
    upstream.release["schedule"].set()
    assert (await wait_run(h.client, schedule_id))["state"] == "succeeded"
    assert (await wait_run(h.client, u3))["state"] == "succeeded"

    solo = await h.send(left, "solo")
    assert (await wait_run(h.client, solo))["state"] == "succeeded"
    assert upstream.calls["solo"] == 1
    assert sum(e["type"] == "run.state" for e in await run_events(h.client, solo)) == 1


@pytest.mark.parametrize(
    ("effect", "retry"), [("report", False), ("report", True), ("proposal", False)]
)
async def test_resumed_worker_cannot_write_after_takeover(p32, effect, retry):
    h, upstream = p32
    api = await h.start_api()
    left, right = await conversation(h.client), await conversation(h.client)
    a = await h.worker(
        "old",
        "stale",
        P0_UPSTREAM_TIMEOUT="60",
        P33_STEP_ATTEMPTS="3" if retry or effect == "proposal" else "1",
    )
    interrupted = await h.send(left, f"stale-{effect}")
    ready = await wait_marker(h, "stale-ready")
    saved_file = None
    if effect == "report":
        saved_file = await h.row(files, ready["file_id"])
        assert saved_file["state"] == "staged"
        old_key = await h.object_key(saved_file["id"], "writing")
        assert await h.read_object(old_key) is None
    b = await h.worker("replacement", "cleanup" if effect == "report" else None)
    busy = await h.send(right, "busy")
    await reached(upstream, "busy")
    assert (await h.row(runs, busy))["worker_id"].split("_")[1] == str(b.process.pid)
    assert await h.send(left, "supplement", key="supplement") == interrupted
    waiting = await h.queue_manual_task(left, "waiting")
    old = await h.row(runs, interrupted)
    assert old["worker_id"].split("_")[1] == str(a.process.pid)
    a.pause()
    await api.kill()
    await asyncio.sleep(LEASE + 0.3)
    assert (await h.row(runs, waiting))["state"] == "queued"
    assert (await h.row(runs, interrupted))["state"] == "running"
    upstream.release["busy"].set()
    await h.start_api("api-restarted")
    completed = await wait_run(h.client, interrupted)
    interrupted_row = await h.row(runs, interrupted)
    assert interrupted_row["fencing_token"] == old["fencing_token"] + 1
    original = await run_events(h.client, interrupted)
    assert (await wait_run(h.client, waiting))["state"] == "succeeded"
    assert await h.send(left, "supplement", key="supplement") == interrupted
    response = await h.client.get(f"/conversations/{left}/messages", headers=headers())
    (supplement,) = [
        row for row in response.json()["messages"] if row["content"] == "P32 supplement"
    ]
    assert supplement["input_state"] == ("unexecuted" if saved_file and not retry else "consumed")
    if saved_file and not retry:
        assert completed["error"]["message"] == "执行中断"
        assert interrupted_row["error"]["code"] == "worker_interrupted"
        assert "followup_run_id" not in original[-1]["data"]
        assert await wait_marker(h, "cleanup-failed") == saved_file["id"]
        assert (await h.row(files, saved_file["id"]))["state"] == "deleted"
        release_marker(h, "cleanup-release")

        async def cleaned():
            return await h.row(files, saved_file["id"]) is None

        await until(cleaned, "Durable cleanup did not retry")
    else:
        assert completed["state"] == "succeeded"
        assert (
            sum(
                supplement["id"] in event["data"]["message_ids"]
                for event in original
                if event["type"] == "inputs.applied"
            )
            == 1
        )
    if retry:
        active_key = await h.object_key(saved_file["id"])
        assert active_key != old_key
        assert await h.read_object(active_key) == REPORT.encode()
    release_marker(h, "stale-release")
    a.resume()
    fenced = await wait_marker(h, "stale-result")
    assert fenced == dict.fromkeys(
        (
            effect,
            "first_output",
            "new_step",
            "step_end",
            "success",
            "failure",
            "pending",
            "checkpoint",
        ),
        "fenced",
    )
    assert await run_events(h.client, interrupted) == original
    assert upstream.calls[f"stale-{effect}"] == 1
    if retry:
        assert upstream.calls["supplement"] == 1
    assert [e["type"] for e in original].count("task.proposed") == int(effect == "proposal")
    assert len([e for e in original if e["type"] == "artifact.created"]) == int(retry)
    listing = await h.client.get(
        "/task-proposals", headers=headers(), params={"conversation_id": left}
    )
    assert len(listing.json()["proposals"]) == int(effect == "proposal")
    if saved_file:
        async with h.store.engine.connect() as db:
            assert await quota.balance(db, auth()) == (len(REPORT.encode()) * int(retry),) * 2
        assert await h.read_object(old_key) == REPORT.encode()
        if retry:
            assert await h.object_key(saved_file["id"]) == active_key
            assert await h.read_object(active_key) == REPORT.encode()
            release_marker(h, "cleanup-release")
        else:
            assert await h.row(files, saved_file["id"]) is None
            assert (
                await h.client.get(f"/files/{saved_file['id']}/content", headers=headers())
            ).status_code == 404


@pytest.mark.parametrize("outcome", ["verified", "lost", "unreachable"])
async def test_uncertain_heartbeat_pauses_new_tool_until_verified(p32, outcome):
    h, upstream = p32
    await h.start_api()
    conv = await conversation(h.client)
    await h.worker("renewing", "renew")
    marker = "renew-ack" if outcome == "verified" else "renew-lost"
    run_id = await h.send(conv, marker)
    await reached(upstream, marker)
    assert await wait_marker(h, "renew-uncertain")
    upstream.release[marker].set()

    async def tool_step_exists():
        return any(step["tool_name"] == "create_task" for step in await h.store.list_steps(run_id))

    await until(tool_step_exists, "Model did not progress to the tool gate")
    async with h.store.engine.connect() as db:
        assert not await db.scalar(sa.select(task_proposals.c.id))
    if outcome == "lost":
        async with h.store.transaction() as db:
            await db.execute(
                runs.update()
                .where(runs.c.id == run_id)
                .values(
                    lease_until=sa.func.clock_timestamp(),
                )
            )
    if outcome != "unreachable":
        release_marker(h, "renew-release")
        assert await wait_marker(h, "renew-checked") is (outcome == "verified")
    await h.worker("healthy")
    result = await wait_run(h.client, run_id)
    proposals = (await h.client.get("/task-proposals", headers=headers())).json()["proposals"]
    assert result["state"] == "succeeded" and len(proposals) == 1
    assert upstream.calls[marker] == 2
    if outcome == "unreachable":
        assert not (h.directory / "renew-checked.json").exists()


async def test_lost_claim_ack_never_starts_agent_and_queue_resumes(p32):
    h, upstream = p32
    await h.start_api()
    conv = await conversation(h.client)
    run_id = await h.send(conv, "unconfirmed-claim")
    uncertain = await h.worker("uncertain-claim", "claim")
    assert await wait_marker(h, "claim-uncertain") == run_id
    assert upstream.calls["unconfirmed-claim"] == 0
    await uncertain.kill()
    following = await h.queue_manual_task(conv, "after-claim-loss")
    await h.worker("healthy")
    assert (await wait_run(h.client, run_id))["state"] == "succeeded"
    assert upstream.calls["unconfirmed-claim"] == 1
    assert (await h.row(runs, run_id))["fencing_token"] == 2
    assert (await wait_run(h.client, following))["state"] == "succeeded"
    assert len([e for e in await run_events(h.client, run_id) if e["type"] == "run.finished"]) == 1


@pytest.mark.parametrize("within", [True, False], ids=["within-grace", "beyond-grace"])
async def test_real_worker_signal_stops_claiming_and_drains_current_run(p32, within):
    h, upstream = p32
    await h.start_api()
    work, other = await conversation(h.client), await conversation(h.client)
    a = await h.worker("draining", P32_LEASE_SECONDS="30")
    key = "within-grace" if within else "beyond-grace"
    current = await h.send(work, key)
    await reached(upstream, key)
    await h.worker("healthy")
    busy = await h.send(other, "busy")
    await reached(upstream, "busy")
    later = await h.queue_manual_task(work, "after-signal")
    a.stop()
    if within:
        await asyncio.sleep(0.12)
        upstream.release[key].set()
    assert await asyncio.wait_for(a.process.wait(), timeout=6) == 0
    assert (await h.row(runs, later))["state"] == "queued"
    if not within:
        released = await h.row(runs, current)
        assert released["state"] == "running" and released["error"] is None
        async with h.store.engine.connect() as db:
            assert released["lease_until"] <= await db.scalar(sa.select(sa.func.clock_timestamp()))
        # Redis is off. The partial upstream response was never visible to the user.
        upstream.release[key].set()
        await h.worker("replacement")
    row = await wait_run(h.client, current)
    assert row["state"] == "succeeded"
    if not within:
        assert (await h.row(runs, current))["fencing_token"] == 2
    trace = await run_events(h.client, current)
    assert len([e for e in trace if e["type"] == "run.finished"]) == 1
    upstream.release["busy"].set()
    assert (await wait_run(h.client, busy))["state"] == "succeeded"
    assert (await wait_run(h.client, later))["state"] == "succeeded"
    assert upstream.calls[key] == (1 if within else 2)


async def test_two_slots_handoff_before_output_without_waiting_for_original_expiry(p32):
    h, upstream = p32
    await h.start_api()
    worker = await h.worker("rolling", P32_WORKER_CONCURRENCY="2", P32_LEASE_SECONDS="30")
    markers = ["pre-output-one", "pre-output-two"]
    ids = [await h.send(await conversation(h.client), marker) for marker in markers]
    await reached(upstream, *markers)
    before = [await h.row(runs, rid) for rid in ids]
    assert len({row["worker_id"] for row in before}) == 1
    queued = await h.send(await conversation(h.client), "queued-at-shutdown")
    assert (await h.row(runs, queued))["state"] == "queued"
    worker.stop()
    assert await asyncio.wait_for(worker.process.wait(), 6) == 0
    assert (await h.row(runs, queued))["state"] == "queued"
    for marker in markers:
        upstream.release[marker].set()
    await h.worker("replacement", P32_WORKER_CONCURRENCY="2")
    for rid, old in zip(ids, before, strict=True):
        assert (await wait_run(h.client, rid))["state"] == "succeeded"
        current = await h.row(runs, rid)
        assert current["fencing_token"] == 2
        assert current["execution_deadline"] == old["execution_deadline"]
        assert current["history_cutoff"] == old["history_cutoff"]
        events = await run_events(h.client, rid)
        assert sum(e["type"] == "run.finished" for e in events) == 1
    assert (await wait_run(h.client, queued))["state"] == "succeeded"
    assert all(upstream.calls[marker] == 2 for marker in markers)


@requires_redis
async def test_handoff_after_first_output_does_not_replay(p32, redis_container):
    h, upstream = p32
    h.env["P04_REDIS_URL"] = redis_container[1]
    await h.start_api()
    worker = await h.worker("draining-stream", P32_LEASE_SECONDS="30")
    rid = await h.send(await conversation(h.client), "beyond-grace")
    await reached(upstream, "beyond-grace")

    async def visible():
        rows = await h.store.list_steps(rid)
        return rows and rows[0]["first_output_at"]

    await until(visible, "Worker did not register first output")
    worker.stop()
    assert await asyncio.wait_for(worker.process.wait(), 6) == 0
    assert (await h.row(runs, rid))["state"] == "running"
    await h.worker("replacement-stream")
    result = await wait_run(h.client, rid)
    assert result["state"] == "failed" and result["error"]["code"] == "worker_interrupted"
    assert (await h.row(runs, rid))["fencing_token"] == 2
    assert upstream.calls["beyond-grace"] == 1
    trace = await run_events(h.client, rid)
    assert sum(event["type"] == "run.finished" for event in trace) == 1


async def test_two_slots_serialize_same_conversation_and_route_cancel(p32):
    h, upstream = p32
    await h.start_api()
    first, second = await conversation(h.client), await conversation(h.client)
    a = await h.send(first, "parallel")
    blocked = await h.queue_manual_task(first, "after-cancel")
    b = await h.send(second, "busy")
    await h.worker("paired", P32_WORKER_CONCURRENCY="2")
    await reached(upstream, "parallel", "busy")
    assert (await h.row(runs, blocked))["state"] == "queued"
    assert (await h.row(runs, a))["worker_id"] == (await h.row(runs, b))["worker_id"]
    response = await h.client.post(f"/runs/{a}/cancel", headers=headers())
    assert response.status_code == 202
    assert (await wait_run(h.client, a))["state"] == "cancelled"
    assert (await wait_run(h.client, blocked))["state"] == "succeeded"
    assert (await h.row(runs, b))["state"] == "running"
    upstream.release["busy"].set()
    assert (await wait_run(h.client, b))["state"] == "succeeded"


async def test_live_replacement_takes_over_both_slots_while_accepting_other_chats(p32):
    h, upstream = p32
    await h.start_api()
    old = await h.worker("old", P32_WORKER_CONCURRENCY="2", P32_LEASE_SECONDS="30")
    markers = ["pre-output-rolling-a", "pre-output-rolling-b"]
    ids = [await h.send(await conversation(h.client), marker) for marker in markers]
    await reached(upstream, *markers)
    replacement = await h.worker("new", P32_WORKER_CONCURRENCY="2")
    old.stop()
    start = asyncio.get_running_loop().time()
    other = await h.send(await conversation(h.client), "during-rollout")

    async def resumed():
        return all([upstream.calls[marker] == 2 for marker in markers])

    await until(resumed, "Replacement did not resume both slots before natural expiry")
    print(f"HANDOFF seconds={asyncio.get_running_loop().time() - start:.3f}")
    assert await asyncio.wait_for(old.process.wait(), 6) == 0
    for marker in markers:
        upstream.release[marker].set()
    for rid in [*ids, other]:
        assert (await wait_run(h.client, rid))["state"] == "succeeded"
        row = await h.row(runs, rid)
        assert row["fencing_token"] == (2 if rid in ids else 1)
        events = await run_events(h.client, rid)
        assert sum(e["type"] == "run.finished" for e in events) == 1
    assert replacement.process.returncode is None
