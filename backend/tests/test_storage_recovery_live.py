"""Four independent service processes with a disposable PostgreSQL schema and RustFS prefix."""

import asyncio
import json
import os
import socket
from contextlib import asynccontextmanager

import httpx
import pytest
import sqlalchemy as sa
from app.auth import AuthContext
from app.db.schema import file_objects, files, runs, workspace_quotas
from conftest import ROOT, chat_chunk, conversation, database_settings, headers, submit
from fastapi import Request
from fastapi.responses import StreamingResponse
from test_auth_sessions import browser_cookie, login, register
from test_file_sharing import tool_outputs
from test_file_upload_http import paper, pdf_upload
from test_step_recovery import REPORT, Harness33, Upstream33, execution, tool
from test_worker_processes import (
    expire_stopped_lease,
    release_marker,
    until,
    upstream_server,
    wait_marker,
)

pytestmark = pytest.mark.skipif(
    os.getenv("R15_LIVE") != "1", reason="Requires new R15 RustFS bucket"
)


class Model(Upstream33):
    async def complete(self, request: Request):
        body = await request.json()
        if not any(
            m["role"] == "user" and m["content"] == "P32 read-export" for m in body["messages"]
        ):
            return await super().complete(request)
        results = tool_outputs(body)
        if "read" in results:
            assert results["read"]["pages"][0]["text"] == "R15 evidence"
        calls = []
        if "read" not in results:
            calls = [tool("read", "read_document", file_id=self.pdf)]
        elif "report" not in results:
            calls = [tool("report", "create_report", title="Evidence", markdown=REPORT)]

        async def stream():
            def frame(**data):
                return "data: " + json.dumps(chat_chunk(**data)) + "\n\n"

            if calls:
                yield frame(delta={"tool_calls": [{"index": 0, **calls[0]}]})
                yield frame(finish="tool_calls")
            else:
                yield frame(delta={"content": "Finished."})
                yield frame(finish="stop")
            yield "data: [DONE]\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream")


@asynccontextmanager
async def network(port):
    # Disconnect only this test's loopback path. No Docker control or changes to the bucket.
    connections = set()

    async def forward(reader, writer):
        connections.add(writer)
        try:
            upstream, origin = await asyncio.open_connection("127.0.0.1", port)
            connections.add(origin)

            async def copy(src, dst):
                try:
                    while chunk := await src.read(65536):
                        dst.write(chunk)
                        await dst.drain()
                except OSError:
                    pass
                finally:
                    dst.close()

            await asyncio.gather(copy(reader, origin), copy(upstream, writer))
            connections.discard(origin)
        finally:
            writer.close()
            connections.discard(writer)

    server = await asyncio.start_server(forward, "127.0.0.1", 0)

    def offline():
        server.close()
        for writer in list(connections):
            writer.close()

    try:
        yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}", offline
    finally:
        offline()
        await server.wait_closed()


async def identity(h, client, create=False):
    if create:
        await register(client, "r15-user")
    view = await login(client, "r15-user")
    name, cookie = browser_cookie(client)
    h.login_cookies["user-a"] = (f"{name}={cookie}", view["tenant_id"])
    client.cookies.clear()
    # Harness normally sends fixture user IDs. Bind to the actual registration.
    h.user = view["user_id"]


class RegisteredHarness(Harness33):
    async def execution(self, run_id):
        tenant = self.login_cookies["user-a"][1]
        return await execution(self, run_id, actor=AuthContext(self.user, tenant, (tenant,)))

    async def fixture_identity(self, request):
        await super().fixture_identity(request)
        if "X-Expected-User" in request.headers:
            request.headers["X-Expected-User"] = self.user


@asynccontextmanager
async def services(tmp_path):
    model = Model()
    settings = await database_settings(tmp_path, seed=False)
    async with upstream_server(model) as base:
        h = RegisteredHarness(settings, tmp_path, base)
        assert h.s3 and h.s3.bucket.startswith("r13-test-")
        try:
            yield h, model
        finally:
            await h.close()


async def balance(h):
    async with h.store.engine.connect() as db:
        row = (await db.execute(sa.select(workspace_quotas))).one()
        assert row.user_id == h.user
        return row.allocated_bytes


async def test_two_apis_upload_two_workers_recover(tmp_path):
    async with services(tmp_path) as (h, model):
        a = await h.spawn("api-a", str(ROOT / "backend/tests/r15_api_probe.py"), str(h.port))

        async def ready():
            assert a.process.returncode is None
            try:
                return (await h.client.get("/readyz")).json()["s3"] == "ok"
            except httpx.TransportError:
                return False

        await until(ready, "API A storage readiness", seconds=20)
        await identity(h, h.client, True)
        assert await balance(h) == 0
        data = paper("R15 evidence")
        uploading = asyncio.create_task(pdf_upload(h.client, data))
        try:
            fid = await wait_marker(h, "operation")
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}",
                trust_env=False,
                event_hooks={"request": [h.fixture_identity]},
                timeout=12,
            ) as b:
                original, h.client = h.client, b
                h.port = port
                try:
                    second = await h.start_api("api-b", fixture_logins=False)
                finally:
                    h.client = original
                assert (await pdf_upload(b, data)).status_code == 409
                release_marker(h, "operation-go")
                assert (await uploading).status_code == 201
                assert (await pdf_upload(b, data)).json()["id"] == fid
                assert await balance(h) == len(data)
                path = f"/files/{fid}/content"
                assert (await b.get(path, headers=headers())).content == data
                model.pdf = fid
                c = await h.worker("worker-c", "report-written", P32_LEASE_SECONDS="12")
                room = await conversation(b)
                rid = (await submit(b, room, "P32 read-export", attachment_ids=[fid])).json()[
                    "run_id"
                ]
                fault = await wait_marker(h, "p33-fault")
                key = await h.object_key(fault["file_id"], "writing")
                assert await h.read_object(key) == REPORT.encode()
                d = await h.worker("worker-d", "plain")
                assert (
                    len({p.process.pid for p in (a, second, c, d) if p.process.returncode is None})
                    == 4
                )
                await c.kill()
                await expire_stopped_lease(h, rid, 1)
                public, events, steps = await h.execution(rid)
                assert (await h.row(runs, rid))["fencing_token"] == 2
                assert sum(e["type"] == "artifact.created" for e in events) == 1
                assert [s["attempt"] for s in steps if s["tool_name"]] == [1, 1]
                (report,) = public["artifacts"]
                assert report["id"] == fault["file_id"] and await h.object_key(report["id"]) == key
                assert await balance(h) == len(data) + len(REPORT.encode())
                download = f"/files/{report['id']}/content"
                for client in (h.client, b):
                    assert (
                        await client.get(download, headers=headers())
                    ).content == REPORT.encode()
                assert (
                    await b.delete(f"/conversations/{room}", headers=headers())
                ).status_code == 204
                for client in (h.client, b):
                    assert (await client.get(download, headers=headers())).status_code == 404
                assert (await b.get(path, headers=headers())).content == data

                async def refunded():
                    return await balance(h) == len(data)

                await until(refunded, "Worker collected deleted report", seconds=15)
                crash = asyncio.create_task(pdf_upload(h.client, data, key="crash"))
                crashed = await wait_marker(h, "crash")
                await a.kill()
                with pytest.raises(httpx.TransportError):
                    await crash
                old = await h.object_key(crashed, "writing")
                assert await h.read_object(old) == data
                async with h.store.transaction() as db:
                    await db.execute(
                        files.update()
                        .where(files.c.id == crashed)
                        .values(upload_deadline=sa.func.clock_timestamp())
                    )

                async def collected():
                    return await h.row(files, crashed) is None

                await until(collected, "D collected crashed upload", seconds=15)
                assert await h.read_object(old) is None and await balance(h) == len(data)
        finally:
            release_marker(h, "operation-go")
            await asyncio.gather(uploading, return_exceptions=True)


async def test_storage_outage(tmp_path):
    async with (
        services(tmp_path) as (h, _),
        network(int(os.environ["R11_PORT"])) as (endpoint, offline),
    ):
        h.env.update(P1_S3_ENDPOINT=endpoint, P1_S3_PROBE_TIMEOUT="0.5")
        await h.start_api(fixture_logins=False)
        client = h.client
        await identity(h, client, True)
        assert (await client.get("/readyz")).json()["s3"] == "ok"
        await h.worker("writer", "plain")
        data = paper("outage")
        fid = (await pdf_upload(client, data)).json()["id"]
        room = await conversation(client)
        ready, _, _ = await h.execution(await h.send(room, "report-only"))
        report = ready["artifacts"][0]["id"]
        offline()
        async with asyncio.timeout(2):
            check = await client.get("/readyz")
        assert check.status_code == 200
        assert check.json() == dict(
            status="degraded", postgres="ok", redis="disabled", s3="unavailable"
        )
        assert (await client.get("/healthz")).json() == {"status": "ok"}
        await identity(h, client)
        assert fid in (await client.get("/files", headers=headers())).text
        assert (await client.get(f"/files/{fid}/content", headers=headers())).status_code == 503
        # An uncertain upload checks HEAD after PUT. Both can spend two
        # connection timeouts on a refused Windows socket before returning 503.
        previous = client.timeout
        try:
            client.timeout = httpx.Timeout(24, connect=previous.connect)
            assert (await pdf_upload(client, data, key="failed")).status_code == 503
        finally:
            client.timeout = previous
        await h.execution(await h.send(await conversation(client), "plain"))
        rid = await h.send(await conversation(client), "report-only")
        started = asyncio.get_running_loop().time()
        public, events, steps = await h.execution(rid)
        print(f"Report outage settlement {asyncio.get_running_loop().time() - started:.3f}s")
        assert events[-1]["data"]["message_id"]
        assert "artifacts" not in public
        assert not any(e["type"] == "artifact.created" for e in events)
        (step,) = [row for row in steps if row["tool_name"] == "create_report"]
        assert step["attempt"] == 3 and "report_storage_unavailable" in step["output"]
        assert (await client.delete(f"/conversations/{room}", headers=headers())).status_code == 204
        assert (await h.row(files, report))["state"] == "deleted"
        async with h.store.engine.connect() as db:
            assert not await db.scalar(
                sa.select(file_objects.c.id).where(file_objects.c.state == "writing")
            )
        assert not list(tmp_path.rglob("*.pdf"))
