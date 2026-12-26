import asyncio
from dataclasses import replace

import sqlalchemy as sa
from app.db.schema import files
from conftest import (
    auth,
    conversation,
    database_settings,
    expire_legacy_lease,
    headers,
    persisted_events,
    queue_chat,
    wait_run,
)
from report_fixture import selected_key, start_report
from test_file_upload_http import live_api, paper, pdf_upload, upload_headers


async def test_recovery_of_unpublished_files_is_repeatable(tmp_path):
    settings = replace(await database_settings(tmp_path), repair_interval=0.02)
    original = paper("Published input")
    async with live_api(settings, embedded_worker=False) as (api, client):
        conv = await conversation(client)
        store = api.state.store
        workspace = store.workspace
        uploaded = await pdf_upload(client, original)
        assert uploaded.status_code == 201
        original_id = uploaded.json()["id"]

        old_upload, _ = await workspace.uploads.reserve_upload(
            auth(), "lost", "lost.pdf", len(original), upload_headers(original)["X-File-SHA256"]
        )
        key = await workspace.uploads.register_object(auth(), old_upload)
        await workspace.objects.put(key, original, old_upload["sha256"])
        async with store.transaction() as db:
            await db.execute(
                files.update()
                .where(files.c.id == old_upload["id"])
                .values(upload_deadline=sa.func.clock_timestamp())
            )

        run_id = await queue_chat(store, conv, "interrupted")
        run = await store.claim_run("old-worker", 30, run_id=run_id)
        ctx = await start_report(store, run, "interrupted", "# Not published\n")
        staged = await workspace.reports.stage_report(
            ctx,
            "interrupted.md",
            b"# Not published\n",
        )
        staged_key = await selected_key(store, staged["id"])
        assert staged_key in workspace.objects.data
        assert key in workspace.objects.data
        await expire_legacy_lease(store, run_id)
    for _ in range(2):
        async with live_api(settings) as (api, client):
            interrupted = await wait_run(client, run_id)
            assert interrupted["state"] == "failed"
            assert interrupted["error"]["code"] == "worker_interrupted"
            events = await persisted_events(api.state.store, run_id)
            assert sum(e["type"] == "run.finished" for e in events) == 1
            assert not any(e["type"] == "artifact.created" for e in events)
            resources = (await client.get("/files", headers=headers())).json()["files"]
            assert [f["id"] for f in resources] == [original_id]
            for row in (old_upload, staged):
                resource = await client.get(f"/files/{row['id']}/content", headers=headers())
                assert resource.status_code == 404
                async with asyncio.timeout(4):
                    while (  # noqa: ASYNC110
                        key in workspace.objects.data
                        if row is old_upload
                        else staged_key in workspace.objects.data
                    ):
                        await asyncio.sleep(0.02)
            assert (
                await client.get(f"/files/{original_id}/content", headers=headers())
            ).content == original


async def test_tcp_disconnect_releases_upload_quota_and_key(tmp_path, monkeypatch):
    data = paper("complete upload after disconnect")
    settings = await database_settings(tmp_path, file_quota_bytes=len(data))
    async with live_api(settings) as (api, client):
        workspace = api.state.store.workspace
        ready = asyncio.Event()
        reserve = workspace.uploads.reserve_upload

        async def inspect_reservation(*args):
            result = await reserve(*args)
            if result[1]:
                ready.set()
            return result

        monkeypatch.setattr(workspace.uploads, "reserve_upload", inspect_reservation)
        host, port = client.base_url.host, client.base_url.port
        _reader, writer = await asyncio.open_connection(host, port)
        wire_headers = upload_headers(data) | {
            "Host": f"{host}:{port}",
            "Content-Type": "multipart/form-data; boundary=close-test",
            "Content-Length": "6000",
        }
        raw = "POST /files HTTP/1.1\r\n" + "".join(
            f"{name}: {value}\r\n" for name, value in wire_headers.items()
        )
        try:
            writer.write(
                raw.encode()
                + (
                    b'\r\n--close-test\r\nContent-Disposition: form-data; name="file"; '
                    b'filename="experiment.pdf"\r\nContent-Type: application/pdf\r\n\r\n'
                )
                + data[:50]
            )
            await writer.drain()
            await asyncio.wait_for(ready.wait(), 5)
        finally:
            writer.close()
            await writer.wait_closed()
        async with asyncio.timeout(5):
            while True:
                async with api.state.store.engine.connect() as db:
                    total = await db.scalar(sa.select(sa.func.count()).select_from(files))
                if total == 0:
                    break
                await asyncio.sleep(0.01)
        assert not any(path.is_file() for path in settings.file_root.rglob("*"))
        response = await pdf_upload(client, data)
        assert response.status_code == 201, response.text
        assert (await pdf_upload(client, data, key="over-quota")).json()[
            "code"
        ] == "file_quota_exceeded"
