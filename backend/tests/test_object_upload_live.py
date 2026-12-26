"""Real S3 + PG, independent application lifespans and workspaces."""

import asyncio
import os
from dataclasses import replace
from uuid import uuid4

import pytest
import sqlalchemy as sa
from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from app.contracts import ModelResponse, ToolCall
from app.db.schema import authorization_audit, file_objects, files, workspace_quotas
from app.db.store import Store
from app.worker import running_worker
from app.workspace.objects import S3Config, Unknown
from app.workspace.storage import open_workspace
from botocore.exceptions import ClientError
from conftest import (
    StubModel,
    conversation,
    database_settings,
    headers,
    submit_with_headers,
    wait_run,
)
from test_file_upload_http import live_api, paper, pdf_upload


@pytest.mark.skipif(os.getenv("R12_LIVE") != "1", reason="requires isolated R12 S3")
async def test_independent_api_and_worker(tmp_path, monkeypatch):
    config = S3Config(
        "http://127.0.0.1:" + str(int(os.environ["R11_PORT"])),
        "r12-test",
        "test/" + uuid4().hex + "/",
        os.environ["R11_ACCESS"],
        os.environ["R11_SECRET"],
    )
    async with get_session().create_client(
        "s3",
        endpoint_url=config.endpoint,
        region_name=config.region,
        aws_access_key_id=config.access_key,
        aws_secret_access_key=config.secret_key,
        config=AioConfig(proxies={}, s3={"addressing_style": "path"}),
    ) as client:
        try:
            await client.create_bucket(Bucket=config.bucket)
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                raise

    base = replace(await database_settings(tmp_path), s3=config)
    data = paper("independent reader")
    started, release = asyncio.Event(), asyncio.Event()
    async with live_api(replace(base, file_root=tmp_path / "a"), embedded_worker=False) as (a, ca):
        store = a.state.store
        objects = store.workspace.objects
        put = objects.put
        keys = []

        async def pause(key, *args):
            keys.append(key)
            started.set()
            await release.wait()
            await put(key, *args)
            raise Unknown

        monkeypatch.setattr(objects, "put", pause)
        uploading = asyncio.create_task(pdf_upload(ca, data))
        try:
            await asyncio.wait_for(started.wait(), 6)
            async with live_api(replace(base, file_root=tmp_path / "b"), embedded_worker=False) as (
                b,
                cb,
            ):
                async with b.state.store.transaction() as db:
                    for table in (files, file_objects, workspace_quotas):
                        assert (
                            await db.execute(sa.select(table).with_for_update(nowait=True))
                        ).first()
                    assert await db.scalar(sa.select(file_objects.c.state)) == "writing"
                assert (await pdf_upload(cb, data)).status_code == 409
                release.set()
                response = await uploading
                assert response.status_code == 201
                file_id = response.json()["id"]
                assert keys[0] not in response.text
                replay = await pdf_upload(cb, data)
                assert replay.status_code == 200 and replay.json()["id"] == file_id
                url = f"/files/{file_id}/content"
                download = await cb.get(url, headers=headers())
                assert download.content == data
                assert download.headers["cache-control"] == "private, no-store"
                assert download.headers["x-content-type-options"] == "nosniff"
                assert "experiment.pdf" in download.headers["content-disposition"]
                span = await cb.get(url, headers=headers() | {"Range": "bytes=1-9"})
                assert span.status_code == 206 and span.content == data[1:10]
                grants = f"/files/{file_id}/grants"
                assert (
                    await ca.put(
                        grants,
                        headers=headers(),
                        json={"kind": "member", "recipient_user_id": "user-a2"},
                    )
                ).status_code == 204
                reader = headers("user-a2")
                assert (await cb.get(url, headers=reader)).content == data

                class Reader(StubModel):
                    async def complete(self, context):
                        if not context.tool_results:
                            return ModelResponse(
                                tool_calls=[
                                    ToolCall(
                                        id="read",
                                        name="read_document",
                                        arguments={"file_id": file_id},
                                    )
                                ]
                            )
                        assert (
                            context.tool_results[0].result["pages"][0]["text"]
                            == "independent reader"
                        )
                        return ModelResponse(text="verified")

                settings = replace(base, file_root=tmp_path / "worker")
                worker = Store(
                    settings.database_url, settings.database_schema, execution_settings=settings
                )
                try:
                    async with open_workspace(worker, settings) as workspace:
                        worker.workspace = workspace
                        async with running_worker(worker, settings, model=Reader()):
                            room = await conversation(cb, "user-a2")
                            receipt = await submit_with_headers(
                                cb, room, "read", reader, attachment_ids=[file_id]
                            )
                            run = await wait_run(cb, receipt.json()["run_id"], "user-a2")
                            assert run["state"] == "succeeded"
                finally:
                    await worker.close()
                assert (await ca.delete(grants, headers=headers())).status_code == 204

                def forbidden(*args):
                    pytest.fail("read after revocation")

                monkeypatch.setattr(b.state.store.workspace.objects, "stream", forbidden)
                assert (await cb.get(url, headers=reader)).status_code == 404
                async with store.engine.connect() as db:
                    events = set(
                        (
                            await db.execute(
                                sa.select(
                                    authorization_audit.c.action, authorization_audit.c.result
                                )
                            )
                        ).all()
                    )
                    assert {
                        ("document_read", "allowed"),
                        ("download", "allowed"),
                        ("download", "denied"),
                    } <= events
                assert len(keys) == 1
                for name in ("a", "b", "worker"):
                    assert not list((tmp_path / name).rglob("*.pdf"))
        finally:
            release.set()
            await asyncio.gather(uploading, return_exceptions=True)
            for key in keys:
                await objects.delete(key)
