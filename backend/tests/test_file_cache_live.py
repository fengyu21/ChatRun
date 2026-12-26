"""Opt-in isolated RustFS + PostgreSQL cache evidence. No model provider required."""

import asyncio
import os
from contextlib import asynccontextmanager
from time import perf_counter
from uuid import uuid4

import pytest
import sqlalchemy as sa
import test_multipage_pdf as thirteen
from aiobotocore.client import AioBaseClient
from app.contracts import ModelResponse, ToolCall
from app.db.schema import authorization_audit
from app.workspace.objects import S3Config
from app.workspace.pdf_cache import Copy
from app.workspace.pdf_files import PdfFiles
from conftest import StubModel, conversation, headers, running_app, submit_with_headers, wait_run
from test_file_upload_http import paper, pdf_upload

pytestmark = pytest.mark.skipif(
    os.getenv("R14_CACHE_LIVE") != "1", reason="Requires private R14 cache bucket"
)


@pytest.fixture
def measured(monkeypatch):
    config = S3Config(
        "http://127.0.0.1:" + str(int(os.environ["R11_PORT"])),
        os.environ["R14_TEST_BUCKET"],
        "r14c/" + uuid4().hex + "/",
        os.environ["R11_ACCESS"],
        os.environ["R11_SECRET"],
    )
    assert config.bucket.startswith("r14-test-")
    counts = dict(gets=0, parses=0, hits=0)
    request = AioBaseClient._make_api_call
    parse = PdfFiles.parse
    valid = Copy.valid

    async def counted_request(self, operation, params):
        if operation == "GetObject":
            counts["gets"] += 1
        return await request(self, operation, params)

    async def counted_parse(self, path, start=0, *args, **kwargs):
        if start:
            counts["parses"] += 1
        return await parse(self, path, start, *args, **kwargs)

    def hit(self, *args):
        result = valid(self, *args)
        counts["hits"] += int(result)
        return result

    monkeypatch.setattr(AioBaseClient, "_make_api_call", counted_request)
    monkeypatch.setattr(PdfFiles, "parse", counted_parse)
    monkeypatch.setattr(Copy, "valid", hit)
    return config, counts


async def test_original_thirteen_page_case_uses_one_download(tmp_path, measured, monkeypatch):
    config, counts = measured

    @asynccontextmanager
    async def real_app(*args, **kwargs):
        async with running_app(*args, s3=config, **kwargs) as pair:
            yield pair

    monkeypatch.setattr(thirteen, "running_app", real_app)
    start = perf_counter()
    await thirteen.test_fragmented_batch_of_five_and_thirteen_pdf_pages_without_fixed_counts(
        tmp_path
    )
    print(f"thirteen pages {counts} seconds={perf_counter() - start:.3f}")
    assert counts == dict(gets=1, parses=13, hits=12)
    assert not list(tmp_path.rglob("*.pdf"))


async def test_shared_hit_is_audited_and_revocation_precedes_next_borrow(tmp_path, measured):
    config, counts = measured
    entered, release = asyncio.Event(), asyncio.Event()

    class Read(StubModel):
        async def complete(self, request):
            page = len(request.tool_results) + 1
            if page == 4:
                return ModelResponse(text="finished")
            if page == 3:
                entered.set()
                await release.wait()
            return ModelResponse(
                tool_calls=[
                    ToolCall(
                        id=f"call-{page}",
                        name="read_document",
                        arguments=dict(file_id=fid, page_range=dict(start=page, end=page)),
                    )
                ]
            )

    async with running_app(tmp_path, s3=config, model=Read()) as (api, client):
        data = paper("first", "second", "third")
        fid = (await pdf_upload(client, data)).json()["id"]
        grants = f"/files/{fid}/grants"
        reader = headers("user-a2")
        assert (
            await client.put(
                grants, headers=headers(), json=dict(kind="member", recipient_user_id="user-a2")
            )
        ).status_code == 204
        room = await conversation(client, "user-a2")
        response = await submit_with_headers(client, room, "read", reader, attachment_ids=[fid])
        rid = response.json()["run_id"]
        try:
            await asyncio.wait_for(entered.wait(), 10)
            assert counts == dict(gets=1, parses=2, hits=1)
            assert (await client.delete(grants, headers=headers())).status_code == 204
        finally:
            release.set()
        assert (await wait_run(client, rid, "user-a2"))["state"] == "succeeded"
        assert counts == dict(gets=1, parses=2, hits=1)
        async with api.state.store.engine.connect() as db:
            audit = authorization_audit.c
            results = list(
                await db.scalars(
                    sa.select(audit.result)
                    .where(audit.run_id == rid, audit.action == "document_read")
                    .order_by(audit.created_at)
                )
            )
        assert results == ["allowed", "allowed", "denied"]
        url = f"/files/{fid}/content"
        assert (await client.get(url, headers=reader)).status_code == 404
        for _ in range(2):
            assert (await client.get(url, headers=headers())).content == data
        assert counts["gets"] == 3
