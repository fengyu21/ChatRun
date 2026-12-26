import asyncio
import hashlib
import io
import socket
from contextlib import asynccontextmanager
from dataclasses import replace

import httpx
import pytest
import sqlalchemy as sa
import uvicorn
from app.api import create_app
from app.auth import FakeIdentity
from app.db.schema import files, run_files
from app.local import same_origin
from conftest import (
    FakeWebSearch,
    RecordingModel,
    conversation,
    database_settings,
    fixture_objects,
    headers,
    seed_login_credentials,
    submit_with_headers,
    wait_run,
)
from pypdf import PdfWriter
from pypdf.generic import (
    ArrayObject,
    DecodedStreamObject,
    DictionaryObject,
    NameObject,
    NumberObject,
)


def paper(*pages, encrypted=False):
    pdf = PdfWriter()
    for text in pages:
        page = pdf.add_blank_page(width=612, height=792)
        if text is None:
            # 合成黑白栅格页，模拟无文本层的扫描件。
            image = DecodedStreamObject()
            image.set_data(bytes([0, 0, 0, 0, 0, 255, 255, 0, 0, 255, 255, 0, 0, 0, 0, 0]))
            image.update(
                {
                    NameObject("/Type"): NameObject("/XObject"),
                    NameObject("/Subtype"): NameObject("/Image"),
                    NameObject("/Width"): NumberObject(4),
                    NameObject("/Height"): NumberObject(4),
                    NameObject("/ColorSpace"): NameObject("/DeviceGray"),
                    NameObject("/BitsPerComponent"): NumberObject(8),
                }
            )
            page[NameObject("/Resources")] = DictionaryObject(
                {
                    NameObject("/XObject"): DictionaryObject(
                        {NameObject("/Im1"): pdf._add_object(image)}
                    ),
                }
            )
            stream = DecodedStreamObject()
            stream.set_data(b"q 144 0 0 144 36 648 cm /Im1 Do Q")
            page[NameObject("/Contents")] = pdf._add_object(stream)
            continue
        font = DictionaryObject(
            {
                NameObject("/Type"): NameObject("/Font"),
                NameObject("/Subtype"): NameObject("/Type1"),
                NameObject("/BaseFont"): NameObject("/Helvetica"),
            }
        )
        if text.isascii():
            text_hex = text.encode("ascii").hex()
        else:
            codes = {char: f"{i:04x}" for i, char in enumerate(dict.fromkeys(text), 1)}
            text_hex = "".join(codes[char] for char in text)
            mappings = "\n".join(
                f"<{code}> <{char.encode('utf-16-be').hex()}>" for char, code in codes.items()
            )
            cmap = DecodedStreamObject()
            cmap.set_data(
                (
                    "/CIDInit /ProcSet findresource begin\n12 dict begin\nbegincmap\n"
                    "1 begincodespacerange\n<0000> <FFFF>\nendcodespacerange\n"
                    f"{len(codes)} beginbfchar\n{mappings}\nendbfchar\n"
                    "endcmap\nend\nend\n"
                ).encode("ascii")
            )
            font.update(
                {
                    NameObject("/Subtype"): NameObject("/Type0"),
                    NameObject("/BaseFont"): NameObject("/Synthetic"),
                    NameObject("/Encoding"): NameObject("/Identity-H"),
                    NameObject("/ToUnicode"): pdf._add_object(cmap),
                    NameObject("/DescendantFonts"): ArrayObject(
                        [DictionaryObject({NameObject("/Subtype"): NameObject("/CIDFontType0")})]
                    ),
                }
            )
        page[NameObject("/Resources")] = DictionaryObject(
            {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})}
        )
        stream = DecodedStreamObject()
        stream.set_data(f"BT /F1 12 Tf 30 750 Td <{text_hex}> Tj ET".encode())
        page[NameObject("/Contents")] = pdf._add_object(stream)
    if encrypted:
        pdf.encrypt("synthetic")
    buffer = io.BytesIO()
    pdf.write(buffer)
    return buffer.getvalue()


def upload_headers(data, key="operation", user="user-a"):
    return headers(user, key) | {
        "X-File-Size": str(len(data)),
        "X-File-SHA256": hashlib.sha256(data).hexdigest(),
    }


async def pdf_upload(client, data, *, key="operation", user="user-a", name="experiment.pdf"):
    return await client.post(
        "/files",
        files={"file": (name, data, "application/pdf")},
        headers=upload_headers(data, key, user),
    )


@asynccontextmanager
async def live_api(
    settings, *, model=None, embedded_worker=True, local_frontend=False, login=False, **options
):
    model = model or RecordingModel()
    options.setdefault("search", FakeWebSearch())
    if not login:
        options.setdefault("identity", FakeIdentity())
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        origin = f"http://127.0.0.1:{port}"
        settings = replace(settings, auth_origins=(*settings.auth_origins, origin))
        options.setdefault("objects", fixture_objects(settings))
        api = create_app(settings, model=model, embedded_worker=embedded_worker, **options)
        server = uvicorn.Server(
            uvicorn.Config(
                same_origin(api) if local_frontend else api,
                log_config=None,
                access_log=False,
                ws="none",
                timeout_graceful_shutdown=2,
            )
        )
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if task.done():
                        await task
                        raise AssertionError("HTTP server failed to start")
                    await asyncio.sleep(0.01)
            if local_frontend and not login:
                await seed_login_credentials(api.state.store)
            base = origin + ("/api" if local_frontend else "")
            async with httpx.AsyncClient(base_url=base, trust_env=False, timeout=10) as client:
                yield api, client
        finally:
            server.should_exit = True
            async with asyncio.timeout(8):
                await task
            if hasattr(model, "close"):
                await model.close()


async def test_upload_and_reference_over_real_http(tmp_path):
    data = paper("Experiment", "A 120 ms, B 90 ms", "Single machine only")
    async with live_api(await database_settings(tmp_path)) as (api, client):
        conv, other = await conversation(client), await conversation(client)
        async with client.stream(
            "POST",
            "/files",
            files={"file": ("experiment.pdf", data, "application/pdf")},
            headers=upload_headers(data),
        ) as initial:
            # 丢弃首次已提交响应的正文，客户端尚无 file_id。
            assert initial.status_code == 201
        retry = await pdf_upload(client, data)
        assert retry.status_code == 200
        file_id = retry.json()["id"]
        listing = await client.get("/files", headers=headers())
        assert [f["id"] for f in listing.json()["files"]] == [file_id]
        conflict = await pdf_upload(client, data, name="changed.pdf")
        assert conflict.status_code == 409 and conflict.json()["code"] == "idempotency_conflict"
        for user in ("user-a2", "user-b"):
            assert (
                await client.get(f"/files/{file_id}/content", headers=headers(user))
            ).status_code == 404
            assert (await client.get("/files", headers=headers(user))).json() == {"files": []}
            foreign = await conversation(client, user)
            blocked = await submit_with_headers(
                client, foreign, "foreign", headers(user), attachment_ids=[file_id]
            )
            assert blocked.status_code == 404
        original = await client.get(f"/files/{file_id}/content", headers=headers())
        assert original.content == data and original.headers["content-type"] == "application/pdf"

        async def send(target, attachments, key):
            accepted = await submit_with_headers(
                client, target, "probe", headers(key=key), attachment_ids=attachments
            )
            assert accepted.status_code == 202, accepted.text
            return accepted.json()["run_id"]

        first = await send(conv, [], "old")
        with_file = await send(conv, [file_id], "attach")
        inherited = await send(conv, [], "next")
        isolated = await send(other, [], "other")
        assert await send(conv, [], "old") == first
        assert await send(conv, [file_id], "attach") == with_file
        await wait_run(client, isolated)
        async with api.state.store.engine.connect() as db:
            refs = (await db.execute(sa.select(run_files.c.run_id, run_files.c.file_id))).all()
        assert set(refs) == {(with_file, file_id), (inherited, file_id)}
        history = (await client.get(f"/conversations/{conv}/messages", headers=headers())).json()
        assert [m.get("attachment_ids") for m in history["messages"] if m["role"] == "user"] == [
            None,
            [file_id],
            None,
        ]
        listing = await client.get("/files", params={"conversation_id": conv}, headers=headers())
        assert [f["id"] for f in listing.json()["files"]] == [file_id]


async def test_upload_concurrency_disconnect_and_commit_failure(tmp_path, monkeypatch):
    settings = await database_settings(tmp_path)
    data = paper("experiment")
    async with live_api(settings) as (api, client):
        prefix = (
            b'--p1\r\nContent-Disposition: form-data; name="file"; filename="experiment.pdf"\r\n'
            b"Content-Type: application/pdf\r\n\r\n"
        )
        custom_headers = upload_headers(data) | {"Content-Type": "multipart/form-data; boundary=p1"}
        started, release = asyncio.Event(), asyncio.Event()
        reserve = api.state.store.workspace.uploads.reserve_upload

        async def gated(*args):
            result = await reserve(*args)
            if result[1]:
                started.set()
                await release.wait()
            return result

        async def truncated():
            yield prefix + data

        monkeypatch.setattr(api.state.store.workspace.uploads, "reserve_upload", gated)
        first = asyncio.create_task(
            client.post("/files", headers=custom_headers, content=truncated())
        )
        await asyncio.wait_for(started.wait(), 5)
        try:
            assert (await client.get("/files", headers=headers())).json() == {"files": []}
            duplicate = await pdf_upload(client, data)
            assert duplicate.status_code == 409 and duplicate.json()["code"] == "upload_in_progress"
        finally:
            release.set()
        assert (await first).status_code == 422
        monkeypatch.setattr(api.state.store.workspace.uploads, "reserve_upload", reserve)

        publish = api.state.store.workspace.uploads.publish_upload

        async def fail_before_publish(*args):
            raise sa.exc.OperationalError("pre-publication", None, OSError("injected DB error"))

        monkeypatch.setattr(
            api.state.store.workspace.uploads, "publish_upload", fail_before_publish
        )
        response = await pdf_upload(client, data)
        assert response.status_code == 503, response.text
        assert response.json()["code"] == "file_database_unavailable"
        assert (await client.get("/files", headers=headers())).json() == {"files": []}
        assert not any(path.is_file() for path in settings.file_root.rglob("*"))
        await api.state.store.workspace.cleanup.collect_uploads()
        async with api.state.store.engine.connect() as db:
            assert await db.scalar(sa.select(sa.func.count()).select_from(files)) == 0
        monkeypatch.setattr(api.state.store.workspace.uploads, "publish_upload", publish)
    async with live_api(settings) as (_api, client):
        response = await pdf_upload(client, data)
        assert response.status_code == 201, response.text


@pytest.mark.parametrize(
    "content,code",
    [(b"%PDF-broken", "invalid_pdf"), (paper("encrypted", encrypted=True), "encrypted_pdf")],
)
async def test_invalid_pdf_does_not_publish(tmp_path, content, code):
    async with live_api(await database_settings(tmp_path)) as (_api, client):
        response = await pdf_upload(client, content)
        assert response.status_code == 422 and response.json()["code"] == code, response.text
        assert (await client.get("/files", headers=headers())).json() == {"files": []}
