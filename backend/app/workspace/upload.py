import asyncio
import hashlib

import sqlalchemy as sa
from fastapi import Request
from python_multipart.exceptions import MultipartParseError
from python_multipart.multipart import MultipartParser, parse_options_header
from starlette.requests import ClientDisconnect

from app.db.store import new_id
from app.workspace.storage import (
    MAX_MULTIPART,
    MAX_UPLOAD,
    PDF_TYPE,
    FileError,
    disk_call,
    file_summary,
)


class SinglePDF:
    def __init__(self, boundary):
        self.headers = {}
        self.field, self.value = bytearray(), bytearray()
        self.parts = 0
        self.headers_size = 0
        self.name = None
        self.chunks = []
        self.complete = False
        self.parser = MultipartParser(
            boundary,
            {
                "on_part_begin": self.begin,
                "on_header_field": self.header_field,
                "on_header_value": self.header_value,
                "on_header_end": self.header_end,
                "on_headers_finished": self.headers_finished,
                "on_part_data": self.data,
                "on_end": self.end,
            },
        )

    def begin(self):
        self.parts += 1
        if self.parts != 1:
            raise FileError(422, "invalid_upload", "Send exactly one multipart file part")

    def _header_chunk(self, target, data, start, end):
        self.headers_size += end - start
        if self.headers_size > 8192:
            raise FileError(413, "body_too_large", "Multipart headers exceed the limit")
        target.extend(data[start:end])

    def header_field(self, data, start, end):
        self._header_chunk(self.field, data, start, end)

    def header_value(self, data, start, end):
        self._header_chunk(self.value, data, start, end)

    def header_end(self):
        self.headers[bytes(self.field).lower()] = bytes(self.value)
        self.field.clear()
        self.value.clear()

    def headers_finished(self):
        disposition, options = parse_options_header(self.headers.get(b"content-disposition"))
        if disposition != b"form-data" or options.get(b"name") != b"file":
            raise FileError(422, "invalid_upload", "Expected multipart file part named file")
        try:
            name = options.get(b"filename", b"").decode("utf-8")
        except UnicodeDecodeError as exc:
            raise FileError(422, "invalid_filename", "Expected a UTF-8 filename") from exc
        if not name.strip() or len(name.encode()) > 240 or any(ord(c) < 32 for c in name):
            raise FileError(422, "invalid_filename", "Invalid PDF filename")
        if self.headers.get(b"content-type", b"").lower() != PDF_TYPE.encode():
            raise FileError(415, "unsupported_media_type", "Only application/pdf is supported")
        self.name = name

    def data(self, data, start, end):
        self.chunks.append(data[start:end])

    def end(self):
        self.complete = True


async def upload_pdf(request: Request, workspace, auth, key, size, digest):
    media, options = parse_options_header(request.headers.get("content-type"))
    boundary = options.get(b"boundary", b"")
    if media != b"multipart/form-data" or not 1 <= len(boundary) <= 70:
        raise FileError(415, "unsupported_media_type", "Expected multipart/form-data")
    if size > MAX_UPLOAD:
        raise FileError(413, "file_too_large", "PDF exceeds 10000000 bytes")
    length = request.headers.get("content-length")
    if length and length.isdecimal() and int(length) > MAX_MULTIPART:
        raise FileError(413, "body_too_large", "Multipart request exceeds the size limit")

    form = SinglePDF(boundary)
    row, output, created = None, None, False
    attempt_id, published = None, False
    count, body_size = 0, 0
    sha = hashlib.sha256()
    try:
        async with asyncio.timeout(60):
            async for chunk in request.stream():
                body_size += len(chunk)
                if body_size > MAX_MULTIPART:
                    raise FileError(
                        413, "body_too_large", "Multipart request exceeds the size limit"
                    )
                for offset in range(0, len(chunk), 65536):
                    form.parser.write(chunk[offset : offset + 65536])
                    if form.name is not None and row is None:
                        attempt_id = new_id("file")
                        row, created = await workspace.reserve_upload(
                            auth, key, form.name, size, digest, attempt_id
                        )
                        if created:
                            output = workspace.open_stage(row)
                    for data in form.chunks:
                        count += len(data)
                        if count > MAX_UPLOAD:
                            raise FileError(413, "file_too_large", "PDF exceeds 10000000 bytes")
                        if count > size:
                            raise FileError(
                                422, "upload_integrity", "PDF does not match declared size"
                            )
                        sha.update(data)
                        if output is not None:
                            await disk_call(output.write, data)
                    form.chunks.clear()
            if not form.complete or row is None:
                raise FileError(
                    422, "invalid_upload", "Multipart request ended before its boundary"
                )
            if count != size or sha.hexdigest() != digest:
                raise FileError(
                    422, "upload_integrity", "PDF does not match declared size or SHA-256"
                )
        result = file_summary(row)
        if created:
            await disk_call(output.close)
            output = None
            inspection = await workspace.parse(workspace.path(row, staged=True))
            await workspace.publish_upload(auth, row)
            published = True
            result["warnings"] = inspection["warnings"]
        return result, created
    except (ClientDisconnect, MultipartParseError) as exc:
        raise FileError(
            422, "invalid_upload", "Multipart request is incomplete or malformed"
        ) from exc
    except TimeoutError as exc:
        raise FileError(408, "upload_timeout", "Upload time limit exceeded") from exc
    except sa.exc.SQLAlchemyError as exc:
        raise FileError(503, "file_database_unavailable", "Upload database unavailable") from exc
    except OSError as exc:
        raise FileError(
            503, "file_storage_unavailable", "Workspace storage is unavailable"
        ) from exc
    finally:
        try:
            if output is not None:
                await disk_call(output.close)
        finally:
            if attempt_id is not None and not published and (created or row is None):
                await workspace.discard_file(attempt_id, "uploading")
