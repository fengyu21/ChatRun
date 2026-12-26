import asyncio
import base64
import hashlib
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest
from app.workspace.objects import (
    ConfigurationError,
    Conflict,
    IntegrityError,
    Missing,
    ObjectInfo,
    S3Config,
    S3Objects,
    Unknown,
)
from botocore.exceptions import ClientError

CONFIG = S3Config(
    "https://example.invalid",
    "bucket",
    "local/test/",
    "id",
    "secret-value",
    connections=1,
    retries=0,
)
DATA = b"immutable"
SHA = hashlib.sha256(DATA).hexdigest()
B64 = base64.b64encode(bytes.fromhex(SHA)).decode()


def error(status, code):
    return ClientError(
        {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "S3"
    )


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (error(403, "AccessDenied"), ConfigurationError),
        (error(400, "BadDigest"), IntegrityError),
        (error(404, "404"), Missing),
        (error(404, "NoSuchBucket"), ConfigurationError),
        (error(503, "SlowDown"), Unknown),
        (TimeoutError(), Unknown),
    ],
)
async def test_head_errors(failure, expected):
    client = AsyncMock()
    client.head_object.side_effect = failure
    store = S3Objects(CONFIG, client)
    with pytest.raises(expected):
        await store.head(store.new_key())


async def test_integrity():
    client = AsyncMock()
    store = S3Objects(CONFIG, client)
    key = store.new_key()
    for fields in [
        dict(Metadata={"sha256": SHA}, ETag=SHA),
        dict(ChecksumSHA256="invalid"),
        dict(ChecksumSHA256="AAAA"),
        dict(ChecksumSHA256=B64, ChecksumType="COMPOSITE"),
    ]:
        client.head_object.return_value = dict(ContentLength=len(DATA), **fields)
        with pytest.raises(IntegrityError):
            await store.head(key)
    client.head_object.return_value = dict(ContentLength=len(DATA), ChecksumSHA256=B64)
    info = await store.head(key)
    info.verify(ObjectInfo(len(DATA), SHA))
    for invalid in [ObjectInfo(1, SHA), ObjectInfo(len(DATA), "0" * 64)]:
        with pytest.raises(IntegrityError):
            info.verify(invalid)
    with pytest.raises(IntegrityError):
        await store.put(key, bytearray(DATA), SHA)
    client.put_object.assert_not_called()


async def test_retry_after_lost_response():
    client = AsyncMock()
    store = S3Objects(replace(CONFIG, retries=1), client)
    key = store.new_key()
    client.put_object.side_effect = [TimeoutError(), error(412, "PreconditionFailed")]
    with pytest.raises(Unknown):
        await store.put(key, DATA, SHA)
    first, second = client.put_object.await_args_list
    assert first == second
    assert first.kwargs == dict(
        Bucket=CONFIG.bucket, Key=key, Body=DATA, ChecksumSHA256=B64, IfNoneMatch="*"
    )
    client.put_object.side_effect = error(409, "ConditionalRequestConflict")
    with pytest.raises(Conflict):
        await store.put(key, DATA, SHA)
    assert client.put_object.await_count == 3


async def test_scope():
    assert CONFIG.secret_key not in repr(CONFIG)
    for prefix in ("", "../", "test", "//", "test/../"):
        with pytest.raises(ConfigurationError):
            replace(CONFIG, prefix=prefix)
    client = AsyncMock()
    store = S3Objects(CONFIG, client)
    assert store.new_key() != store.new_key()
    for key in ("other/" + "a" * 32, CONFIG.prefix + "../file", CONFIG.prefix + "name.pdf"):
        with pytest.raises(ConfigurationError):
            await store.delete(key)
    client.delete_object.assert_not_called()
    client.list_objects_v2.return_value = {"Contents": [{"Key": "outside"}]}
    with pytest.raises(ConfigurationError):
        await anext(store.keys())
    client.list_objects_v2.assert_awaited_once_with(
        Bucket=CONFIG.bucket, Prefix=CONFIG.prefix, MaxKeys=1000
    )


async def test_stream_cancel_releases_slot_and_body():
    client = AsyncMock()
    store = S3Objects(CONFIG, client)
    key = store.new_key()
    body = AsyncMock()
    client.get_object.return_value = {"Body": body}
    entered = asyncio.Event()

    async def consumer():
        async with store.stream(key):
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(consumer())
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    body.__aexit__.assert_awaited_once()
    await asyncio.wait_for(store.delete(key), 2)
    client.delete_object.assert_awaited_once_with(Bucket=CONFIG.bucket, Key=key)


async def test_stalled_write_times_out_and_releases_slot():
    async def stalled(**params):
        await asyncio.Event().wait()

    client = AsyncMock()
    client.put_object.side_effect = stalled
    store = S3Objects(replace(CONFIG, connect_timeout=0.02, read_timeout=0.02), client)
    key = store.new_key()
    with pytest.raises(Unknown):
        await store.put(key, DATA, SHA)
    await asyncio.wait_for(store.delete(key), 2)
