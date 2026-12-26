"""Opt-in contract against a private, disposable local S3 service."""

import asyncio
import base64
import hashlib
import os
from uuid import uuid4

import httpx
import pytest
from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from app.workspace.objects import (
    Conflict,
    IntegrityError,
    Missing,
    ObjectInfo,
    S3Config,
    open_objects,
)
from botocore.exceptions import ClientError

pytestmark = pytest.mark.skipif(os.getenv("R11_LIVE") != "1", reason="requires isolated R11 S3")
BUCKET = "r11-test"


def checksum(data):
    return base64.b64encode(hashlib.sha256(data).digest()).decode()


async def test_native_s3():
    url = "http://127.0.0.1:" + str(int(os.environ["R11_PORT"]))
    prefix = "contract/" + uuid4().hex + "/"
    key, bad = prefix + uuid4().hex, prefix + uuid4().hex
    async with get_session().create_client(
        "s3",
        endpoint_url=url,
        region_name="us-east-1",
        aws_access_key_id=os.environ["R11_ACCESS"],
        aws_secret_access_key=os.environ["R11_SECRET"],
        config=AioConfig(
            retries={"total_max_attempts": 1}, proxies={}, s3={"addressing_style": "path"}
        ),
    ) as client:
        try:
            await client.create_bucket(Bucket=BUCKET)
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                raise
        assert not (await client.get_bucket_versioning(Bucket=BUCKET)).get("Status")

        with pytest.raises(ClientError) as lifecycle:
            await client.get_bucket_lifecycle_configuration(Bucket=BUCKET)
        assert lifecycle.value.response["Error"]["Code"] == "NoSuchLifecycleConfiguration"

        async def put(name, data, digest):
            return await client.put_object(
                Bucket=BUCKET, Key=name, Body=data, IfNoneMatch="*", ChecksumSHA256=digest
            )

        async def head(name):
            return await client.head_object(Bucket=BUCKET, Key=name, ChecksumMode="ENABLED")

        async def absent(name):
            with pytest.raises(ClientError) as error:
                await head(name)
            assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

        try:
            with pytest.raises(ClientError) as error:
                await put(bad, b"bad", checksum(b"other"))
            response = error.value.response
            print(
                "bad checksum",
                response["ResponseMetadata"]["HTTPStatusCode"],
                response["Error"]["Code"],
            )
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 400
            assert response["Error"]["Code"] == "BadDigest"
            await absent(bad)
            contents = [b"one", b"second"]
            results = await asyncio.gather(
                *(put(key, data, checksum(data)) for data in contents), return_exceptions=True
            )
            assert sum(isinstance(r, dict) for r in results) == 1
            for data, result in zip(contents, results, strict=True):
                if isinstance(result, dict):
                    winner = data
                else:
                    assert isinstance(result, ClientError)
                    status = result.response["ResponseMetadata"]["HTTPStatusCode"]
                    print("race", status, result.response["Error"]["Code"])
                    assert status in (409, 412)
            info = await head(key)
            assert info["ContentLength"] == len(winner)
            assert info["ChecksumSHA256"] == checksum(winner)
            async with httpx.AsyncClient(trust_env=False) as anon:
                assert (await anon.get(f"{url}/{BUCKET}/{key}")).status_code == 403

            async def lost_ack():
                await put(bad, winner, checksum(winner))
                raise TimeoutError

            with pytest.raises(TimeoutError):
                await lost_ack()
            recovered = await head(bad)
            assert recovered["ChecksumSHA256"] == checksum(winner)
            assert recovered["ContentLength"] == len(winner)
            for _ in range(2):
                await client.delete_object(Bucket=BUCKET, Key=bad)
                await absent(bad)
            assert (await head(key))["ChecksumSHA256"] == checksum(winner)
        finally:
            for name in (bad, key):
                await client.delete_object(Bucket=BUCKET, Key=name)

    config = S3Config(
        url, BUCKET, prefix, os.environ["R11_ACCESS"], os.environ["R11_SECRET"], connections=1
    )
    async with open_objects(config) as store:
        first, second = store.new_key(), store.new_key()
        data = b"x" * 130000
        digest = hashlib.sha256(data).hexdigest()
        try:
            with pytest.raises(IntegrityError):
                await store.put(first, data, "0" * 64)
            with pytest.raises(Missing):
                await store.head(first)
            await store.put(first, data, digest)
            with pytest.raises(Conflict):
                await store.put(first, b"other", hashlib.sha256(b"other").hexdigest())
            (await store.head(first)).verify(ObjectInfo(len(data), digest))
            # Close an unfinished download, then reuse the only slot.
            async with store.stream(first) as chunks:
                assert await anext(chunks)
            async with store.stream(first) as chunks:
                assert b"".join([part async for part in chunks]) == data
            await store.put(second, data, digest)
            assert {key async for key in store.keys(1)} == {first, second}
        finally:
            await store.delete(first)
            await store.delete(second)
        await store.delete(first)
        with pytest.raises(Missing):
            await store.head(first)
