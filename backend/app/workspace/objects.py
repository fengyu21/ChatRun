"""Private single-PUT objects. Keep the client open across requests, outside DB transactions."""

import asyncio
import base64
import hashlib
import math
import re
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol
from urllib.parse import urlsplit
from uuid import uuid4

from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from aiohttp import ClientError as HTTPError
from botocore.exceptions import (
    BotoCoreError,
    ChecksumError,
    ClientError,
    FlexibleChecksumError,
    ParamValidationError,
)


class ObjectError(Exception):
    pass


class Missing(ObjectError):
    pass


class Conflict(ObjectError):
    pass


class Unknown(ObjectError):
    """A write may still land. Reconcile by HEAD before acting."""


class IntegrityError(ObjectError):
    pass


class ConfigurationError(ObjectError):
    pass


@dataclass(frozen=True)
class ObjectInfo:
    size: int
    sha256: str

    def verify(self, expected: "ObjectInfo"):
        if self != expected:
            raise IntegrityError


@dataclass(frozen=True)
class ListedObject:
    key: str
    modified: datetime
    etag: str | None = None
    size: int | None = None


class ObjectStore(Protocol):
    async def probe(self) -> None: ...
    def new_key(self) -> str: ...
    async def put(self, key: str, data: bytes, sha256: str) -> None: ...
    async def head(self, key: str) -> ObjectInfo: ...
    def stream(self, key: str) -> AbstractAsyncContextManager[AsyncIterator[bytes]]: ...
    async def delete(self, key: str) -> None: ...
    def pages(self, page_size: int) -> AsyncIterator[list[ListedObject]]: ...
    def keys(self, page_size: int = 1000) -> AsyncIterator[str]: ...


@dataclass(frozen=True)
class S3Config:
    endpoint: str
    bucket: str
    prefix: str
    access_key: str = field(repr=False)
    secret_key: str = field(repr=False)
    region: str = "us-east-1"
    connect_timeout: float = 3
    read_timeout: float = 15
    connections: int = 8
    retries: int = 1

    def __post_init__(self):
        try:
            url = urlsplit(self.endpoint)
            port = url.port
        except ValueError:
            raise ConfigurationError from None
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or port == 0
            or (url.scheme == "http" and url.hostname not in {"127.0.0.1", "localhost", "::1"})
            or url.username is not None
            or url.query
            or url.fragment
            or url.path not in ("", "/")
            or not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", self.bucket)
            or not re.fullmatch(r"([A-Za-z0-9_-]+/)+", self.prefix)
            or len(self.prefix) > 992
            or not self.access_key
            or not self.secret_key
            or not re.fullmatch("[a-z0-9-]+", self.region)
            or not math.isfinite(self.connect_timeout)
            or not math.isfinite(self.read_timeout)
            or type(self.connections) is not int
            or type(self.retries) is not int
            or min(self.connect_timeout, self.read_timeout, self.connections) <= 0
            or not 0 <= self.retries <= 3
        ):
            raise ConfigurationError


@asynccontextmanager
async def open_objects(config: S3Config) -> AsyncIterator["S3Objects"]:
    # Disable opaque SDK retries: a 412 after an unanswered PUT is ambiguous.
    options = AioConfig(
        retries={"total_max_attempts": 1},
        connect_timeout=config.connect_timeout,
        read_timeout=config.read_timeout,
        max_pool_connections=config.connections,
        proxies={},
        s3={"addressing_style": "path", "payload_signing_enabled": False},
    )
    session = get_session()
    async with session.create_client(
        "s3",
        endpoint_url=config.endpoint,
        region_name=config.region,
        aws_access_key_id=config.access_key,
        aws_secret_access_key=config.secret_key,
        config=options,
    ) as client:
        yield S3Objects(config, client)


def _failure(exc, operation):
    if isinstance(exc, ClientError):
        code = exc.response["Error"]["Code"]
        status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
        if code in ("BadDigest", "InvalidDigest", "XAmzContentSHA256Mismatch"):
            return IntegrityError()
        if (
            status == 404
            and code in ("NoSuchKey", "404", "NotFound")
            and operation in ("get_object", "head_object", "delete_object")
        ):
            return Missing()
        if operation == "put_object" and (
            status == 412 or (status == 409 and code == "ConditionalRequestConflict")
        ):
            return Conflict()
        if 400 <= status < 500 and status not in (408, 409, 429) and code != "RequestTimeout":
            return ConfigurationError()
    if isinstance(exc, (FlexibleChecksumError, ChecksumError)):
        return IntegrityError()
    if isinstance(exc, ParamValidationError):
        return ConfigurationError()
    return Unknown()


_ERRORS = (BotoCoreError, ClientError, HTTPError, OSError)


class S3Objects:
    def __init__(self, config: S3Config, client):
        self._config = config
        self._client = client
        self._slots = asyncio.Semaphore(config.connections)

    async def probe(self) -> None:
        async with self._slots:
            response = await self._request("head_bucket")
            if response["ResponseMetadata"]["HTTPStatusCode"] != 200:
                raise Unknown

    def new_key(self) -> str:
        return self._config.prefix + uuid4().hex

    def _check(self, key):
        if not key.startswith(self._config.prefix) or not re.fullmatch(
            "[a-f0-9]{32}", key[len(self._config.prefix) :]
        ):
            raise ConfigurationError

    async def _request(self, operation, **params):
        if "Key" in params:
            self._check(params["Key"])
        for attempt in range(self._config.retries + 1):
            try:
                # Also bound stalled uploads, which socket read timeouts alone do not cover.
                async with asyncio.timeout(
                    self._config.connect_timeout + self._config.read_timeout
                ):
                    call = getattr(self._client, operation)
                    return await call(Bucket=self._config.bucket, **params)
            except _ERRORS as exc:
                failure = _failure(exc, operation)
                if not isinstance(failure, Unknown) or attempt == self._config.retries:
                    if attempt and operation == "put_object":
                        raise Unknown from None
                    raise failure from None
            await asyncio.sleep(0.1 * 2**attempt)

    async def put(self, key: str, data: bytes, sha256: str) -> None:
        # Immutable bytes replay from offset zero, including after a transport timeout.
        if not isinstance(data, bytes) or not data or not re.fullmatch("[0-9a-f]{64}", sha256):
            raise IntegrityError
        digest = base64.b64encode(bytes.fromhex(sha256)).decode()
        async with self._slots:
            await self._request(
                "put_object", Key=key, Body=data, ChecksumSHA256=digest, IfNoneMatch="*"
            )

    async def head(self, key: str) -> ObjectInfo:
        async with self._slots:
            info = await self._request("head_object", Key=key, ChecksumMode="ENABLED")
        try:
            digest = base64.b64decode(info["ChecksumSHA256"], validate=True)
            size = info["ContentLength"]
            if (
                len(digest) != 32
                or size <= 0
                or info.get("ChecksumType", "FULL_OBJECT") != "FULL_OBJECT"
            ):
                raise IntegrityError
            return ObjectInfo(size, digest.hex())
        except (KeyError, TypeError, ValueError):
            raise IntegrityError from None

    @asynccontextmanager
    async def stream(self, key: str) -> AsyncIterator[AsyncIterator[bytes]]:
        async with self._slots:
            response = await self._request("get_object", Key=key)
            async with response["Body"] as body:
                yield self._chunks(body)

    @staticmethod
    async def _chunks(body):
        try:
            async for chunk in body.iter_chunks(65536):
                yield chunk
        except _ERRORS as exc:
            raise _failure(exc, "get_object") from None

    async def delete(self, key: str) -> None:
        async with self._slots:
            try:
                await self._request("delete_object", Key=key)
            except Missing:
                return

    async def require_unversioned(self):
        result = await self._request("get_bucket_versioning")
        if "Status" in result or result["ResponseMetadata"]["HTTPStatusCode"] != 200:
            raise ConfigurationError

    async def unchanged(self, item: ListedObject) -> bool:
        if (
            not isinstance(item.etag, str)
            or not re.fullmatch(r'"[A-Za-z0-9._-]{1,128}"', item.etag)
            or type(item.size) is not int
            or item.size <= 0
        ):
            return False
        try:
            head = await self._request("head_object", Key=item.key)
        except Missing:
            return False
        # HTTP Last-Modified has second precision, LIST may include fractions.
        return (
            "VersionId" not in head
            and head.get("LastModified") == item.modified.replace(microsecond=0)
            and head.get("ETag") == item.etag
            and head.get("ContentLength") == item.size
        )

    async def delete_orphan(self, item: ListedObject):
        if self._config.retries or not item.etag:
            raise ConfigurationError
        result = await self._request("delete_object", Key=item.key, IfMatch=item.etag)
        if (
            result["ResponseMetadata"]["HTTPStatusCode"] != 204
            or "VersionId" in result
            or result.get("DeleteMarker")
        ):
            raise Unknown

    async def _pages(self, page_size: int, *, strict=False):
        if not 1 <= page_size <= 1000:
            raise ValueError("invalid page size")
        params = dict(Prefix=self._config.prefix, MaxKeys=page_size)
        seen = set()
        while True:
            async with self._slots:
                result = await self._request("list_objects_v2", **params)
            contents = result.get("Contents", [])
            if strict and (
                type(result.get("IsTruncated")) is not bool
                or result.get("KeyCount") != len(contents)
                or len(contents) > page_size
                or (not result["IsTruncated"] and result.get("NextContinuationToken"))
            ):
                raise Unknown
            yield contents
            if not result.get("IsTruncated"):
                return
            token = result.get("NextContinuationToken")
            if not isinstance(token, str) or not token:
                raise Unknown
            fingerprint = hashlib.sha256(token.encode()).digest()
            if fingerprint in seen or (strict and len(seen) >= 65536):
                raise Unknown
            seen.add(fingerprint)
            params["ContinuationToken"] = token

    async def keys(self, page_size: int = 1000) -> AsyncIterator[str]:
        async for page in self._pages(page_size):
            for obj in page:
                self._check(obj["Key"])
                yield obj["Key"]

    async def pages(self, page_size: int, *, strict=False) -> AsyncIterator[list[ListedObject]]:
        async for page in self._pages(page_size, strict=strict):
            valid = []
            for obj in page:
                key, modified = obj.get("Key"), obj.get("LastModified")
                if (
                    not isinstance(key, str)
                    or not isinstance(modified, datetime)
                    or modified.utcoffset() is None
                ):
                    continue
                try:
                    self._check(key)
                except ConfigurationError:
                    continue
                valid.append(ListedObject(key, modified, obj.get("ETag"), obj.get("Size")))
            yield valid
