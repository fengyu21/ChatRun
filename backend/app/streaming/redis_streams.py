import asyncio
import json
import logging
from collections import Counter, OrderedDict, defaultdict
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from time import monotonic

from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from app.streaming.stream_protocol import STREAM_VERSION, WorkerEvent

logger = logging.getLogger(__name__)
REDIS_ERRORS = (RedisError, OSError, TimeoutError, UnicodeError)
READ_PAGE_SIZE = 64
CACHE_ENTRIES = 64
WAKE_QUEUE = 256
CONTROL_EVENTS = frozenset(
    {
        "run.created",
        "run.state",
        "run.cancel_requested",
        "run.recovered",
        "run.finished",
        "stream.writer_degraded",
    }
)


class StreamUnavailable(Exception):
    pass


@dataclass(frozen=True)
class Wake:
    conversation_id: str
    run_id: str
    token: int
    kind: str

    def payload(self):
        return json.dumps({"v": STREAM_VERSION, **self.__dict__}, separators=(",", ":"))


@dataclass(frozen=True)
class StreamEntry:
    number: int
    payload: str

    @property
    def stream_id(self):
        return f"{self.number}-0"

    @property
    def fields(self):
        return {"event": self.payload}

    @property
    def size(self):
        return len(self.payload.encode("utf-8"))

    @classmethod
    def from_row(cls, expected, row):
        identifier, fields = row
        if identifier != f"{expected}-0" or fields.keys() != {"event"}:
            raise StreamUnavailable("Redis batch sequence or payload is invalid")
        try:
            WorkerEvent.decode(fields["event"])
        except (TypeError, ValueError) as error:
            raise StreamUnavailable("Redis batch payload is invalid") from error
        return cls(expected, fields["event"])


@dataclass
class Prefix:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    batches: list[StreamEntry] = field(default_factory=list)
    size: int = 0
    users: int = 0
    checked_at: float = 0
    revision: int = -1


@dataclass(eq=False)
class StreamWake:
    event: asyncio.Event = field(default_factory=asyncio.Event)
    run: tuple[str, int] | None = None
    calibrate: bool = False


class RedisStreams:
    def __init__(self, settings, on_reconnect=None):
        self.settings = settings
        self.prefix = f"{settings.redis_prefix}:{settings.database_schema}"
        self.channel = f"{self.prefix}:wake:conversation"
        pool = ConnectionPool.from_url(
            settings.redis_url,
            decode_responses=True,
            max_connections=settings.redis_pool_size,
            socket_connect_timeout=settings.redis_timeout,
            socket_timeout=settings.redis_timeout,
            retry=Retry(NoBackoff(), retries=0),
        )
        self.client = Redis.from_pool(pool)
        self.readers = OrderedDict()
        self.listeners = defaultdict(set)
        self.notifications = asyncio.Queue(maxsize=WAKE_QUEUE)
        self.cleanup = OrderedDict()
        self.statistics = Counter()
        self.ready = asyncio.Event()
        self.tasks = []
        self.revision = 0
        self.on_reconnect = on_reconnect

    def key(self, run_id, token):
        return f"{self.prefix}:stream:v{STREAM_VERSION}:run:{run_id}:{token}"

    async def command(self, execute, *args, **kwargs):
        async with asyncio.timeout(self.settings.redis_timeout):
            return await execute(*args, **kwargs)

    async def start(self, listen):
        self.tasks.append(asyncio.create_task(self._notify_committed()))
        if listen:
            self.tasks.append(asyncio.create_task(self._listen()))
            try:
                async with asyncio.timeout(self.settings.redis_timeout):
                    await self.ready.wait()
            except TimeoutError:
                logger.info("Redis subscription will reconnect in the background")

    async def close(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        try:
            await self.command(self.client.aclose)
        except REDIS_ERRORS:
            logger.warning("Redis pool close exceeded its IO budget")
        logger.info("Redis Streams counters %s", dict(self.statistics))

    def committed(self, notices):
        for wake in notices:
            try:
                self.notifications.put_nowait(wake)
            except asyncio.QueueFull:
                self.statistics["control_queue_overflow"] += 1

    @contextmanager
    def listen_to(self, conversation_id):
        pending = StreamWake()
        self.listeners[conversation_id].add(pending)
        try:
            yield pending
        finally:
            listeners = self.listeners[conversation_id]
            listeners.discard(pending)
            if not listeners:
                del self.listeners[conversation_id]

    async def _listen(self):
        while True:
            try:
                async with self.client.pubsub() as pubsub:
                    await self.command(pubsub.subscribe, self.channel)
                    while True:
                        message = await pubsub.get_message(timeout=self.settings.redis_timeout)
                        if not message:
                            continue
                        if message["type"] == "subscribe":
                            self.ready.set()
                            self.revision += 1
                            if self.on_reconnect:
                                self.on_reconnect()
                            for listeners in self.listeners.values():
                                for pending in listeners:
                                    pending.calibrate = True
                                    pending.event.set()
                        elif message["type"] == "message":
                            self._wake_local(message["data"])
            except REDIS_ERRORS:
                self.ready.clear()
                self.statistics["listener_disconnect"] += 1
                await asyncio.sleep(self.settings.redis_recheck_interval)

    def _wake_local(self, value):
        if not isinstance(value, str) or len(value) > 512:
            return
        try:
            payload = json.loads(value)
        except ValueError:
            return
        if not isinstance(payload, dict) or not isinstance(payload.get("conversation_id"), str):
            return
        self.revision += 1
        for pending in self.listeners.get(payload["conversation_id"], ()):
            if (
                payload.get("v") != STREAM_VERSION
                or payload.get("kind") != "delta"
                or pending.run != (payload.get("run_id"), payload.get("token"))
            ):
                pending.calibrate = True
            pending.event.set()

    def repair_later(self, key, ttl):
        if key in self.cleanup or len(self.cleanup) < CACHE_ENTRIES:
            self.cleanup[key] = (ttl, 3)
        else:
            self.statistics["cleanup_queue_overflow"] += 1
            logger.warning("Redis cleanup queue is full")

    async def _retry_cleanup(self):
        if not self.cleanup:
            return
        key, (ttl, attempts) = self.cleanup.popitem(last=False)
        try:
            await self.command(self.client.expire, key, ttl)
        except REDIS_ERRORS:
            if attempts > 1:
                self.cleanup[key] = (ttl, attempts - 1)
            else:
                self.statistics["cleanup_exhausted"] += 1
                logger.warning("Redis expiry repair exhausted key=%s", key)

    async def _notify_committed(self):
        while True:
            try:
                async with asyncio.timeout(self.settings.redis_recheck_interval):
                    wake = await self.notifications.get()
            except TimeoutError:
                await self._retry_cleanup()
                continue
            try:
                if wake.kind == "run.finished":
                    key = self.key(wake.run_id, wake.token)
                    try:
                        await self.command(
                            self.client.expire, key, self.settings.redis_terminal_ttl
                        )
                    except REDIS_ERRORS:
                        self.repair_later(key, self.settings.redis_terminal_ttl)
                try:
                    await self.command(self.client.publish, self.channel, wake.payload())
                except REDIS_ERRORS:
                    self.statistics["control_publish_error"] += 1
            finally:
                self.notifications.task_done()
            await self._retry_cleanup()

    def writer(self, run, permit=None):
        return StreamWriter(
            self, Wake(run["conversation_id"], run["id"], run["fencing_token"], "delta"), permit
        )

    async def read_entries(self, owner, run_id, token, *, previous=0):
        key = self.key(run_id, token)
        cache_key = owner, key
        prefix = self.readers.get(cache_key)
        if prefix is None:
            if len(self.readers) >= CACHE_ENTRIES:
                removable = next(
                    (item for item, entry in self.readers.items() if not entry.users), None
                )
                if removable is None:
                    raise StreamUnavailable("Redis reader cache is busy")
                del self.readers[removable]
            prefix = self.readers[cache_key] = Prefix()
        self.readers.move_to_end(cache_key)
        prefix.users += 1
        try:
            async with prefix.lock:
                revision = self.revision
                if monotonic() - prefix.checked_at < 0.05 and prefix.revision == revision:
                    if previous > len(prefix.batches):
                        raise StreamUnavailable("Known Redis stream has disappeared")
                    return tuple(prefix.batches)
                while True:
                    last = prefix.batches[-1] if prefix.batches else None
                    async with self.client.pipeline(transaction=True) as commands:
                        if last:
                            commands.xrange(key, min=last.stream_id, max=last.stream_id, count=1)
                        commands.xrange(
                            key, min=f"({last.stream_id}" if last else "-", count=READ_PAGE_SIZE
                        )
                        result = await self.command(commands.execute)
                    self.statistics["range_pages"] += 1
                    if last and result[0] != [(last.stream_id, last.fields)]:
                        raise StreamUnavailable("The verified Redis prefix has disappeared")
                    rows = result[-1]
                    for row in rows:
                        batch = StreamEntry.from_row(len(prefix.batches) + 1, row)
                        if (
                            batch.number > self.settings.redis_max_batches
                            or prefix.size + batch.size > self.settings.redis_max_bytes
                        ):
                            raise StreamUnavailable("Redis body prefix exceeds its byte limit")
                        prefix.size += batch.size
                        prefix.batches.append(batch)
                    self.statistics["peak_reader_prefix_bytes"] = max(
                        self.statistics["peak_reader_prefix_bytes"], prefix.size
                    )
                    if len(rows) < READ_PAGE_SIZE:
                        break
                if previous > len(prefix.batches):
                    raise StreamUnavailable("Known Redis stream has disappeared")
                prefix.checked_at = monotonic()
                prefix.revision = revision
                return tuple(prefix.batches)
        finally:
            prefix.users -= 1


class StreamWriter:
    def __init__(self, streams, wake, permit):
        self.streams, self.wake = streams, wake
        self.key = streams.key(wake.run_id, wake.token)
        self.batches = []
        self.size = 0
        self.permit = permit

    @property
    def next_number(self):
        return len(self.batches) + 1

    async def _execute(self, batch):
        async with self.streams.client.pipeline(transaction=True) as commands:
            commands.xadd(self.key, batch.fields, id=batch.stream_id, nomkstream=batch.number > 1)
            commands.expire(self.key, self.streams.settings.redis_ttl)
            commands.publish(self.streams.channel, self.wake.payload())
            if self.permit is not None:
                await self.permit()
            return await self.streams.command(commands.execute, raise_on_error=False)

    async def _confirm(self, batch):
        pages = [
            self.batches[offset : offset + READ_PAGE_SIZE]
            for offset in range(0, len(self.batches), READ_PAGE_SIZE)
        ]
        # Check both the prior prefix and the uncertain batch at one Redis execution point.
        async with self.streams.client.pipeline(transaction=True) as commands:
            for page in pages:
                commands.xrange(
                    self.key, min=page[0].stream_id, max=page[-1].stream_id, count=len(page)
                )
            commands.xrange(self.key, min=batch.stream_id, max=batch.stream_id, count=1)
            results = await self.streams.command(commands.execute)
        current = results[-1]
        if current and current != [(batch.stream_id, batch.fields)]:
            raise StreamUnavailable("Redis contains different data for this batch")
        for page, rows in zip(pages, results[:-1], strict=True):
            if rows != [(previous.stream_id, previous.fields) for previous in page]:
                raise StreamUnavailable("Redis write was not confirmed with an intact prefix")
        return bool(current)

    async def _repair_expiry(self):
        try:
            if await self.streams.command(
                self.streams.client.expire, self.key, self.streams.settings.redis_ttl
            ):
                return
        except REDIS_ERRORS:
            self.streams.repair_later(self.key, self.streams.settings.redis_terminal_ttl)
        raise StreamUnavailable("Redis expiry could not be confirmed")

    async def publish(self, event):
        batch = StreamEntry(self.next_number, event.encode())
        settings = self.streams.settings
        if (
            batch.number > settings.redis_max_batches
            or self.size + batch.size > settings.redis_max_bytes
        ):
            raise StreamUnavailable("Redis writer prefix exceeds its configured limits")
        for attempt in range(2):
            try:
                results = await self._execute(batch)
            except REDIS_ERRORS:
                results = None
            if results is not None and results[0] == batch.stream_id:
                if attempt and not await self._confirm(batch):
                    raise StreamUnavailable("Redis lost the retried batch before confirmation")
                if results[1] is not True:
                    self.streams.statistics["expiry_error"] += 1
                    logger.warning("Redis batch expiry did not succeed")
                    await self._repair_expiry()
                if not isinstance(results[2], int):
                    self.streams.statistics["delta_publish_error"] += 1
                    logger.warning("Redis body was written but the wake failed")
                break
            self.streams.statistics["exec_unconfirmed"] += 1
            if await self._confirm(batch):
                await self._repair_expiry()
                break
            if attempt:
                raise StreamUnavailable("Redis write was not confirmed with an intact prefix")
        self.batches.append(batch)
        self.size += batch.size
        self.streams.statistics["batches_written"] += 1
        if event.kind == "message.delta":
            self.streams.statistics["body_batches_written"] += 1
        self.streams.statistics["peak_writer_prefix_bytes"] = max(
            self.streams.statistics["peak_writer_prefix_bytes"], self.size
        )


@asynccontextmanager
async def open_redis_streams(settings, *, listen=False, on_reconnect=None):
    if not settings.redis_url:
        yield None
        return
    streams = RedisStreams(settings, on_reconnect)
    try:
        await streams.start(listen)
        yield streams
    finally:
        await streams.close()
