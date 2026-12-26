import asyncio
import logging
from collections import deque
from contextvars import ContextVar
from time import monotonic

from app.streaming.redis_streams import REDIS_ERRORS, StreamUnavailable

logger = logging.getLogger(__name__)
active_publisher = ContextVar("run_publisher", default=None)
QUEUE_EVENTS = 128
QUEUE_BYTES = 256 * 1024
OFFER_SECONDS = 0.2
WAIT_BUDGET = 1.0


class PublishingStopped(Exception):
    pass


class PublishingLeaseExpired(PublishingStopped):
    pass


class PublishLease:
    def __init__(self, request_started, seconds, allowed):
        self.allowed = allowed
        self.seconds = seconds
        self.on_renew = None
        self.renewed(request_started)

    def renewed(self, started):
        self.until = started + self.seconds - min(1.0, self.seconds / 5)
        if self.on_renew is not None:
            self.on_renew()

    async def wait(self):
        remaining = self.until - monotonic()
        if remaining <= 0:
            raise PublishingLeaseExpired()
        try:
            async with asyncio.timeout(remaining):
                await self.allowed.wait()
        except TimeoutError:
            raise PublishingLeaseExpired() from None
        if monotonic() >= self.until:
            raise PublishingLeaseExpired()


class RunPublisher:
    def __init__(self, streams, run, lease, permit, register_degraded):
        self.streams = streams
        self.lease = lease
        self.permit = permit
        self.register_degraded = register_degraded
        self.writer = streams.writer(run, self._permit)
        self.queue = deque()
        self.size = 0
        self.waited = 0.0
        self.changed = asyncio.Event()
        self.open = True
        self.ended = False
        self.registration = None
        self.permit.on_renew = self.retry_registration
        self.task = asyncio.create_task(self._consume(), name=f"run-display:{lease.run_id}")

    async def _permit(self):
        if not self.open:
            raise PublishingStopped()
        await self.permit.wait()
        if not self.open:
            raise PublishingStopped()

    def seal(self):
        self.open = False
        self.queue.clear()
        self.size = 0
        self.changed.set()

    def terminal_committed(self):
        self.ended = True
        self.seal()
        self.task.cancel()

    async def close(self):
        self.terminal_committed()
        tasks = [self.task]
        if self.registration is not None:
            self.registration.cancel()
            tasks.append(self.registration)
        done, pending = await asyncio.wait(tasks, timeout=2)
        for task in done:
            if not task.cancelled():
                task.exception()
        for task in pending:
            task.cancel()
            logger.warning("Publisher shutdown exceeded its deadline run_id=%s", self.lease.run_id)

    def degrade(self):
        if not self.open:
            return
        self.seal()
        if asyncio.current_task() is not self.task:
            self.task.cancel()
        self.streams.statistics["writer_degraded"] += 1
        self.streams.repair_later(self.writer.key, self.streams.settings.redis_terminal_ttl)
        self.retry_registration()

    def retry_registration(self):
        if self.ended or self.open:
            return
        pending = self.registration
        if pending is not None and (
            not pending.done() or (not pending.cancelled() and pending.result())
        ):
            return
        self.registration = asyncio.create_task(
            self._register_degraded(), name="run-display-degraded"
        )

    async def _register_degraded(self):
        try:
            return await self.register_degraded()
        except asyncio.CancelledError:
            if not self.ended:
                logger.warning("Display degradation was cancelled run_id=%s", self.lease.run_id)
            raise
        except Exception as exc:
            logger.warning(
                "Display degradation could not be recorded run_id=%s error=%s",
                self.lease.run_id,
                type(exc).__name__,
            )
            return False

    async def offer(self, event):
        if not self.open:
            return
        size = len(event.encode().encode("utf-8"))
        if size > QUEUE_BYTES:
            self.degrade()
            return
        started = monotonic()
        deadline = started + min(OFFER_SECONDS, WAIT_BUDGET - self.waited)
        waiting = False
        try:
            while self.open and (len(self.queue) >= QUEUE_EVENTS or self.size + size > QUEUE_BYTES):
                waiting = True
                self.changed.clear()
                async with asyncio.timeout(max(0, deadline - monotonic())):
                    await self.changed.wait()
            if waiting and self.waited + monotonic() - started >= WAIT_BUDGET:
                self.degrade()
            if self.open:
                self.queue.append((event, size))
                self.size += size
                self.changed.set()
        except TimeoutError:
            self.degrade()
        finally:
            if waiting:
                self.waited += monotonic() - started

    async def _consume(self):
        try:
            while self.open:
                if not self.queue:
                    self.changed.clear()
                    await self.changed.wait()
                    continue
                event, size = self.queue[0]
                await self.writer.publish(event)
                if self.open:
                    self.queue.popleft()
                    self.size -= size
                    self.changed.set()
        except PublishingLeaseExpired:
            self.degrade()
        except PublishingStopped:
            self.seal()
        except (*REDIS_ERRORS, StreamUnavailable):
            self.degrade()
        except Exception as exc:
            logger.warning(
                "Publisher failed run_id=%s error=%s", self.lease.run_id, type(exc).__name__
            )
            self.degrade()
