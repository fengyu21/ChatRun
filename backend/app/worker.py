import asyncio
import logging
import os
import signal
from contextlib import asynccontextmanager
from time import monotonic
from uuid import uuid4

import sqlalchemy as sa

from app.agent.model import OpenAIChatModel
from app.agent.runtime import AgentLoop
from app.agent.tools import ToolRegistry
from app.agent.visible_output import VisibleOutput
from app.agent.web_search import TavilyWebSearch, register_web_search
from app.config import Settings
from app.contracts import ExecutionError, RunError
from app.db.cancel_listener import listen_for_cancellation
from app.db.run_lease import (
    EXECUTION_TIMEOUT,
    LeaseLost,
    RunCancelled,
    RunDeadlineExceeded,
    RunLease,
)
from app.db.store import Store
from app.memory import register_memory
from app.service import RunService
from app.streaming.redis_streams import REDIS_ERRORS, open_redis_streams
from app.streaming.run_publisher import PublishLease, RunPublisher, active_publisher
from app.streaming.stream_hooks import attach_stream_hook
from app.streaming.stream_protocol import WorkerEvent
from app.task_proposals import register_create_task
from app.workspace import pdf_cache
from app.workspace.cache_dirs import CacheDirectories
from app.workspace.document_tools import register_document_tools
from app.workspace.io import disk_call
from app.workspace.reports import ReportVerificationPending
from app.workspace.storage import open_workspace

logger = logging.getLogger(__name__)
DATABASE_ERRORS = (sa.exc.SQLAlchemyError, OSError, TimeoutError)
SHUTDOWN = RunError(
    category="internal", code="worker_shutdown", message="执行中断", source="runtime"
)


class Worker:
    def __init__(self, store, agent, settings, *, worker_id=None):
        self.store, self.agent, self.settings = store, agent, settings
        self.id = worker_id or f"worker_{os.getpid()}_{uuid4().hex}"
        self.cache_dirs = CacheDirectories(settings.file_root, settings.pdf_cache_retention)
        self.stopping = asyncio.Event()
        self.slots = asyncio.BoundedSemaphore(settings.worker_concurrency)
        self.active: dict[asyncio.Task, RunLease] = {}
        self.cancel_checks: dict[RunLease, asyncio.Event] = {}

    def start(self):
        logger.info(
            "Worker started worker_id=%s slots=%s", self.id, self.settings.worker_concurrency
        )
        self.poller = asyncio.create_task(self._poll(), name="worker-poll")
        self.cleaner = asyncio.create_task(self._cleanup(), name="workspace-cleanup")
        self.cancel_listener = asyncio.create_task(
            listen_for_cancellation(
                self.store.engine.url,
                self.id,
                self._cancel_notification,
                self._check_all,
                database_timeout=self.settings.worker_db_timeout,
                interval=self.settings.worker_poll_interval,
            ),
            name="cancel-listener",
        )

    async def stop(self):
        self.stopping.set()
        try:
            # One grace period for the entire process, including any claim in flight.
            await asyncio.wait({self.poller}, timeout=self.settings.shutdown_timeout)
        finally:
            self.poller.cancel()
            pending = self.active.copy()
            for task in pending:
                task.cancel()
            self.cleaner.cancel()
            self.cancel_listener.cancel()
            # Wait independently: a slow tool in one slot must not delay the others.
            await asyncio.gather(
                self.poller,
                self.cleaner,
                self.cancel_listener,
                *(self._handoff(task, lease) for task, lease in pending.items()),
                return_exceptions=True,
            )
            await disk_call(self.cache_dirs.close)
            logger.info("Worker stopped worker_id=%s", self.id)

    async def _database(self, operation, *args):
        async with asyncio.timeout(self.settings.worker_db_timeout):
            return await operation(*args)

    async def _handoff(self, task, lease):
        # Stop this generation's agent, heartbeat and publisher before expiring it.
        await asyncio.gather(task, return_exceptions=True)
        await self._relinquish(lease)

    async def _relinquish(self, lease):
        try:
            await self._database(self.store.relinquish_lease, lease)
        except DATABASE_ERRORS as exc:
            # A lost acknowledgement is safe: never restart local execution.
            logger.warning(
                "Handoff uncertain run_id=%s token=%s error=%s",
                lease.run_id,
                lease.token,
                type(exc).__name__,
            )

    def _finished(self, task):
        lease = self.active.pop(task)
        self.cancel_checks.pop(lease)
        self.slots.release()
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error(
                "Execution stopped run_id=%s token=%s error=%s",
                lease.run_id,
                lease.token,
                type(error).__name__,
            )

    async def _poll(self):
        while not self.stopping.is_set():
            # Reserve capacity before touching the queue. No claimed Run waits for a slot.
            await self.slots.acquire()
            dispatched = False
            try:
                if self.stopping.is_set():
                    break
                requested = monotonic()
                recovery = await self._database(
                    self.store.reap_expired, self.id, self.settings.lease_seconds
                )
                run = recovery.run if recovery else None
                if run is None and not self.stopping.is_set():
                    requested = monotonic()
                    run = await self._database(
                        self.store.claim_run, self.id, self.settings.lease_seconds
                    )
                if run is not None:
                    lease = RunLease.from_run(run)
                    if self.stopping.is_set():
                        await self._relinquish(lease)
                        break
                    self.cancel_checks[lease] = asyncio.Event()
                    task = asyncio.create_task(
                        self._execute(run, lease, requested),
                        name=f"run-{lease.run_id}-{lease.token}",
                    )
                    self.active[task] = lease
                    task.add_done_callback(self._finished)
                    dispatched = True
                    continue
            except DATABASE_ERRORS as exc:
                logger.warning("Poll deferred worker_id=%s error=%s", self.id, type(exc).__name__)
            finally:
                if not dispatched:
                    self.slots.release()
            try:
                await asyncio.wait_for(self.stopping.wait(), self.settings.worker_poll_interval)
            except TimeoutError:
                pass
        if self.active:
            await asyncio.wait(tuple(self.active))

    def _backoff(self, attempt):
        return min(
            self.settings.worker_poll_interval * 2**attempt, self.settings.lease_heartbeat_interval
        )

    async def _heartbeat(self, lease, allowed, publish_lease):
        while True:
            await asyncio.sleep(self.settings.lease_heartbeat_interval)
            allowed.clear()
            for attempt in range(self.settings.lease_renew_attempts):
                try:
                    requested = monotonic()
                    renewed = await self._database(
                        self.store.renew_lease, lease, self.settings.lease_seconds
                    )
                except DATABASE_ERRORS as exc:
                    # Rollback can replace cancellation with a database error.
                    if asyncio.current_task().cancelling():
                        raise asyncio.CancelledError from None
                    logger.warning(
                        "Renew uncertain run_id=%s worker_id=%s token=%s error=%s",
                        lease.run_id,
                        self.id,
                        lease.token,
                        type(exc).__name__,
                    )
                    if attempt + 1 == self.settings.lease_renew_attempts:
                        return
                    await asyncio.sleep(self._backoff(attempt))
                else:
                    if not renewed:
                        return
                    publish_lease.renewed(requested)
                    self.cancel_checks[lease].set()
                    allowed.set()
                    break

    def _check_all(self):
        for check in self.cancel_checks.values():
            check.set()

    def _cancel_notification(self, _conn, _pid, _channel, run_id):
        for lease, check in self.cancel_checks.items():
            if lease.run_id == run_id:
                check.set()

    async def _watch_cancellation(self, lease):
        check = self.cancel_checks[lease]
        while True:
            await check.wait()
            check.clear()
            try:
                if await self._database(self.store.cancellation_requested, lease):
                    return
            except DATABASE_ERRORS as exc:
                # Rollback can replace cancellation with a database error.
                if asyncio.current_task().cancelling():
                    raise asyncio.CancelledError from None
                logger.warning(
                    "Cancel check deferred run_id=%s error=%s",
                    lease.run_id,
                    type(exc).__name__,
                )

    async def _register_degraded(self, lease):
        try:
            await self._database(self.store.mark_stream_degraded, lease)
        except LeaseLost:
            return False
        except DATABASE_ERRORS as exc:
            logger.warning(
                "Display degradation unconfirmed run_id=%s error=%s",
                lease.run_id,
                type(exc).__name__,
            )
            return False
        return True

    async def _publisher(self, run, lease, publish_lease):
        streams = self.store.streams
        try:
            if await self._database(self.store.is_stream_degraded, lease.run_id):
                return None
            if streams is not None and await streams.command(streams.client.ping):
                return RunPublisher(
                    streams, run, lease, publish_lease, lambda: self._register_degraded(lease)
                )
        except (*REDIS_ERRORS, *DATABASE_ERRORS):
            pass
        await self._register_degraded(lease)
        return None

    async def _execute(self, run, lease, requested):
        logger.info("Claimed run_id=%s worker_id=%s token=%s", lease.run_id, self.id, lease.token)
        allowed = asyncio.Event()
        allowed.set()
        publish_lease = PublishLease(requested, self.settings.lease_seconds, allowed)
        self.cancel_checks[lease].set()
        visible = VisibleOutput()
        heartbeat = asyncio.create_task(self._heartbeat(lease, allowed, publish_lease))
        cancellation = asyncio.create_task(self._watch_cancellation(lease))
        agent = None
        publisher = None
        scope = active_publisher.set(None)
        try:
            publisher = await self._publisher(run, lease, publish_lease)
            visible.publisher = publisher
            active_publisher.set(publisher)
            if publisher is not None and (claim := run.get("claim_event")) is not None:
                await publisher.offer(WorkerEvent.committed(claim))
            agent = asyncio.create_task(self._run_agent(run, lease, allowed, visible))
            done, _ = await asyncio.wait(
                (agent, heartbeat, cancellation), return_when=asyncio.FIRST_COMPLETED
            )
            if cancellation in done:
                await cancellation
                allowed.clear()
                agent.cancel()
                await asyncio.gather(agent, return_exceptions=True)
                await self._record_failure(lease, None, visible)
            elif heartbeat in done and not agent.done():
                allowed.clear()
                if publisher is not None:
                    publisher.terminal_committed()
                agent.cancel()
                await asyncio.gather(agent, return_exceptions=True)
                logger.info(
                    "Lease stopped run_id=%s worker_id=%s token=%s",
                    lease.run_id,
                    self.id,
                    lease.token,
                )
            else:
                await agent
        except RunCancelled:
            allowed.clear()
            await self._record_failure(lease, None, visible)
        except asyncio.CancelledError:
            allowed.clear()
            if agent is not None:
                agent.cancel()
                await asyncio.gather(agent, return_exceptions=True)
            # stop() expires the lease only after this task and all children exit.
            raise
        finally:
            active_publisher.reset(scope)
            heartbeat.cancel()
            cancellation.cancel()
            await asyncio.gather(heartbeat, cancellation, return_exceptions=True)
            if publisher is not None:
                await publisher.close()

    async def _run_agent(self, run, lease, allowed, visible):
        try:
            remaining = None
            if run.get("execution_deadline") is not None:
                remaining = await self._database(self.store.execution_time_left, lease)
            timer = asyncio.timeout(remaining)
            try:
                async with (
                    pdf_cache.execution(self.cache_dirs, lease, self.settings.pdf_cache_bytes),
                    timer,
                ):
                    await self.agent.execute(run, allowed.wait, visible)
            except (TimeoutError, sa.exc.PendingRollbackError) as exc:
                # SQLAlchemy can replace CancelledError during transaction teardown.
                # Preserve an outstanding handoff cancellation even if the timer fired.
                if (
                    isinstance(exc, sa.exc.PendingRollbackError)
                    and asyncio.current_task().cancelling()
                ):
                    raise asyncio.CancelledError from exc
                if not timer.expired():
                    raise
                # Recheck the database clock before settling a local timer. The database
                # can briefly lag the local clock, especially after resuming the host.
                while True:
                    try:
                        remaining = await self._database(self.store.execution_time_left, lease)
                    except DATABASE_ERRORS:
                        raise RunDeadlineExceeded(lease.run_id) from None
                    await asyncio.sleep(max(remaining, 0.001))
        except RunCancelled:
            raise
        except RunDeadlineExceeded:
            await self._record_failure(lease, EXECUTION_TIMEOUT, visible)
        except LeaseLost:
            if visible.publisher is not None:
                visible.publisher.terminal_committed()
            logger.info(
                "Write fenced run_id=%s worker_id=%s token=%s", lease.run_id, self.id, lease.token
            )
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                raise
            await self._record_failure(lease, SHUTDOWN, visible)
        except ExecutionError as exc:
            await self._record_failure(lease, exc.error, visible)
        except Exception as exc:
            ambiguous = isinstance(
                exc,
                (
                    sa.exc.OperationalError,
                    sa.exc.DisconnectionError,
                    sa.exc.TimeoutError,
                    TimeoutError,
                    ReportVerificationPending,
                ),
            ) or (isinstance(exc, sa.exc.DBAPIError) and exc.connection_invalidated)
            if ambiguous:
                # 写事务回执不明时交给下一代执行重读已提交的边界。
                logger.warning(
                    "Execution deferred run_id=%s token=%s error=%s",
                    lease.run_id,
                    lease.token,
                    type(exc).__name__,
                )
                return
            logger.error(
                "Agent failed run_id=%s worker_id=%s error=%s",
                lease.run_id,
                self.id,
                type(exc).__name__,
            )
            await self._record_failure(
                lease,
                RunError(
                    category="internal",
                    code="internal_error",
                    message="Unexpected runtime failure",
                    source="runtime",
                ),
                visible,
            )

    async def _record_failure(self, lease, error, visible):
        prefix = visible.snapshot()
        arguments = (lease, error) if prefix is None else (lease, error, prefix)
        for attempt in range(self.settings.lease_renew_attempts):
            try:
                await self._database(self.store.fail_run, *arguments)
                return
            except LeaseLost:
                return
            except DATABASE_ERRORS as exc:
                logger.warning(
                    "Failure write deferred run_id=%s worker_id=%s token=%s error=%s",
                    lease.run_id,
                    self.id,
                    lease.token,
                    type(exc).__name__,
                )
                if attempt + 1 < self.settings.lease_renew_attempts:
                    await asyncio.sleep(self._backoff(attempt))

    async def _cleanup(self):
        while not self.stopping.is_set():
            try:
                await self.store.workspace.cleanup.collect_deleted()
                if not self.stopping.is_set():
                    await self.store.workspace.cleanup.collect_uploads()
            except Exception as exc:
                logger.warning(
                    "Cleanup deferred worker_id=%s error=%s", self.id, type(exc).__name__
                )
            if not self.stopping.is_set():
                try:
                    await disk_call(self.cache_dirs.maintain)
                except OSError as exc:
                    logger.warning("Cache scan deferred: %s", type(exc).__name__)
                if not self.stopping.is_set():
                    await asyncio.sleep(self.settings.repair_interval)


@asynccontextmanager
async def running_worker(store, settings, *, model=None, search=None, tools=None):
    attach_stream_hook(store)
    owned_model = OpenAIChatModel(settings) if model is None else None
    try:
        if tools is None:
            if search is None and settings.tavily_api_key:
                search = TavilyWebSearch(settings.tavily_api_key, settings.upstream_timeout)
            tools = ToolRegistry(timeout=settings.upstream_timeout)
            register_web_search(tools, search)
            register_document_tools(tools, store.workspace)
            register_create_task(tools, RunService(store, settings).task_proposals)
            if settings.memory_enabled:
                register_memory(tools, store, settings)
        worker = Worker(
            store,
            AgentLoop(store, model if model is not None else owned_model, tools, settings),
            settings,
        )
        worker.start()
        try:
            yield worker
        finally:
            await worker.stop()
    finally:
        if owned_model is not None:
            await owned_model.close()


async def serve():
    settings = Settings.from_env()
    store = Store(
        settings.database_url,
        settings.database_schema,
        execution_settings=settings,
    )
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()

    def stop(_signal, _frame):
        loop.call_soon_threadsafe(stopping.set)

    signals = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGBREAK"):
        signals.append(signal.SIGBREAK)
    previous = {sig: signal.signal(sig, stop) for sig in signals}
    try:
        await store.check_schema()
        async with (
            open_workspace(store, settings) as workspace,
            open_redis_streams(settings) as streams,
        ):
            store.workspace = workspace
            store.streams = streams
            attach_stream_hook(store)
            async with running_worker(store, settings) as worker:
                listener = asyncio.create_task(stopping.wait())
                try:
                    await asyncio.wait(
                        (worker.poller, listener), return_when=asyncio.FIRST_COMPLETED
                    )
                    if worker.poller.done():
                        await worker.poller
                finally:
                    listener.cancel()
                    await asyncio.gather(listener, return_exceptions=True)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        await store.close()


def main():
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve())


if __name__ == "__main__":
    main()
