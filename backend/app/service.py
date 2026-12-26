import asyncio
import logging
from contextlib import suppress

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.config import Settings
from app.db.schema import scheduler_lock_engine
from app.db.store import Store
from app.schedules import ScheduleStore
from app.task_proposals import TaskProposalService
from app.tasks import TaskService

logger = logging.getLogger(__name__)
SCHEDULE_SCAN_BATCH_SIZE = 32
SCHEDULER_LOCK_CLASS = 0x53434844  # 'SCHD' in 2-arg (int4, int4) PG advisory lock space


class RunService:
    def __init__(self, store: Store, settings: Settings, *, clock=None):
        self.store, self.settings = store, settings
        self.schedules = ScheduleStore(store, clock)
        self.tasks = TaskService(self)
        self.task_proposals = TaskProposalService(self)
        self.scheduler: asyncio.Task | None = None
        self._lock_engine: AsyncEngine | None = None
        self._lock_conn: AsyncConnection | None = None

    async def scan_due(self) -> list[str]:
        now, candidates = await self.schedules.scan_page(SCHEDULE_SCAN_BATCH_SIZE)
        claimed = []
        for _, schedule_id in candidates:
            try:
                run_id = await self.schedules.claim_due(schedule_id, now)
            except Exception as exc:
                logger.warning(
                    "Schedule claim deferred schedule_id=%s exception_type=%s",
                    schedule_id,
                    type(exc).__name__,
                )
                continue
            if run_id is not None:
                claimed.append(run_id)
        return claimed

    def _ensure_lock_engine(self) -> AsyncEngine:
        if self._lock_engine is None:
            self._lock_engine = scheduler_lock_engine(
                self.store.database_url,
                self.store.schema,
                timeout=max(self.settings.worker_db_timeout, 1.0),
            )
        return self._lock_engine

    async def _ensure_lock_connection(self) -> AsyncConnection:
        engine = self._ensure_lock_engine()
        if self._lock_conn is None or self._lock_conn.closed or self._lock_conn.invalidated:
            self._lock_conn = None
            async with asyncio.timeout(self.settings.worker_db_timeout):
                self._lock_conn = await engine.connect()
        return self._lock_conn

    async def _discard_lock_connection(self) -> None:
        conn, self._lock_conn = self._lock_conn, None
        if conn is None:
            return
        cleanup_timeout = min(self.settings.worker_db_timeout, 2.0)
        try:
            async with asyncio.timeout(cleanup_timeout):
                await conn.invalidate()
        except Exception:
            pass
        finally:
            try:
                async with asyncio.timeout(cleanup_timeout):
                    await conn.close()
            except Exception:
                pass

    async def _acquire_scheduler_lock(self, conn: AsyncConnection) -> bool:
        async with asyncio.timeout(self.settings.worker_db_timeout):
            return bool(
                await conn.scalar(
                    sa.select(
                        sa.func.pg_try_advisory_lock(
                            sa.cast(SCHEDULER_LOCK_CLASS, sa.Integer),
                            sa.func.hashtext(self.store.schema),
                        )
                    )
                )
            )

    async def _unlock_scheduler_lock(self, conn: AsyncConnection) -> bool:
        async with asyncio.timeout(self.settings.worker_db_timeout):
            return bool(
                await conn.scalar(
                    sa.select(
                        sa.func.pg_advisory_unlock(
                            sa.cast(SCHEDULER_LOCK_CLASS, sa.Integer),
                            sa.func.hashtext(self.store.schema),
                        )
                    )
                )
            )

    async def _run_locked_scan(self) -> None:
        conn = await self._ensure_lock_connection()
        reusable = False
        try:
            acquired = await self._acquire_scheduler_lock(conn)
            if not acquired:
                reusable = True
                return
            scan_error: Exception | None = None
            try:
                await self.scan_due()
            except Exception as exc:
                scan_error = exc
            unlocked = await self._unlock_scheduler_lock(conn)
            if unlocked:
                reusable = True
            else:
                logger.warning(
                    "Scheduler advisory unlock returned false schema=%s",
                    self.store.schema,
                )
            if scan_error is not None:
                raise scan_error
        finally:
            if not reusable:
                await self._discard_lock_connection()

    async def start(self) -> None:
        self._ensure_lock_engine()
        self.scheduler = asyncio.create_task(self._schedule(), name="schedule-scan")

    async def _schedule(self) -> None:
        failures = 0
        try:
            while True:
                try:
                    # 扫描互斥：使用独立 NullPool AUTOCOMMIT 会话持有双 int4 会话级咨询锁，
                    # 与业务连接池隔离且不产生 idle in transaction。
                    await self._run_locked_scan()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    failures += 1
                    logger.exception("Schedule scan failed")
                else:
                    failures = 0 if self._lock_conn is not None else failures + 1
                interval = self.settings.schedule_scan_interval
                if failures:
                    delay = min(interval * (2 ** min(failures - 1, 4)), max(interval, 10.0))
                else:
                    delay = interval
                await asyncio.sleep(delay)
        finally:
            await self._discard_lock_connection()

    async def stop(self) -> None:
        if self.scheduler is not None:
            self.scheduler.cancel()
            with suppress(asyncio.CancelledError):
                await self.scheduler
            self.scheduler = None
        await self._discard_lock_connection()
        if self._lock_engine is not None:
            engine, self._lock_engine = self._lock_engine, None
            with suppress(Exception):
                async with asyncio.timeout(min(self.settings.shutdown_timeout, 5.0)):
                    await engine.dispose()
