import asyncio
import logging
from contextlib import suppress
from datetime import datetime

import sqlalchemy as sa

from app.config import Settings
from app.db.store import Store
from app.schedules import ScheduleStore, utc_now
from app.task_proposals import TaskProposalService
from app.tasks import TaskService

logger = logging.getLogger(__name__)
SCHEDULE_SCAN_BATCH_SIZE = 32
SCHEDULER_LOCK_PREFIX = "chatrun:schedule_scan:"


class RunService:
    def __init__(self, store: Store, settings: Settings, *, clock=utc_now):
        self.store, self.settings = store, settings
        self.schedules = ScheduleStore(store, clock)
        self.tasks = TaskService(self)
        self.task_proposals = TaskProposalService(self)
        self.scheduler: asyncio.Task | None = None
        self._schedule_scan_after: tuple[datetime, str] | None = None

    async def scan_due(self) -> list[str]:
        now = self.schedules.clock()
        candidates = await self.schedules.due_candidates(
            now, limit=SCHEDULE_SCAN_BATCH_SIZE, after=self._schedule_scan_after
        )
        # 满批后从下一页继续，避免持续失败的计划占满每次扫描。
        self._schedule_scan_after = (
            tuple(candidates[-1]) if len(candidates) == SCHEDULE_SCAN_BATCH_SIZE else None
        )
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

    async def start(self) -> None:
        self.scheduler = asyncio.create_task(self._schedule(), name="schedule-scan")

    async def _schedule(self) -> None:
        key = SCHEDULER_LOCK_PREFIX + self.settings.database_schema
        while True:
            try:
                # 扫描互斥：同一时刻只有一个 API 或独立调度进程执行到期扫描；
                # 不保证每个扫描周期恰好扫一次，事务结束或持有者退出时锁自动释放。
                async with self.store.engine.begin() as db:
                    acquired = await db.scalar(
                        sa.select(sa.func.pg_try_advisory_xact_lock(sa.func.hashtext(key)))
                    )
                    if acquired:
                        await self.scan_due()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Schedule scan failed")
            await asyncio.sleep(self.settings.schedule_scan_interval)

    async def stop(self) -> None:
        if self.scheduler is not None:
            self.scheduler.cancel()
            with suppress(asyncio.CancelledError):
                await self.scheduler
