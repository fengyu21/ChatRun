import asyncio
import logging
from contextlib import suppress
from datetime import datetime

from app.config import Settings
from app.db.store import Store
from app.schedules import ScheduleStore, utc_now
from app.task_proposals import TaskProposalService
from app.tasks import TaskService

logger = logging.getLogger(__name__)
SCHEDULE_SCAN_BATCH_SIZE = 32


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
        while True:
            try:
                await self.scan_due()
            except Exception:
                logger.exception("Schedule scan failed")
            await asyncio.sleep(self.settings.schedule_scan_interval)

    async def stop(self) -> None:
        if self.scheduler is not None:
            self.scheduler.cancel()
            with suppress(asyncio.CancelledError):
                await self.scheduler
