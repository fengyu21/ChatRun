"""Standalone schedule scanner. API instances can disable their embedded loop."""

import asyncio
import logging
import signal

from app.config import Settings
from app.db.store import Store
from app.service import RunService

logger = logging.getLogger(__name__)


async def serve() -> None:
    settings = Settings.from_env()
    store = Store(
        settings.database_url,
        settings.database_schema,
        execution_settings=settings,
    )
    service = RunService(store, settings)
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
        await service.start()
        assert service.scheduler is not None
        listener = asyncio.create_task(stopping.wait(), name="scheduler-stop")
        try:
            await asyncio.wait(
                (service.scheduler, listener), return_when=asyncio.FIRST_COMPLETED
            )
            if service.scheduler.done():
                await service.scheduler
                if not stopping.is_set():
                    raise RuntimeError("Schedule scanner loop exited unexpectedly")
        finally:
            listener.cancel()
            await asyncio.gather(listener, return_exceptions=True)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        try:
            await service.stop()
        finally:
            await store.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve())


if __name__ == "__main__":
    main()
