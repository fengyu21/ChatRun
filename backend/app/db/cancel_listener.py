import asyncio
import logging

import asyncpg

from app.db.run_lease import CANCEL_CHANNEL

logger = logging.getLogger(__name__)


async def listen_for_cancellation(
    url, worker_id, on_cancel, on_connected, *, database_timeout, interval
):
    await listen_for_database_notifications(
        url,
        CANCEL_CHANNEL,
        f"run-cancel:{worker_id}",
        on_cancel,
        on_connected,
        database_timeout=database_timeout,
        interval=interval,
    )


async def listen_for_database_notifications(
    url, channel, client_name, on_notice, on_connected, *, database_timeout, interval
):
    # LISTEN 专用会话不持有事务，也不占执行和续租连接池。
    dsn = url.set(drivername="postgresql").render_as_string(hide_password=False)
    while True:
        conn = None
        disconnected = asyncio.Event()

        def closed(_conn, event=disconnected):
            event.set()

        try:
            conn = await asyncpg.connect(
                dsn,
                timeout=database_timeout,
                command_timeout=database_timeout,
                server_settings={"application_name": client_name},
            )
            conn.add_termination_listener(closed)
            await conn.add_listener(channel, on_notice)
            # 先完成 LISTEN，再重读标记，覆盖连接与重连窗口。
            on_connected()
            await disconnected.wait()
        except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
            logger.warning(
                "Database listener reconnect application=%s error=%s",
                client_name,
                type(exc).__name__,
            )
        finally:
            if conn is not None and not conn.is_closed():
                try:
                    await conn.close(timeout=database_timeout)
                except (asyncpg.PostgresError, OSError, TimeoutError):
                    conn.terminate()
        await asyncio.sleep(interval)
