"""通过独立 worker 入口固定取消竞争窗口。"""

import os

import asyncpg
from app.agent.web_search import TavilyWebSearch
from app.db.store import Store
from app.worker import Worker, main
from app.workspace.reports import Reports
from p32_worker_probe import barrier, cleanup_barrier, mark

MODE = os.environ["P32_PROBE_MODE"]


def ignore_notifications():
    Worker._cancel_notification = lambda *_: None


def hold_reconnect():
    original = asyncpg.connect
    listeners = 0

    async def connect(*args, **kwargs):
        nonlocal listeners
        name = kwargs.get("server_settings", {}).get("application_name", "")
        if name.startswith("run-cancel:"):
            listeners += 1
            if listeners == 2:
                mark("p34-reconnect")
                await barrier("p34-reconnect-release")
        return await original(*args, **kwargs)

    asyncpg.connect = connect


def publish_window():
    publish = Reports.publish_locked
    succeed = Store.succeed_run

    async def publish_then_hold(self, db, row):
        await publish(self, db, row)
        if row["kind"] == "artifact":
            mark("p34-publish", row["id"])
            await barrier("p34-publish-release")
            if MODE == "rollback":
                raise OSError("fixture publication rollback")

    async def hold_before_success(self, run, *args, **kwargs):
        mark("p34-publish", run["id"])
        await barrier("p34-publish-release")
        return await succeed(self, run, *args, **kwargs)

    if MODE == "cancel-first":
        ignore_notifications()
        Store.succeed_run = hold_before_success
    else:
        Reports.publish_locked = publish_then_hold


if __name__ == "__main__":
    TavilyWebSearch.ENDPOINT = os.environ["P33_SEARCH_URL"]
    if MODE == "ignore":
        ignore_notifications()
    elif MODE == "reconnect":
        hold_reconnect()
    elif MODE in {"commit", "rollback", "cancel-first"}:
        publish_window()
    elif MODE == "cleanup":
        cleanup_barrier()
    main()
