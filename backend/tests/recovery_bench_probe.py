"""Test-only worker probe for runtime recovery benchmark.

Records sanitized object-storage PUT/HEAD counters and effective lease settings.
Reuses the exact report-written breakpoint from p33_worker_probe (PUT confirmed
succeeded, tool success receipt not yet committed in PostgreSQL).
"""

import json
import os
from pathlib import Path

from aiohttp import ClientRequest, ClientResponse
from app.agent.web_search import TavilyWebSearch
from app.config import Settings
from app.worker import main
from app.workspace.objects import S3Objects
from app.workspace.reports import Reports
from p32_worker_probe import barrier, mark

MODE = os.environ["P32_PROBE_MODE"]
WORKER_LABEL = os.environ.get("RECOVERY_BENCH_WORKER", "unknown")
PROBE_DIR = Path(os.environ["P32_PROBE_DIR"])

COUNTS = {
    "worker": WORKER_LABEL,
    "pid": os.getpid(),
    "mode": MODE,
    "http_put_sends": 0,
    "http_put_2xx": 0,
    "put_attempts": 0,
    "put_successes": 0,
    "put_errors": 0,
    "head_attempts": 0,
    "head_successes": 0,
    "head_errors": 0,
}


def flush_counts():
    target = PROBE_DIR / f"s3-counts-{WORKER_LABEL}-{os.getpid()}.json"
    staging = target.with_suffix(".json.part")
    staging.write_text(json.dumps(COUNTS, indent=2), encoding="utf-8")
    staging.replace(target)


def install_s3_counters():
    # aiohttp calls send again on a transparent reconnect, below SDK retries.
    original_send = ClientRequest.send
    original_start = ClientResponse.start

    async def send(self, conn):
        if self.method == "PUT":
            COUNTS["http_put_sends"] += 1
            flush_counts()
        return await original_send(self, conn)

    async def start(self, connection):
        response = await original_start(self, connection)
        if self.method == "PUT" and 200 <= self.status < 300:
            COUNTS["http_put_2xx"] += 1
            flush_counts()
        return response

    ClientRequest.send = send
    ClientResponse.start = start
    orig_put = S3Objects.put
    orig_head = S3Objects.head

    async def put(self, key, data, sha256):
        COUNTS["put_attempts"] += 1
        flush_counts()
        try:
            res = await orig_put(self, key, data, sha256)
        except BaseException:
            COUNTS["put_errors"] += 1
            flush_counts()
            raise
        COUNTS["put_successes"] += 1
        flush_counts()
        return res

    async def head(self, key):
        COUNTS["head_attempts"] += 1
        flush_counts()
        try:
            res = await orig_head(self, key)
        except BaseException:
            COUNTS["head_errors"] += 1
            flush_counts()
            raise
        COUNTS["head_successes"] += 1
        flush_counts()
        return res

    S3Objects.put = put
    S3Objects.head = head


def install_report_written_barrier():
    orig_write = Reports._write_staged_report

    async def write(self, row, content):
        await orig_write(self, row, content)
        flush_counts()
        mark(
            "p33-fault",
            {
                "worker": WORKER_LABEL,
                "pid": os.getpid(),
                "file_id": row["id"],
                "step_id": row["step_id"],
                "object_key": row["object_key"],
                "sha256": row["artifact_sha256"],
            },
        )
        await barrier("p33-continue")

    Reports._write_staged_report = write


if __name__ == "__main__":
    TavilyWebSearch.ENDPOINT = os.environ["P33_SEARCH_URL"]
    settings = Settings.from_env()
    COUNTS["effective_settings"] = {
        "lease_seconds": settings.lease_seconds,
        "lease_heartbeat_interval": settings.lease_heartbeat_interval,
        "worker_poll_interval": settings.worker_poll_interval,
        "step_attempts": settings.step_attempts,
        "lease_renew_attempts": settings.lease_renew_attempts,
    }
    flush_counts()
    install_s3_counters()
    if MODE == "report-written":
        install_report_written_barrier()
    main()
