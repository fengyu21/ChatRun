"""Opt-in Round 1 worker fault-recovery benchmark (real isolated RustFS + PostgreSQL).

Measures:
  1. Correctness: same run_id, incremented fencing_token, distinct worker PID/owner,
     original report identity/digest, single published reply, single visible artifact,
     quota settled once, no resend of committed model steps, physical PUT/HEAD counts.
  2. Timing at DEFAULT settings (30s lease, 10s heartbeat, 0.25s worker poll) with NO
     expire_stopped_lease, NO manual clock edits, NO graceful lease release.

Does NOT connect to demo DB, business buckets, or paid model providers.
"""

import asyncio
import json
import os
import secrets
import subprocess
import time
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
import sqlalchemy as sa
from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from app.db.quota import balance
from app.db.schema import file_objects, files, runs, steps, workspace_quotas
from conftest import ROOT, auth, conversation, database_settings, headers
from fastapi import Request
from test_chat_history import transcript
from test_step_recovery import REPORT, Harness33, Upstream33, execution
from test_worker_processes import upstream_server, wait_marker

ENABLED = os.getenv("CHATRUN_RECOVERY_BENCH") == "1"
pytestmark = pytest.mark.skipif(not ENABLED, reason="Set CHATRUN_RECOVERY_BENCH=1")
if ENABLED and (os.getenv("PYTHON_DOTENV_DISABLED") != "1" or os.getenv("TEST_DATABASE_URL")):
    raise pytest.UsageError("Set PYTHON_DOTENV_DISABLED=1 and unset TEST_DATABASE_URL")

DEFAULT_ENV = {
    "P32_LEASE_SECONDS": "30.0",
    "P32_LEASE_HEARTBEAT": "10.0",
    "P32_WORKER_POLL": "0.25",
}
POLL_INTERVAL_S = 0.05


class BenchHarness(Harness33):
    probe_file = "recovery_bench_probe.py"

    def __init__(self, settings, directory, base, s3_env):
        with patch.dict(os.environ, s3_env):
            super().__init__(settings, directory, base)
        assert self.s3 is not None, "Real isolated RustFS S3 config is required"
        self.env.update(DEFAULT_ENV)


def read_s3_counts(directory: Path):
    items = []
    for path in sorted(directory.glob("s3-counts-*.json")):
        items.append(json.loads(path.read_text(encoding="utf-8")))
    return items


@pytest.fixture(scope="module")
def rustfs():
    name = "recovery-bench-rustfs-" + uuid4().hex[:10]
    access = "rb" + secrets.token_hex(8)
    secret = secrets.token_hex(16)
    bucket = "r13-test-" + uuid4().hex[:10]
    subprocess.run(
        [
            "docker",
            "run",
            "--detach",
            "--rm",
            "--pull=never",
            "--name",
            name,
            "--tmpfs",
            "/data:mode=1777",
            "-e",
            "RUSTFS_ADDRESS=:9000",
            "-e",
            f"RUSTFS_ACCESS_KEY={access}",
            "-e",
            f"RUSTFS_SECRET_KEY={secret}",
            "-p",
            "127.0.0.1::9000",
            "rustfs/rustfs:1.1.0",
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    try:
        port = (
            subprocess.check_output(["docker", "port", name, "9000/tcp"], text=True)
            .strip()
            .rsplit(":", 1)[1]
        )
        endpoint = f"http://127.0.0.1:{port}"

        async def init_bucket():
            deadline = time.monotonic() + 30
            last_err = None
            while time.monotonic() < deadline:
                try:
                    async with get_session().create_client(
                        "s3",
                        endpoint_url=endpoint,
                        region_name="us-east-1",
                        aws_access_key_id=access,
                        aws_secret_access_key=secret,
                        config=AioConfig(
                            retries={"total_max_attempts": 1},
                            proxies={},
                            s3={"addressing_style": "path"},
                        ),
                    ) as s3:
                        await s3.create_bucket(Bucket=bucket)
                        return
                except Exception as exc:
                    last_err = exc
                    await asyncio.sleep(0.25)
            logs = await asyncio.to_thread(
                subprocess.run, ["docker", "logs", name], capture_output=True, text=True
            )
            raise RuntimeError(
                f"RustFS did not become ready: {last_err!r}\n{logs.stdout}\n{logs.stderr}"
            )

        asyncio.run(init_bucket())
        yield {
            "R11_PORT": port,
            "R11_ACCESS": access,
            "R11_SECRET": secret,
            "R13_TEST_BUCKET": bucket,
        }
    finally:
        subprocess.run(["docker", "stop", "--time", "5", name], capture_output=True, timeout=15)


async def quota_snapshot(h, expected_bytes):
    owner = auth()
    async with h.store.engine.connect() as db:
        allocated, billable = await balance(db, owner)
        assert allocated == billable == expected_bytes
        return (
            (
                await db.execute(
                    sa.select(workspace_quotas).where(
                        workspace_quotas.c.tenant_id == owner.tenant_id,
                        workspace_quotas.c.user_id == owner.user_id,
                    )
                )
            )
            .mappings()
            .one()
        )


def verify_counts(counts, workers):
    assert [row["worker"] for row in counts] == list(workers)
    for row in counts:
        assert row["effective_settings"]["lease_seconds"] == 30
        assert row["effective_settings"]["lease_heartbeat_interval"] == 10
        assert row["effective_settings"]["worker_poll_interval"] == 0.25
        expected = int(row["worker"] == "a")
        assert row["put_attempts"] == row["put_successes"] == expected
        assert row["http_put_sends"] == row["http_put_2xx"] == expected
    assert counts[-1]["head_successes"] >= 1


async def wait_phase(h, run_id, target, step_id=None):
    # Observe PG time only. Never update the lease from the benchmark.
    query = sa.select(
        runs.c.fencing_token,
        runs.c.worker_id,
        sa.extract("epoch", runs.c.lease_until - sa.func.clock_timestamp()).label("remaining_s"),
    ).where(runs.c.id == run_id)
    if step_id is not None:
        query = query.where(
            sa.exists(
                sa.select(1).where(
                    steps.c.id == step_id,
                    steps.c.run_id == run_id,
                    steps.c.state == "running",
                    steps.c.attempt == 1,
                    steps.c.output_message_id.is_(None),
                )
            )
        )
    async with asyncio.timeout(20 if step_id is None else 7):
        while True:
            async with h.store.engine.connect() as db:
                row = (await db.execute(query)).mappings().one()
            assert row["fencing_token"] == 1
            assert row["remaining_s"] is not None and row["remaining_s"] > 0
            if target is None or abs(float(row["remaining_s"]) - target) < 0.15:
                return row
            await asyncio.sleep(0.08)


async def _run_normal(tmp_path, rustfs_env):
    upstream = Upstream33()
    async with upstream_server(upstream, search=upstream.search) as base:
        h = BenchHarness(await database_settings(tmp_path), tmp_path, base, rustfs_env)
        try:
            await h.start_api()
            conv = await conversation(h.client)
            await quota_snapshot(h, 0)
            worker_a = await h.worker("a", "plain", RECOVERY_BENCH_WORKER="a", **DEFAULT_ENV)
            await asyncio.sleep(0.5)
            t_start = time.monotonic()
            run_id = await h.send(conv, "report-only")
            public, trace, rows = await execution(h, run_id)
            t_terminal = time.monotonic()
            (report,) = public["artifacts"]
            download = f"/files/{report['id']}/content"
            resp = await h.client.get(download, headers=headers())
            assert resp.status_code == 200 and resp.text == REPORT
            t_readable = time.monotonic()
            msgs = await transcript(h.client, conv)
            assistant_msgs = [m for m in msgs if m["role"] == "assistant" and m["published"]]
            assert len(assistant_msgs) == 1
            quota_row = await quota_snapshot(h, len(REPORT.encode()))
            file_row = await h.row(files, report["id"])
            assert (file_row["tenant_id"], file_row["user_id"]) == (
                auth().tenant_id,
                auth().user_id,
            )
            async with h.store.engine.connect() as db:
                obj_rows = (
                    (
                        await db.execute(
                            sa.select(file_objects).where(file_objects.c.file_id == report["id"])
                        )
                    )
                    .mappings()
                    .all()
                )
            run_row = await h.row(runs, run_id)
            await worker_a.kill()
            counts = read_s3_counts(tmp_path)
            assert len(obj_rows) == 1
            assert len(upstream.requests["report-only"]) == 2
            assert sum(e["type"] == "artifact.created" for e in trace) == 1
            verify_counts(counts, "a")
            return {
                "group": "normal",
                "status": "passed",
                "run_id": run_id,
                "fencing_token": run_row["fencing_token"],
                "worker_owner": run_row["worker_id"],
                "file_id": report["id"],
                "object_rows": len(obj_rows),
                "model_requests": len(upstream.requests["report-only"]),
                "published_replies": len(assistant_msgs),
                "visible_artifacts": len(public["artifacts"]),
                "artifact_created_events": sum(e["type"] == "artifact.created" for e in trace),
                "quota_bytes": quota_row["quota_bytes"],
                "quota_allocated_bytes": quota_row["allocated_bytes"],
                "report_bytes": len(REPORT.encode()),
                "end_to_end_s": round(t_terminal - t_start, 3),
                "send_to_readable_s": round(t_readable - t_start, 3),
                "poll_interval_s": POLL_INTERVAL_S,
                "s3_counts": counts,
                "step_attempts": [(r["kind"], r["tool_name"], r["attempt"]) for r in rows],
            }
        finally:
            await h.close()


class GatedModel(Upstream33):
    """Hold the first scripted answer while B starts, outside the tool timeout."""

    async def complete(self, request: Request):
        self.started["first"].set()
        await self.release["first"].wait()
        return await super().complete(request)


async def _run_fault(tmp_path, rustfs_env, target=None):
    upstream = GatedModel() if target is not None else Upstream33()
    async with upstream_server(upstream, search=upstream.search) as base:
        h = BenchHarness(await database_settings(tmp_path), tmp_path, base, rustfs_env)
        try:
            await h.start_api()
            conv = await conversation(h.client)
            await quota_snapshot(h, 0)
            # Start Worker A first so A claims the Run and hits report-written
            worker_a = await h.worker(
                "a", "report-written", RECOVERY_BENCH_WORKER="a", **DEFAULT_ENV
            )
            t_start = time.monotonic()
            run_id = await h.send(conv, "report-only")
            if target is not None:
                try:
                    await asyncio.wait_for(upstream.started["first"].wait(), timeout=10)
                    worker_b = await h.worker(
                        "b", "plain", RECOVERY_BENCH_WORKER="b", **DEFAULT_ENV
                    )
                    # Aim four seconds ahead. For 29 s, cross a natural heartbeat.
                    await wait_phase(h, run_id, {29: 23, 25: 29, 21: 25}[target])
                finally:
                    upstream.release["first"].set()
                fault = await wait_marker(h, "p33-fault")
            else:
                fault = await wait_marker(h, "p33-fault")
                worker_b = await h.worker("b", "plain", RECOVERY_BENCH_WORKER="b", **DEFAULT_ENV)

            # Verify object already exists in real RustFS and PG has NO succeeded tool receipt yet
            obj_bytes = await h.read_object(fault["object_key"])
            assert obj_bytes == REPORT.encode(), "Object must exist in RustFS at breakpoint"
            report_before = await h.row(files, fault["file_id"])
            assert report_before["state"] == "staged"
            download = f"/files/{fault['file_id']}/content"
            assert (await h.client.get(download, headers=headers())).status_code == 404

            async with h.store.engine.connect() as db:
                step_before = (
                    (await db.execute(sa.select(steps).where(steps.c.id == fault["step_id"])))
                    .mappings()
                    .one()
                )
                assert step_before["state"] == "running"
                assert step_before["output_message_id"] is None
            await quota_snapshot(h, len(REPORT.encode()))
            row_and_rem = await wait_phase(h, run_id, target, fault["step_id"])
            token_before = row_and_rem["fencing_token"]
            owner_before = row_and_rem["worker_id"]
            pg_remaining_lease_s = float(row_and_rem["remaining_s"])

            # Hard-kill Worker A (NO expire_stopped_lease, NO graceful release!)
            t_kill_issued = time.monotonic()
            await worker_a.kill()
            t_a_exited = time.monotonic()

            # Observe the new lease generation, terminal state and first successful download.
            t_b_claimed = None
            owner_after = None
            t_terminal = None
            t_readable = None
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                async with h.store.engine.connect() as db:
                    r = (
                        (
                            await db.execute(
                                sa.select(
                                    runs.c.state, runs.c.fencing_token, runs.c.worker_id
                                ).where(runs.c.id == run_id)
                            )
                        )
                        .mappings()
                        .one()
                    )
                if t_b_claimed is None and r["fencing_token"] > token_before:
                    t_b_claimed = time.monotonic()
                    owner_after = r["worker_id"]
                if t_terminal is None and r["state"] in {"succeeded", "failed", "cancelled"}:
                    t_terminal = time.monotonic()
                if t_terminal is not None and t_readable is None:
                    resp = await h.client.get(download, headers=headers())
                    if resp.status_code == 200 and resp.text == REPORT:
                        t_readable = time.monotonic()
                        break
                await asyncio.sleep(POLL_INTERVAL_S)

            assert t_b_claimed is not None, "Worker B did not take over within 90s"
            assert t_terminal is not None, "Run did not reach terminal state within 90s"
            assert t_readable is not None, "Report did not become readable within 90s"

            public, trace, rows = await execution(h, run_id)
            run_after = await h.row(runs, run_id)
            assert run_after["fencing_token"] == token_before + 1
            assert owner_before.startswith(f"worker_{fault['pid']}_")
            assert owner_after and owner_after.startswith(f"worker_{worker_b.process.pid}_")
            assert worker_b.process.pid != fault["pid"]
            (report,) = public["artifacts"]
            assert report["id"] == fault["file_id"]
            report_after = await h.row(files, report["id"])
            assert report_after["artifact_sha256"] == fault["sha256"]
            assert sum(e["type"] == "artifact.created" for e in trace) == 1
            msgs = await transcript(h.client, conv)
            assistant_msgs = [m for m in msgs if m["role"] == "assistant" and m["published"]]
            assert len(assistant_msgs) == 1
            assert len(upstream.requests["report-only"]) == 2
            tool_step = next(r for r in rows if r["id"] == fault["step_id"])
            assert tool_step["attempt"] == 1

            quota_row = await quota_snapshot(h, len(REPORT.encode()))
            file_row = await h.row(files, report["id"])
            assert (file_row["tenant_id"], file_row["user_id"]) == (
                auth().tenant_id,
                auth().user_id,
            )
            async with h.store.engine.connect() as db:
                obj_rows = (
                    (
                        await db.execute(
                            sa.select(file_objects).where(file_objects.c.file_id == report["id"])
                        )
                    )
                    .mappings()
                    .all()
                )

            await worker_b.kill()
            counts = read_s3_counts(tmp_path)
            assert len(obj_rows) == 1
            assert len(upstream.requests["report-only"]) == 2
            assert sum(e["type"] == "artifact.created" for e in trace) == 1
            verify_counts(counts, "ab")
            assert counts[1]["pid"] == worker_b.process.pid
            return {
                "target_remaining_s": target,
                "group": "fault-report-written",
                "status": "passed",
                "run_id": run_id,
                "token_before": token_before,
                "token_after": run_after["fencing_token"],
                "owner_before": owner_before,
                "owner_after": owner_after,
                "pid_a": fault["pid"],
                "file_id": report["id"],
                "sha256": fault["sha256"],
                "object_rows": len(obj_rows),
                "model_requests": len(upstream.requests["report-only"]),
                "published_replies": len(assistant_msgs),
                "visible_artifacts": len(public["artifacts"]),
                "artifact_created_events": sum(e["type"] == "artifact.created" for e in trace),
                "quota_bytes": quota_row["quota_bytes"],
                "quota_allocated_bytes": quota_row["allocated_bytes"],
                "report_bytes": len(REPORT.encode()),
                "pg_remaining_lease_at_kill_s": round(pg_remaining_lease_s, 3),
                "kill_exit_s": round(t_a_exited - t_kill_issued, 3),
                "kill_to_takeover_s": round(t_b_claimed - t_kill_issued, 3),
                "kill_to_terminal_s": round(t_terminal - t_kill_issued, 3),
                "kill_to_readable_s": round(t_readable - t_kill_issued, 3),
                "end_to_end_s": round(t_terminal - t_start, 3),
                "send_to_readable_s": round(t_readable - t_start, 3),
                "poll_interval_s": POLL_INTERVAL_S,
                "s3_counts": counts,
                "step_attempts": [(r["kind"], r["tool_name"], r["attempt"]) for r in rows],
            }
        finally:
            await h.close()


async def test_round1_recovery_smoke(tmp_path, rustfs):
    normal_dir = tmp_path / "normal"
    fault_dir = tmp_path / "fault"
    normal_dir.mkdir(parents=True, exist_ok=True)
    fault_dir.mkdir(parents=True, exist_ok=True)
    normal = await _run_normal(normal_dir, rustfs)
    fault = await _run_fault(fault_dir, rustfs)
    rev = (
        await asyncio.to_thread(
            subprocess.check_output, ["git", "rev-parse", "--short=7", "HEAD"], cwd=ROOT, text=True
        )
    ).strip()
    out_dir = ROOT / ".tmp" / "runtime-recovery-bench"
    out_dir.mkdir(parents=True, exist_ok=True)
    report = {
        "revision": rev,
        "object_store": "rustfs/rustfs:1.1.0 (isolated disposable container, tmpfs)",
        "database": "postgres:17-alpine (isolated disposable container, tmpfs)",
        "default_env": DEFAULT_ENV,
        "samples": [normal, fault],
    }
    target = out_dir / f"smoke-{uuid4().hex}.json"
    target.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


@pytest.mark.skipif(not os.getenv("RECOVERY_BATCH"), reason="Explicit timing batch only")
@pytest.mark.parametrize("sample", range(6))
async def test_natural_expiry_matrix(tmp_path, rustfs, sample):
    batch = os.environ["RECOVERY_BATCH"]
    assert len(batch) == 32 and all(c in "0123456789abcdef" for c in batch)
    lane = int(os.environ["RECOVERY_LANE"])
    assert 0 <= lane < 5
    # Each independent controller measures two repetitions of all three phases.
    target = (29, 25, 21)[(lane + sample) % 3]
    folder = ROOT / ".tmp" / "runtime-recovery-bench" / batch
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{lane}-{sample}.json"
    record = dict(lane=lane, sample=sample, target_remaining_s=target, status="started")
    with path.open("x", encoding="utf8") as f:
        json.dump(record, f)
    try:
        record.update(await _run_fault(tmp_path, rustfs, target))
    except BaseException as exc:
        record.update(status="failed", error=type(exc).__name__)
        raise
    finally:
        path.write_text(json.dumps(record, indent=2), encoding="utf8")
