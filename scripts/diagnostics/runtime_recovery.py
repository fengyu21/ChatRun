"""Run five staggered, isolated Worker recovery lanes or summarize a saved batch."""

import argparse
import concurrent.futures
import json
import os
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / ".tmp/runtime-recovery-bench"


def lane_run(batch, lane):
    time.sleep(lane * 6)
    folder = OUTPUT / batch
    env = dict(
        os.environ,
        RECOVERY_BATCH=batch,
        RECOVERY_LANE=str(lane),
        TEST_DATABASE_URL="",
        PYTHON_DOTENV_DISABLED="1",
        PYTHONUTF8="1",
        CHATRUN_RECOVERY_BENCH="1",
    )
    with (folder / f"lane{lane}.log").open("x", encoding="utf8") as log:
        completed = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "pytest",
                "-p",
                "no:cacheprovider",
                "-q",
                "backend/tests/test_runtime_recovery_bench.py",
                "-k",
                "matrix",
                "--tb=short",
                "--show-capture=no",
                f"--basetemp={folder}/tmp{lane}",
            ],
            env=env,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=False,
        )
    print(f"lane {lane} exit {completed.returncode}", flush=True)
    return completed.returncode


def summarize(batch, include=None):
    folder = OUTPUT / batch
    data = [json.loads(p.read_text(encoding="utf8")) for p in sorted(folder.glob("?-?.json"))]
    if include:
        extra = OUTPUT / include
        extra_rows = [
            json.loads(p.read_text(encoding="utf8")) for p in sorted(extra.glob("?-?.json"))
        ]
        if not extra_rows or include == batch:
            raise ValueError("Expected a separate nonempty batch")
        print(f"Supplement {include} adds {len(extra_rows)} records")
        data.extend(extra_rows)
    passed = [d for d in data if d["status"] == "passed"]
    print(
        f"Batch {batch}: {len(data)} records, {len(passed)} passed. Timing only successful trials."
    )
    for row in data:
        if row["status"] != "passed":
            print(row["lane"], row["sample"], row["status"], row.get("error"))
    for row in passed:
        row["after_expiry"] = row["kill_to_takeover_s"] - row["pg_remaining_lease_at_kill_s"]
    for target in (29, 25, 21, None):
        rows = [d for d in passed if target is None or d["target_remaining_s"] == target]
        if not rows:
            continue
        print(f"Remaining {target or 'all'} n={len(rows)}, min / median / max (s)")
        for key in (
            "pg_remaining_lease_at_kill_s",
            "kill_to_takeover_s",
            "after_expiry",
            "kill_to_terminal_s",
            "kill_to_readable_s",
        ):
            values = [d[key] for d in rows]
            print(f"{key}: {min(values):.3f} / {statistics.median(values):.3f} / {max(values):.3f}")
    return (
        len(passed) == 30
        and len({d["run_id"] for d in passed}) == 30
        and {(d["lane"], d["sample"]) for d in passed}
        == {(i, j) for i in range(5) for j in range(6)}
        and all(sum(d["target_remaining_s"] == t for d in passed) == 10 for t in (21, 25, 29))
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--run", action="store_true", help="Start isolated Docker tests")
    mode.add_argument("--summary", type=uuid.UUID, help="Existing batch UUID, no Docker required")
    parser.add_argument("--include", type=uuid.UUID, help="Include an explicit supplemental batch")
    args = parser.parse_args()
    if args.include and not args.summary:
        parser.error("--include requires --summary")
    if args.summary:
        return int(not summarize(args.summary.hex, args.include.hex if args.include else None))
    batch = uuid.uuid4().hex
    folder = OUTPUT / batch
    folder.mkdir(parents=True)
    print(batch, flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        codes = list(pool.map(lambda lane: lane_run(batch, lane), range(5)))
    return int(not summarize(batch) or any(codes))


if __name__ == "__main__":
    raise SystemExit(main())
