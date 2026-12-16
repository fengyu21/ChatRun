"""Process-only fault barriers. Runs the normal worker with selected I/O delayed."""

import asyncio
import contextvars
import json
import os
from pathlib import Path

from app.auth import AuthContext
from app.contracts import RunError
from app.db.context_history import ROLLING_VERSION, ContextHistory
from app.db.run_lease import LeaseLost
from app.db.store import Store
from app.task_proposals import TaskProposalService
from app.worker import main
from app.workspace.storage import Workspace

root = Path(os.environ["P32_PROBE_DIR"])
mode = os.environ["P32_PROBE_MODE"]
report_context = contextvars.ContextVar("report_context")


def mark(name, data=True):
    temporary = root / f"{name}.tmp"
    temporary.write_text(json.dumps(data), encoding="utf-8")
    temporary.replace(root / f"{name}.json")


async def barrier(name):
    while True:
        if (root / f"{name}.json").exists():
            return
        await asyncio.sleep(0.02)


async def cached_run(store, context):
    auth = AuthContext(context.user_id, context.tenant_id, (context.tenant_id,))
    async with store.engine.connect() as db:
        return await store.owned_run(db, auth, context.run_id)


async def stale_writes(store, run, context, verdict):
    lease = context.require_lease()
    history = ContextHistory(store, run, 1)
    error = RunError(category="internal", code="fixture_stale", message="late", source="runtime")
    checkpoint = {
        "id": "stale-checkpoint",
        "tenant_id": context.tenant_id,
        "user_id": context.user_id,
        "conversation_id": run["conversation_id"],
        "policy": ROLLING_VERSION,
        "parent_id": None,
        "summary": "late",
        "covered_through": 1,
        "reference_through": 1,
        "file_ids": [],
        "uncovered_ranges": [],
    }

    async def consume_inputs():
        async with store.transaction() as db:
            await store._conversation(db, history.auth, run["conversation_id"], lock=True)
            active = await store.require_lease(db, lease)
            await store.consume_chat_inputs(db, active, context.step_id, {}, set(), set())

    for name, operation in {
        "first_output": lambda: store.mark_first_output(lease, context.step_id, 1),
        "new_step": lambda: store.start_step(run, "model", 2),
        "step_end": lambda: store.finish_step(lease, context.step_id),
        "success": lambda: store.succeed_run(run, context.step_id, "late"),
        "failure": lambda: store.fail_run(lease, error),
        "pending": consume_inputs,
        "checkpoint": lambda: history.commit(checkpoint, None),
    }.items():
        try:
            await operation()
        except LeaseLost:
            verdict[name] = "fenced"
        else:
            verdict[name] = "accepted"
    mark("stale-result", verdict)


def stale_barriers():
    stage = Workspace.stage_report
    disk_write = Workspace._write_staged_report
    propose = TaskProposalService.propose_from_tool
    renew = Store.renew_lease

    async def capture(self, context, name, content):
        token = report_context.set(context)
        try:
            return await stage(self, context, name, content)
        finally:
            report_context.reset(token)

    async def late_disk(self, row, content):
        context = report_context.get()
        run = await cached_run(self.store, context)
        mark("stale-ready", {"file_id": row["id"]})
        await barrier("stale-release")
        try:
            await disk_write(self, row, content)
        except LeaseLost:
            await stale_writes(self.store, run, context, {"report": "fenced"})
            raise
        await stale_writes(self.store, run, context, {"report": "accepted"})

    async def late_proposal(self, body, context):
        if body.title != "stale-proposal":
            return await propose(self, body, context)
        run = await cached_run(self.store, context)
        mark("stale-ready", {})
        await barrier("stale-release")
        try:
            result = await propose(self, body, context)
        except LeaseLost:
            await stale_writes(self.store, run, context, {"proposal": "fenced"})
            raise
        await stale_writes(self.store, run, context, {"proposal": "accepted"})
        return result

    async def delay_renewal(self, lease, seconds):
        if (root / "stale-release.json").exists():
            await barrier("stale-result")
        return await renew(self, lease, seconds)

    Workspace.stage_report = capture
    Workspace._write_staged_report = late_disk
    TaskProposalService.propose_from_tool = late_proposal
    Store.renew_lease = delay_renewal


def cleanup_barrier():
    unlink = Workspace._unlink_record

    def fail_first(self, row):
        if row["kind"] == "artifact" and not (root / "cleanup-release.json").exists():
            mark("cleanup-failed", row["id"])
            raise OSError("Fixture disk cleanup failure")
        unlink(self, row)

    Workspace._unlink_record = fail_first


def lost_renewal():
    renew = Store.renew_lease
    attempts = 0

    async def uncertain(self, lease, seconds):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            assert await renew(self, lease, seconds)
            mark("renew-uncertain")
            raise OSError("Fixture lost renewal acknowledgement")
        if (root / "renew-uncertain.json").exists() and not (root / "renew-checked.json").exists():
            await barrier("renew-release")
            accepted = await renew(self, lease, seconds)
            mark("renew-checked", accepted)
            return accepted
        return await renew(self, lease, seconds)

    Store.renew_lease = uncertain


def lost_claim():
    claim = Store.claim_run

    async def uncertain(self, *args, **kwargs):
        row = await claim(self, *args, **kwargs)
        if row is not None and not (root / "claim-uncertain.json").exists():
            mark("claim-uncertain", row["id"])
            raise OSError("Fixture lost claim acknowledgement")
        return row

    Store.claim_run = uncertain


if __name__ == "__main__":
    {
        "stale": stale_barriers,
        "cleanup": cleanup_barrier,
        "renew": lost_renewal,
        "claim": lost_claim,
    }[mode]()
    main()
