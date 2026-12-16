"""在生产 worker 入口前安装可控的故障屏障。"""

import os

from app.agent.web_search import TavilyWebSearch
from app.contracts import ModelResponse, ToolResult
from app.db.execution import RunExecution
from app.db.store import Store
from app.task_proposals import TaskProposalService
from app.worker import main
from app.workspace.storage import Workspace
from p32_worker_probe import barrier, mark

MODE = os.environ["P32_PROBE_MODE"]


async def stop_at(marker="p33-fault", **payload):
    mark(marker, payload)
    await barrier("p33-continue")


def after_step():
    original = Store.finish_step

    async def finish(self, lease, step_id, *args, **kwargs):
        result = await original(self, lease, step_id, *args, **kwargs)
        output = kwargs.get("output")
        match = (
            isinstance(output, ModelResponse) and output.tool_calls and MODE == "model-committed"
        ) or (
            isinstance(output, ToolResult)
            and output.name == "web_search"
            and MODE == "search-committed"
        )
        if match:
            await stop_at(step_id=step_id, generation=lease.token)
        return result

    Store.finish_step = finish


def report_stage():
    original = Workspace._write_staged_report

    async def write(self, row, content):
        if MODE == "report-written":
            await original(self, row, content)
        elif MODE == "report-partial":
            with self.open_stage(row) as stream:
                stream.write(content[:5])
        await stop_at(file_id=row["id"], step_id=row["step_id"])

    Workspace._write_staged_report = write


def after_move():
    original = Workspace.move_into_place

    async def move(self, row):
        await original(self, row)
        if row["kind"] == "artifact":
            await stop_at(file_id=row["id"], step_id=row["step_id"])

    Workspace.move_into_place = move


def after_proposal():
    original = TaskProposalService.propose_from_tool

    async def propose(self, body, context, **kwargs):
        result = await original(self, body, context, **kwargs)
        if result and not kwargs.get("verify_only"):
            await stop_at(proposal_id=result.proposal_id, step_id=context.step_id)
        return result

    TaskProposalService.propose_from_tool = propose


def after_error():
    original = RunExecution.record_error

    async def record(self, step_id, error, *args, **kwargs):
        result = await original(self, step_id, error, *args, **kwargs)
        if result and error.error.code == "search_http_transient":
            await stop_at(step_id=step_id)
        return result

    RunExecution.record_error = record


def before_send():
    original = RunExecution.begin_attempt

    async def begin(self, step_id, limit):
        result = await original(self, step_id, limit)
        if result[0] is not None:
            await stop_at(
                os.environ.get("P33_REGISTERED_MARKER", "p33-fault"),
                step_id=step_id,
                attempt=result[0],
                generation=self.lease.token,
            )
        return result

    RunExecution.begin_attempt = begin


def after_output_marker():
    original = Store.mark_first_output

    async def record(self, lease, step_id, attempt):
        await original(self, lease, step_id, attempt)
        if any(
            row["id"] == step_id and row["iteration"] == 2
            for row in await self.list_steps(lease.run_id)
        ):
            await stop_at(step_id=step_id, generation=lease.token)

    Store.mark_first_output = record


def after_final_response():
    original = RunExecution.save_final_response

    async def save(self, step_id, output, usage):
        await original(self, step_id, output, usage)
        await stop_at(step_id=step_id, generation=self.lease.token)

    RunExecution.save_final_response = save


if __name__ == "__main__":
    TavilyWebSearch.ENDPOINT = os.environ["P33_SEARCH_URL"]
    hooks = {
        "model-committed": after_step,
        "search-committed": after_step,
        "report-reserved": report_stage,
        "report-partial": report_stage,
        "report-written": report_stage,
        "report-moved": after_move,
        "proposal": after_proposal,
        "retry": after_error,
        "registered": before_send,
        "first-output-marked": after_output_marker,
        "final-output-saved": after_final_response,
    }
    if MODE != "plain":
        hooks[MODE]()
    main()
