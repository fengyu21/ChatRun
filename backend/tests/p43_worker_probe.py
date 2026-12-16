"""Run the real worker with barriers around durable execution boundaries."""

import os

from app.agent.tools import ToolRegistry
from app.agent.web_search import TavilyWebSearch
from app.contracts import ToolResult
from app.db.execution import RunExecution
from app.db.store import Store
from app.worker import main
from app.workspace.storage import Workspace
from p32_worker_probe import barrier, mark, mode


async def stop(run_id, step_id=None):
    mark("p43-held", {"run_id": run_id, "step_id": step_id})
    await barrier("p43-continue")


def install():
    if mode == "model-authorized":
        original = RunExecution.begin_attempt

        async def begin(self, step_id, limit):
            result = await original(self, step_id, limit)
            if result[0] is not None:
                await stop(self.lease.run_id, step_id)
            return result

        RunExecution.begin_attempt = begin
    elif mode == "between":
        original = Store.finish_step

        async def finish(self, lease, step_id, *args, **kwargs):
            result = await original(self, lease, step_id, *args, **kwargs)
            output = kwargs.get("output")
            if isinstance(output, ToolResult) and output.name == "web_search":
                await stop(lease.run_id, step_id)
            return result

        Store.finish_step = finish
    elif mode == "final":
        original = RunExecution.save_final_response

        async def save(self, step_id, output, usage):
            await original(self, step_id, output, usage)
            await stop(self.lease.run_id, step_id)

        RunExecution.save_final_response = save
    elif mode == "report-authorized":
        original = ToolRegistry.dispatch

        async def dispatch(self, name, arguments, context):
            if name == "create_report":
                await stop(context.run_id, context.step_id)
            return await original(self, name, arguments, context)

        ToolRegistry.dispatch = dispatch
    elif mode == "report-written":
        original = Workspace._write_staged_report

        async def write(self, row, content):
            await original(self, row, content)
            await stop(row["run_id"], row["step_id"])

        Workspace._write_staged_report = write
    elif mode == "retry":
        original = RunExecution.record_error

        async def record(self, step_id, error, *args, **kwargs):
            result = await original(self, step_id, error, *args, **kwargs)
            if result and error.error.code == "search_http_transient":
                await stop(self.lease.run_id, step_id)
            return result

        RunExecution.record_error = record


if __name__ == "__main__":
    TavilyWebSearch.ENDPOINT = os.environ["P33_SEARCH_URL"]
    install()
    main()
