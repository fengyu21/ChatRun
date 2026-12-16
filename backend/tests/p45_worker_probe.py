"""Pause a production worker at memory and tool recovery boundaries."""

from app.db.execution import RunExecution
from app.db.store import Store
from app.memory import MemoryService
from app.worker import main
from p32_worker_probe import barrier, mark, mode

if mode == "memory-effect":
    original = MemoryService.call

    async def memory_call(self, args, context, *, recover=False):
        result = await original(self, args, context, recover=recover)
        if not recover and result.status == "ok":
            mark("p45-held", {"run_id": context.run_id, "step_id": context.step_id})
            await barrier("p45-continue")
        return result

    MemoryService.call = memory_call
elif mode == "legacy-manifest":
    original_checkpoint = RunExecution.checkpoint_model

    async def checkpoint(self, step_id, request, context, references):
        await original_checkpoint(self, step_id, request, context, references)
        mark("p45-held", {"run_id": self.lease.run_id, "step_id": step_id})
        await barrier("p45-continue")

    RunExecution.checkpoint_model = checkpoint
elif mode == "tool-unregistered":
    original_start = Store.start_step

    async def start_step(self, run, kind, iteration, *, execution=None, **kwargs):
        if kind == "tool":
            mark("p45-held", {"run_id": run["id"], "budget": execution["budget"]})
            await barrier("p45-continue")
        return await original_start(self, run, kind, iteration, execution=execution, **kwargs)

    Store.start_step = start_step


if __name__ == "__main__":
    main()
