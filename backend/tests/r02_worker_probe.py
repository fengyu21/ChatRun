from app.agent.model import OpenAIChatModel
from app.contracts import ModelDelta, ModelResponse
from app.db.context_history import ContextHistory
from app.db.execution import RunExecution
from app.worker import main
from p32_worker_probe import barrier, mark, mode

checkpoint = RunExecution.checkpoint_model


async def held(self, step_id, *args):
    if mode == "after":
        await checkpoint(self, step_id, *args)
    mark("freeze-held", {"run_id": self.lease.run_id, "step_id": step_id})
    await barrier("freeze-release")
    if mode == "before":
        await checkpoint(self, step_id, *args)


accept = RunExecution.accept_model
publish = ContextHistory.commit
stream = OpenAIChatModel.stream


async def summarize(self, request):
    if request.context_stats.get("summary"):
        mark("summary-" + mode)
        yield ModelDelta(text="Frozen summary")
        yield ModelResponse(text="Frozen summary")
        return
    async for item in stream(self, request):
        yield item


async def admission(self, *args):
    if mode == "before-t1":
        mark("freeze-held", {"run_id": self.lease.run_id, "step_id": None})
        await barrier("freeze-release")
    sid = await accept(self, *args)
    if mode == "after-t1":
        mark("freeze-held", {"run_id": self.lease.run_id, "step_id": sid})
        await barrier("freeze-release")
    return sid


async def summary(self, *args):
    if mode == "after-summary":
        result = await publish(self, *args)
    mark("freeze-held", {"run_id": self.run["id"], "step_id": self.step_id})
    await barrier("freeze-release")
    return result if mode == "after-summary" else await publish(self, *args)


if __name__ == "__main__":
    if mode in ("before", "after"):
        RunExecution.checkpoint_model = held
    elif mode.endswith("-t1"):
        RunExecution.accept_model = admission
    else:
        OpenAIChatModel.stream = summarize
        if mode.endswith("-summary"):
            ContextHistory.commit = summary
    main()
