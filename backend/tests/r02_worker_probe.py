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


if __name__ == "__main__":
    RunExecution.checkpoint_model = held
    main()
