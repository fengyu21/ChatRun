"""Pause a real worker just after PDF authorization or after saving a request."""

from app.db.execution import RunExecution
from app.worker import main
from app.workspace.storage import Workspace
from p32_worker_probe import barrier, mark, mode


def install():
    if mode == "document":
        original = Workspace.document

        async def document(self, context, file_id):
            row = await original(self, context, file_id)
            if context.tool_call_id == "first":
                mark("p42-held", {"file_id": file_id})
                await barrier("p42-resume")
            return row

        Workspace.document = document
    elif mode == "model-authorized":
        original = RunExecution.begin_attempt

        async def begin(self, step_id, limit):
            result = await original(self, step_id, limit)
            if result[0] is not None:
                rows = await self.load_steps()
                if any(row["id"] == step_id and row["kind"] == "model" for row in rows[1:]):
                    mark("p42-held", {"step_id": step_id})
                    await barrier("p42-resume")
            return result

        RunExecution.begin_attempt = begin
    else:
        original = RunExecution.checkpoint_model

        async def checkpoint(self, step_id, request, context, references):
            await original(self, step_id, request, context, references)
            if any(tool.tool_call_id == "first" for tool in request.tool_results):
                mark("p42-held", {"step_id": step_id, "token": self.lease.token})
                await barrier("p42-resume")

        RunExecution.checkpoint_model = checkpoint


if __name__ == "__main__":
    install()
    main()
