from typing import Annotated

from fastapi import Header, HTTPException, Request
from fastapi.responses import JSONResponse

from app.task_proposals import (
    ProposalEdit,
    ProposalRevision,
    ProposalStatus,
)
from app.tasks import TaskConflict, TaskPatch

RequestKey = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)]


def check_key(key):
    if not key.strip():
        raise HTTPException(status_code=422, detail="Idempotency-Key must not be blank")


def register_task_routes(api, Auth):
    def task_service():
        return api.state.service.tasks

    def proposals():
        return api.state.service.task_proposals

    @api.exception_handler(TaskConflict)
    async def conflict(_request: Request, exc: TaskConflict):
        return JSONResponse(status_code=409, content={"detail": str(exc), "code": exc.code})

    @api.get("/task-proposals")
    async def list_proposals(
        auth: Auth, conversation_id: str | None = None, status: ProposalStatus | None = None
    ):
        return {"proposals": await proposals().list_proposals(auth, conversation_id, status)}

    @api.get("/task-proposals/{proposal_id}")
    async def get_proposal(proposal_id: str, auth: Auth):
        return await proposals().get_proposal(auth, proposal_id)

    @api.patch("/task-proposals/{proposal_id}")
    async def edit_proposal(proposal_id: str, body: ProposalEdit, auth: Auth):
        return await proposals().edit_proposal(auth, proposal_id, body)

    @api.post("/task-proposals/{proposal_id}/confirm")
    async def confirm_proposal(proposal_id: str, body: ProposalRevision, auth: Auth):
        return await proposals().resolve_proposal(auth, proposal_id, body.revision, "confirmed")

    @api.post("/task-proposals/{proposal_id}/reject")
    async def reject_proposal(proposal_id: str, body: ProposalRevision, auth: Auth):
        return await proposals().resolve_proposal(auth, proposal_id, body.revision, "rejected")

    @api.get("/tasks")
    async def list_tasks(auth: Auth):
        return {"tasks": await task_service().conversation_tasks(auth)}

    @api.get("/tasks/{task_id}")
    async def get_task(task_id: str, auth: Auth):
        return await task_service().get_task(auth, task_id)

    @api.patch("/tasks/{task_id}")
    async def edit_task(task_id: str, body: TaskPatch, auth: Auth):
        return await task_service().edit_task(auth, task_id, body)

    @api.post("/tasks/{task_id}/runs", status_code=202)
    async def submit_task_run(task_id: str, auth: Auth, key: RequestKey):
        check_key(key)
        return await task_service().submit_task_run(auth, task_id, key)

    @api.post("/runs/{run_id}/rerun", status_code=202)
    async def rerun_task(run_id: str, auth: Auth, key: RequestKey):
        check_key(key)
        return await task_service().submit_task_run(auth, run_id, key, rerun=True)

    @api.get("/conversations/{conversation_id}/task-runs")
    async def list_task_runs(conversation_id: str, auth: Auth):
        store = api.state.store
        async with store.engine.connect() as db:
            await store._conversation(db, auth, conversation_id)
            return {"runs": await store.list_task_runs(db, auth, conversation_id=conversation_id)}
