from fastapi import HTTPException
from fastapi.responses import Response

from app.db.run_trace import run_trace


def register_run_routes(api, Auth):
    @api.post("/runs", include_in_schema=False)
    async def retired_run_submission(auth: Auth):
        raise HTTPException(status_code=410, detail="Submit messages through the conversation")

    @api.get("/runs/{run_id}")
    async def get_run(run_id: str, auth: Auth):
        return await api.state.store.get_run(auth, run_id)

    @api.post("/runs/{run_id}/cancel", responses={202: {"description": "Cancellation requested"}})
    async def cancel_run(run_id: str, auth: Auth, response: Response):
        run = await api.state.store.cancel_run(auth, run_id)
        response.status_code = 202 if run["state"] == "running" else 200
        return run

    @api.get("/runs/{run_id}/trace")
    async def get_run_trace(run_id: str, auth: Auth):
        return await run_trace(api.state.store, auth, run_id)

    @api.get("/runs/{run_id}/events", include_in_schema=False)
    async def retired_run_events(run_id: str, auth: Auth):
        raise HTTPException(
            status_code=410,
            detail=(
                "Run event stream is retired; use /conversations/{id}/stream?stream_version=2 "
                "or /runs/{id}/trace"
            ),
        )
