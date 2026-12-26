from typing import Annotated

from fastapi import Header, HTTPException
from fastapi.responses import JSONResponse, Response

from app.schedules import SchedulePatch, ScheduleRequest


def register_schedule_routes(api, Auth):
    @api.post("/schedules", status_code=201, responses={200: {"description": "Schedule replay"}})
    async def create_schedule(
        body: ScheduleRequest,
        auth: Auth,
        key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)],
    ):
        if not key.strip():
            raise HTTPException(status_code=422, detail="Idempotency-Key must not be blank")
        result, created = await api.state.service.schedules.create(auth, body, key)
        return JSONResponse(result, status_code=201 if created else 200)

    @api.get("/schedules")
    async def list_schedules(auth: Auth):
        return {"schedules": await api.state.service.schedules.list(auth)}

    @api.patch("/schedules/{schedule_id}")
    async def edit_schedule(schedule_id: str, body: SchedulePatch, auth: Auth):
        return await api.state.service.schedules.edit(auth, schedule_id, body)

    @api.delete("/schedules/{schedule_id}", status_code=204, response_class=Response)
    async def delete_schedule(schedule_id: str, auth: Auth):
        await api.state.service.schedules.delete(auth, schedule_id)
        return Response(status_code=204)
