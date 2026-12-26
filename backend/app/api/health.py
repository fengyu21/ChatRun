import asyncio

import sqlalchemy as sa
from fastapi.responses import JSONResponse


def register_health_routes(api, settings):
    @api.get("/healthz", include_in_schema=False)
    async def healthz():
        return {"status": "ok"}

    async def postgres_status():
        try:
            async with asyncio.timeout(settings.worker_db_timeout):
                async with api.state.store.engine.connect() as db:
                    if await db.scalar(sa.select(1)) == 1:
                        return "ok"
        except Exception:
            return "unavailable"
        return "unavailable"

    async def redis_status():
        if not settings.redis_url:
            return "disabled"
        try:
            async with asyncio.timeout(settings.redis_timeout):
                if await api.state.store.streams.client.ping():
                    return "ok"
        except Exception:
            return "degraded"
        return "degraded"

    async def s3_status():
        objects = api.state.store.workspace.objects
        if objects is None:
            return "unavailable" if settings.s3_incomplete else "disabled"
        try:
            async with asyncio.timeout(settings.s3_probe_timeout):
                await objects.probe()
            return "ok"
        except Exception:
            return "unavailable"

    @api.get("/readyz", include_in_schema=False)
    async def readyz():
        postgres, redis, s3 = await asyncio.gather(postgres_status(), redis_status(), s3_status())
        status = "degraded" if redis == "degraded" or s3 != "ok" else "ok"
        if postgres != "ok":
            status = "unavailable"
        return JSONResponse(
            {"status": status, "postgres": postgres, "redis": redis, "s3": s3},
            status_code=200 if postgres == "ok" else 503,
            headers={"Cache-Control": "no-store"},
        )
