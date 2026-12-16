from contextlib import asynccontextmanager
from pathlib import Path

from starlette.applications import Starlette
from starlette.routing import Mount
from starlette.staticfiles import StaticFiles


def same_origin(api):
    frontend = Path(__file__).resolve().parents[2] / "frontend"

    @asynccontextmanager
    async def lifespan(_application):
        if not frontend.is_dir():
            raise RuntimeError("The local entry requires the frontend directory")
        async with api.router.lifespan_context(api):
            yield

    return Starlette(
        routes=[
            Mount("/api", app=api),
            Mount("/", app=StaticFiles(directory=frontend, html=True, check_dir=False)),
        ],
        lifespan=lifespan,
    )
