from contextlib import asynccontextmanager
from pathlib import Path

from starlette.applications import Starlette
from starlette.datastructures import MutableHeaders
from starlette.routing import Mount
from starlette.staticfiles import StaticFiles

FRONTEND_CSP = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self'; "
    "img-src 'none'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "form-action 'self'; "
    "frame-ancestors 'none'; "
    "connect-src 'self'"
)
FRONTEND_SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": FRONTEND_CSP,
}


class _StaticSecurityHeaders:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        async def response_headers(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                for name, value in FRONTEND_SECURITY_HEADERS.items():
                    if name not in headers:
                        headers[name] = value
            await send(message)

        return await self.app(scope, receive, response_headers)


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
            Mount(
                "/",
                app=_StaticSecurityHeaders(
                    StaticFiles(directory=frontend, html=True, check_dir=False)
                ),
            ),
        ],
        lifespan=lifespan,
    )
