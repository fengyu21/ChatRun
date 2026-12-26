import re
from typing import Annotated

from fastapi import Request, Response
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from pydantic import Field
from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse

from app.accounts import AccountError, token_digest
from app.contracts import StrictModel
from app.db.authorization_audit import request_audit_id

COOKIE = "agenttry_session"
COOKIE_PREFIX = COOKIE + "_"
SESSION_COOKIE = re.compile(rf"{COOKIE}(?:_[0-9a-f]{{32}})?")
EXPECTED_TENANT = "X-Expected-Tenant"
EXPECTED_USER = "X-Expected-User"
WRITE_METHODS = {"POST", "PATCH", "PUT", "DELETE"}
API_CSP = "default-src 'none'; frame-ancestors 'none'"
SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": API_CSP,
}


def _is_auth_path(scope):
    return scope["path"].removeprefix(scope.get("root_path", "")).startswith("/auth/")


class BrowserOrigin:
    def __init__(self, app, *, origins):
        self.app = app
        self.origins = origins

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        if scope["method"] in WRITE_METHODS:
            origins = Headers(scope=scope).getlist("origin")
            if len(origins) != 1 or origins[0] not in self.origins:
                return await JSONResponse(
                    status_code=403,
                    content={"detail": "Origin is not allowed"},
                    headers={"Cache-Control": "no-store", **SECURITY_HEADERS},
                )(scope, receive, send)

        auth_path = _is_auth_path(scope)

        async def response_headers(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                if auth_path:
                    headers["Cache-Control"] = "no-store"
                elif "cache-control" not in headers:
                    headers["Cache-Control"] = "private, no-store"
                for name, value in SECURITY_HEADERS.items():
                    if name not in headers:
                        headers[name] = value
            await send(message)

        return await self.app(scope, receive, response_headers)


class Credentials(StrictModel):
    username: Annotated[str, Field(min_length=1, max_length=128)]
    password: Annotated[str, Field(min_length=1, max_length=256, repr=False)]

    def password_bytes(self):
        try:
            return self.password.encode("utf-8")
        except UnicodeEncodeError:
            raise AccountError(422, "Password must be valid Unicode") from None


class TenantSelection(StrictModel):
    tenant_id: Annotated[str, Field(min_length=1, max_length=128)]


def _cookie_name(digest):
    return COOKIE_PREFIX + digest[:16].hex()


def login_tokens(cookies):
    tokens = {}
    for name, token in cookies.items():
        if not SESSION_COOKIE.fullmatch(name):
            continue
        digest = token_digest(token)
        # 旧版本的固定名称仅用于读取已签发的登录。
        if digest is not None and (name == COOKIE or name == _cookie_name(digest)):
            tokens[digest] = token
    return tokens


def _clear_login_cookies(response, cookies, settings):
    for name in cookies:
        if SESSION_COOKIE.fullmatch(name):
            response.delete_cookie(
                name, path="/", httponly=True, samesite="lax", secure=settings.auth_cookie_secure
            )


def set_login_cookie(response, digest, token, settings):
    # 迟到的一次续期只会触及本次登录的 Cookie。
    response.set_cookie(
        _cookie_name(digest),
        token,
        max_age=settings.auth_session_seconds,
        path="/",
        httponly=True,
        samesite="lax",
        secure=settings.auth_cookie_secure,
    )


def register_auth_routes(api, settings):
    @api.exception_handler(RequestValidationError)
    async def validation_error(request: Request, error: RequestValidationError):
        if _is_auth_path(request.scope):
            return JSONResponse(status_code=422, content={"detail": "Invalid authentication input"})
        return await request_validation_exception_handler(request, error)

    @api.exception_handler(AccountError)
    async def account_error(_request: Request, error: AccountError):
        headers = {"Retry-After": str(error.retry_after)} if error.retry_after else None
        return JSONResponse(
            status_code=error.status, content={"detail": str(error)}, headers=headers
        )

    @api.post("/auth/register", status_code=201, response_class=Response)
    async def register(body: Credentials, request: Request):
        address = request.client.host if request.client is not None else "unknown"
        await api.state.accounts.register(
            body.username, body.password_bytes(), address, request_audit_id(request)
        )
        return Response(status_code=201)

    @api.post("/auth/login")
    async def login(body: Credentials, request: Request, response: Response):
        address = request.client.host if request.client is not None else "unknown"
        token, view = await api.state.accounts.login(
            body.username, body.password_bytes(), address, login_tokens(request.cookies)
        )
        _clear_login_cookies(response, request.cookies, settings)
        set_login_cookie(response, token_digest(token), token, settings)
        return view

    @api.get("/auth/me")
    async def me(request: Request):
        _, view = await api.state.accounts.resolve(login_tokens(request.cookies))
        return view

    @api.post("/auth/tenant")
    async def switch(body: TenantSelection, request: Request, response: Response):
        tokens = login_tokens(request.cookies)
        digest, view = await api.state.accounts.switch(
            tokens,
            body.tenant_id,
            request.headers.get(EXPECTED_TENANT),
            request.headers.get(EXPECTED_USER),
        )
        set_login_cookie(response, digest, tokens[digest], settings)
        return view

    @api.post("/auth/logout", status_code=204, response_class=Response)
    async def logout(request: Request):
        await api.state.accounts.logout(login_tokens(request.cookies))
        response = Response(status_code=204)
        _clear_login_cookies(response, request.cookies, settings)
        return response
