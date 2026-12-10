"""Bearer-token gate for the Streamable HTTP surface. A contextvar carries
the validated token so the MCP server (whose run() task is spawned within
the authenticated request's context) can bind it to the connection. Token
verification against gateway identity happens later, at session.open()."""

from __future__ import annotations

import contextvars
from typing import Callable, Optional

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

bearer_var: contextvars.ContextVar = contextvars.ContextVar("mcp_bearer", default=None)


def current_bearer() -> Optional[str]:
    return bearer_var.get()


class BearerCheckMiddleware:
    """Reject requests whose Bearer token the gateway won't authenticate with
    401; on success stash the token in `bearer_var` for the request. Auth
    knowledge lives in the gateway (`authenticate`), not here -- so swapping
    the gateway's verifier (static -> OIDC) is invisible to the adapter."""

    def __init__(self, app: ASGIApp, *, authenticate: Callable[[str], object]) -> None:
        self.app = app
        self._authenticate = authenticate

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope.get("headers") or [])
        auth = headers.get(b"authorization", b"").decode()
        token = auth[7:] if auth.startswith("Bearer ") else None
        if token is None or not self._verified(token):
            resp = JSONResponse({"error": "invalid_token"}, status_code=401)
            return await resp(scope, receive, send)
        reset = bearer_var.set(token)
        try:
            await self.app(scope, receive, send)
        finally:
            bearer_var.reset(reset)

    def _verified(self, token: str) -> bool:
        try:
            self._authenticate(token)   # raises AuthnError on a bad token
            return True
        except Exception:
            return False


class ExecutionBearerMiddleware:
    """Populate MCP's authenticated owner context to prevent session hijacking."""

    def __init__(self, app, *, authenticate):
        self.app = app
        self.authenticate = authenticate

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
        from mcp.server.auth.provider import AccessToken
        try:
            header = dict(scope.get("headers", [])).get(b"authorization", b"").decode("ascii")
            if not header.startswith("Bearer "):
                raise ValueError("missing bearer")
            token = header[7:]
            auth = self.authenticate(token)
        except Exception:
            return await JSONResponse({"error": "invalid_token"}, status_code=401)(scope, receive, send)
        scope = dict(scope)
        # The gateway identity includes tenant and subject. Never use a caller's
        # session ID, tool arguments, or bearer text as an ownership claim.
        scope["user"] = AuthenticatedUser(AccessToken(
            token=token, client_id=auth.identity, subject=auth.identity, scopes=[],
        ))
        reset = bearer_var.set(token)
        try:
            return await self.app(scope, receive, send)
        finally:
            bearer_var.reset(reset)
