import pytest
import httpx
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from robot_gateway.errors import AuthnError
from mcp_adapter.auth import BearerCheckMiddleware, current_bearer, bearer_var

def _authenticate(token):
    # stand-in for gateway.sessions.authenticate: raises on a bad token
    if token != "good":
        raise AuthnError("bad token")
    return "acme"

def _app():
    async def ok(request):
        return PlainTextResponse(current_bearer() or "none")
    app = Starlette(routes=[Route("/x", ok)])
    app.add_middleware(BearerCheckMiddleware, authenticate=_authenticate)
    return app

@pytest.mark.anyio
async def test_missing_bearer_401():
    transport = httpx.ASGITransport(app=_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r = await c.get("/x")
    assert r.status_code == 401

@pytest.mark.anyio
async def test_bad_bearer_401():
    transport = httpx.ASGITransport(app=_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r = await c.get("/x", headers={"Authorization": "Bearer nope"})
    assert r.status_code == 401

@pytest.mark.anyio
async def test_good_bearer_passes_and_sets_contextvar():
    transport = httpx.ASGITransport(app=_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r = await c.get("/x", headers={"Authorization": "Bearer good"})
    assert r.status_code == 200
    assert r.text == "good"

def test_current_bearer_default_none():
    assert current_bearer() is None
