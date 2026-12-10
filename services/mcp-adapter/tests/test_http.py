"""End-to-end over the REAL Streamable HTTP transport (in-process via ASGI).
Proves the authed happy path: a bearer token accepted by the gateway
propagates into the spawned run() task so select_robot binds as the
authenticated principal. This is the path the in-memory tests bypass."""

import httpx
import pytest

from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client

from robot_gateway import Grant
from mcp_adapter.app import build_legacy_app as build_app
from mcp_adapter.config import AdapterConfig


def _config():
    return AdapterConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*",
                      verb_allow=("robot.*", "vendor.*"))],
        rate_per_s=1000, burst=1000,
    )


def _http_client(app, token):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://mcp",
        headers={"Authorization": f"Bearer {token}"},
    )


@pytest.mark.anyio
async def test_authed_http_binds_as_principal(fleet, robot):
    app = build_app(_config(), fleet=fleet)
    # run the app's lifespan so StreamableHTTPSessionManager.run() is active
    async with app.router.lifespan_context(app):
        async with streamable_http_client(
            "http://mcp/mcp/", http_client=_http_client(app, "t"),
        ) as (read, write, _sid):
            async with ClientSession(read, write) as session:
                await session.initialize()
                tools = await session.list_tools()
                assert {t.name for t in tools.tools} == {
                    "list_robots", "select_robot", "release_robot"}
                # binds only if the bearer propagated -> sessions.open
                # authenticated principal 'acme', which the policy grants.
                res = await session.call_tool(
                    "select_robot", {"robot_id": robot.robot_id})
                assert res.isError is False
                tools2 = await session.list_tools()
                assert "vendor_agibot_x2_locomotion_set_velocity" in {
                    t.name for t in tools2.tools}


@pytest.mark.anyio
async def test_http_bad_bearer_rejected(fleet):
    app = build_app(_config(), fleet=fleet)
    async with app.router.lifespan_context(app):
        with pytest.raises(Exception):
            async with streamable_http_client(
                "http://mcp/mcp/", http_client=_http_client(app, "wrong"),
            ) as (read, write, _sid):
                async with ClientSession(read, write) as session:
                    await session.initialize()   # 401 -> handshake fails
