import pytest
import httpx
from mcp_adapter.config import AdapterConfig
from mcp_adapter.app import build_legacy_app as build_app

def _config():
    from robot_gateway import Grant
    return AdapterConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*", verb_allow=("robot.*", "vendor.*"))],
        rate_per_s=1000, burst=1000,
    )

def test_build_app_returns_starlette(fleet):
    app = build_app(_config(), fleet=fleet)
    assert app.__class__.__name__ == "Starlette"

@pytest.mark.anyio
async def test_http_requires_bearer(fleet):
    app = build_app(_config(), fleet=fleet)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        # no Authorization header -> 401 before reaching the MCP app
        r = await c.post("/mcp/", json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
    assert r.status_code == 401
