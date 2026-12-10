import contextvars
import pytest
import mcp.types as types
from mcp.server.lowlevel import Server
from mcp.shared.memory import create_connected_server_and_client_session

_probe = contextvars.ContextVar("probe", default="unset")

class _SpyServer(Server):
    def __init__(self, name, closed_flag):
        super().__init__(name)
        self._closed = closed_flag
    async def run(self, *args, **kwargs):
        token = _probe.set("set-in-run")
        try:
            return await super().run(*args, **kwargs)
        finally:
            _probe.reset(token)
            self._closed.append(True)

@pytest.mark.anyio
async def test_run_finally_fires_on_disconnect_and_contextvar_visible():
    closed = []
    server = _SpyServer("spy", closed)

    seen = {}

    @server.list_tools()
    async def _list():
        seen["probe"] = _probe.get()
        return [types.Tool(name="noop", description="",
                           inputSchema={"type": "object"})]

    @server.call_tool()
    async def _call(name, arguments):
        return [types.TextContent(type="text", text="ok")]

    async with create_connected_server_and_client_session(server) as client:
        await client.list_tools()
        assert seen["probe"] == "set-in-run"   # value captured at run() start reaches handlers
    # context exited -> connection closed -> run() returned -> finally ran
    assert closed == [True]
