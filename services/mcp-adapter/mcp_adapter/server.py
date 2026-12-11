"""Wire the gateway to a low-level MCP Server. Per-connection state lives in
a Connection created when the connection's run() task starts and closed in a
finally when it ends -- so a client disconnect deterministically triggers a
gateway safe-stop if the robot was driving."""

from __future__ import annotations

import contextvars
from typing import Callable, Optional

import anyio
import mcp.types as types
from mcp.server.lowlevel import Server
from mcp.server.lowlevel.server import NotificationOptions

from mcp_adapter.auth import current_bearer
from mcp_adapter.connection import Connection

_conn_var: contextvars.ContextVar = contextvars.ContextVar("mcp_connection", default=None)


class AdapterServer(Server):
    """Server that owns one Connection per client connection."""

    def __init__(
        self,
        gateway,
        *,
        token_provider: Callable[[], Optional[str]],
        driving_idle_timeout_s: float = 10.0,
    ) -> None:
        super().__init__("robot-mcp-adapter")
        self._gateway = gateway
        self._token_provider = token_provider
        self._idle_timeout = driving_idle_timeout_s

    async def _watchdog(self, conn: Connection) -> None:
        # Poll fast enough to enforce the window with reasonable resolution,
        # capped so production (multi-second timeouts) doesn't busy-loop.
        interval = min(1.0, max(0.02, self._idle_timeout / 4))
        while True:
            await anyio.sleep(interval)
            conn.check_deadman()   # safe-stops a silent DRIVING session

    async def run(self, *args, **kwargs):
        async def notify() -> None:
            # request_context is valid inside a handler call
            await self.request_context.session.send_tool_list_changed()

        conn = Connection(self._gateway, token=self._token_provider(),
                          on_tools_changed=notify,
                          driving_idle_timeout_s=self._idle_timeout)
        reset = _conn_var.set(conn)
        result = None
        try:
            async with anyio.create_task_group() as tg:
                tg.start_soon(self._watchdog, conn)
                try:
                    result = await super().run(*args, **kwargs)
                finally:
                    # run() returned (graceful close/shutdown) OR raised: close
                    # the session (safe-stop if driving) and stop the watchdog.
                    # On an *ungraceful* client disconnect run() may never
                    # return -- the watchdog is what safe-stops there.
                    _conn_var.reset(reset)
                    conn.close()
                    tg.cancel_scope.cancel()
        except BaseExceptionGroup as eg:
            # The watchdog was cancelled cleanly, so the only real member is
            # super().run()'s exception. Unwrap it to preserve run()'s original
            # contract (the SDK session manager expects the bare exception, not
            # a TaskGroup ExceptionGroup).
            if len(eg.exceptions) == 1:
                raise eg.exceptions[0] from None
            raise
        return result


def build_legacy_mcp_server(
    gateway,
    *,
    token_provider: Callable[[], Optional[str]] = current_bearer,
    driving_idle_timeout_s: float = 10.0,
):
    server = AdapterServer(gateway, token_provider=token_provider,
                           driving_idle_timeout_s=driving_idle_timeout_s)

    @server.list_tools()
    async def _list_tools() -> list:
        return _conn_var.get().list_tools()

    @server.call_tool()
    async def _call_tool(name: str, arguments: dict) -> types.CallToolResult:
        return await _conn_var.get().call(name, arguments)

    return server


def initialization_options(server: AdapterServer):
    """Advertise tools.listChanged so clients re-fetch on select_robot."""
    return server.create_initialization_options(
        notification_options=NotificationOptions(tools_changed=True)
    )


class ExecutionServer(Server):
    """One connection per MCP session (its run()), closed when the session ends."""

    def __init__(self, rpc, *, token_provider, connect=None):
        super().__init__("robot-execution-mcp")
        self._rpc = rpc
        self._token_provider = token_provider
        self._connect = connect

    async def run(self, *args, **kwargs):
        from mcp_adapter.connection import ExecutionConnection
        token = self._token_provider()
        conn = (self._connect or (lambda rpc, token: ExecutionConnection(rpc, token=token)))(self._rpc, token)
        reset = _conn_var.set(conn)
        try:
            return await super().run(*args, **kwargs)
        finally:
            _conn_var.reset(reset)
            with anyio.move_on_after(5, shield=True):
                await conn.close()


def build_mcp_server(rpc, *, token_provider=current_bearer, connect=None):
    server = ExecutionServer(rpc, token_provider=token_provider, connect=connect)

    @server.list_tools()
    async def list_tools():
        return _conn_var.get().list_tools()

    @server.call_tool()
    async def call_tool(name: str, arguments: dict):
        return await _conn_var.get().call(name, arguments)

    return server


def build_mcp_server_v2(rpc, *, token_provider=current_bearer, allow_rearm: bool = False,
                        keepalive_idle_s=None, vendor_rpc=None):
    """The robot-exec/2 (and optional vendor-spec/1) tool server: one ExecutionConnectionV2 per MCP session."""
    from mcp_adapter.connection import ExecutionConnectionV2
    ExecutionConnectionV2.check_settings(allow_rearm=allow_rearm, keepalive_idle_s=keepalive_idle_s)

    def connect(rpc, token):
        return ExecutionConnectionV2(rpc, token=token, allow_rearm=allow_rearm, keepalive_idle_s=keepalive_idle_s,
                                     vendor_rpc=vendor_rpc)
    return build_mcp_server(rpc, token_provider=token_provider, connect=connect)
