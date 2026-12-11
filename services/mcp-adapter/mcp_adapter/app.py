"""Execution MCP HTTP factory; legacy wiring is explicit and not a deployment default."""

from __future__ import annotations

import contextlib
import logging

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.routing import Mount

from mcp.server.streamable_http_manager import StreamableHTTPSessionManager

from robot_gateway import GatewayConfig, build_legacy_gateway
from mcp_adapter.auth import BearerCheckMiddleware
from mcp_adapter.config import AdapterConfig
from mcp_adapter.server import build_legacy_mcp_server, initialization_options

logger = logging.getLogger("mcp_adapter.app")


def build_legacy_app(config: AdapterConfig, *, fleet) -> Starlette:
    gateway = build_legacy_gateway(
        GatewayConfig(tokens=config.tokens, grants=config.grants,
                      rate_per_s=config.rate_per_s, burst=config.burst),
        fleet=fleet,
    )
    # token_provider defaults to current_bearer (set by BearerCheckMiddleware)
    server = build_legacy_mcp_server(
        gateway, driving_idle_timeout_s=config.driving_idle_timeout_s)

    manager = StreamableHTTPSessionManager(
        app=server,
        event_store=None,
        json_response=False,
        stateless=False,   # MUST be stateful: per-connection state binds to one ServerSession
    )

    async def handle_mcp(scope, receive, send):
        await manager.handle_request(scope, receive, send)

    @contextlib.asynccontextmanager
    async def lifespan(app: Starlette):
        async with manager.run():
            yield

    return Starlette(
        routes=[Mount(config.mount_path, app=handle_mcp)],
        middleware=[Middleware(BearerCheckMiddleware,
                               authenticate=gateway.sessions.authenticate)],
        lifespan=lifespan,
    )


def main() -> None:
    raise RuntimeError("Use an explicit execution deployment factory; legacy CLI is unsupported in 0.2")


def build_app(*, rpc, mount_path="/mcp") -> Starlette:
    """Execution-only HTTP deployment using the caller's supervised coordinator (robot-exec/1 tools)."""
    from mcp_adapter.server import build_mcp_server
    return _execution_app(build_mcp_server(rpc), rpc=rpc, mount_path=mount_path)


def build_app_v2(*, rpc=None, vendor_rpc=None, mount_path="/mcp", allow_rearm: bool = False,
                 keepalive_idle_s=None) -> Starlette:
    """The robot-exec/2 (and optional vendor-spec/1) HTTP deployment (P12c): ``robot_v2_<op>`` and/or
    ``robot_vendor_<op>`` tools over the caller's supervised authority, in process."""
    if rpc is None and vendor_rpc is None:
        raise ValueError("build_app_v2 requires rpc or vendor_rpc")
    from mcp_adapter.server import build_mcp_server_v2
    server = build_mcp_server_v2(rpc, allow_rearm=allow_rearm, keepalive_idle_s=keepalive_idle_s,
                                 vendor_rpc=vendor_rpc)
    return _execution_app(server, rpc=rpc or vendor_rpc, mount_path=mount_path)


def _execution_app(server, *, rpc, mount_path) -> Starlette:
    from mcp_adapter.auth import ExecutionBearerMiddleware
    manager = StreamableHTTPSessionManager(
        app=server, event_store=None,
        json_response=True, stateless=False,
    )

    async def handle(scope, receive, send):
        await manager.handle_request(scope, receive, send)

    @contextlib.asynccontextmanager
    async def lifespan(app):
        async with manager.run():
            yield

    return Starlette(
        routes=[Mount(mount_path, app=handle)],
        middleware=[Middleware(ExecutionBearerMiddleware, authenticate=rpc.authenticate)],
        lifespan=lifespan,
    )
