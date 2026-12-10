# ws_adapter/app.py
"""Execution WebSocket factory; legacy wiring is explicit and not a deployment default."""

from __future__ import annotations

import logging

from starlette.applications import Starlette
from starlette.routing import WebSocketRoute

from robot_gateway import GatewayConfig, build_legacy_gateway
from ws_adapter.config import WsAdapterConfig
from ws_adapter.server import make_ws_endpoint

logger = logging.getLogger("ws_adapter.app")


def build_legacy_app(config: WsAdapterConfig, *, fleet) -> Starlette:
    gateway = build_legacy_gateway(
        GatewayConfig(tokens=config.tokens, grants=config.grants,
                      rate_per_s=config.rate_per_s, burst=config.burst),
        fleet=fleet)
    endpoint = make_ws_endpoint(gateway, driving_idle_timeout_s=config.driving_idle_timeout_s)
    return Starlette(routes=[WebSocketRoute(config.path, endpoint)])


def main() -> None:
    raise RuntimeError("Use an explicit execution deployment factory; legacy CLI is unsupported in 0.2")


def build_execution_app(rpc) -> Starlette:
    """Execution-only app: no legacy motion routes are mounted."""
    from ws_adapter.server import make_execution_endpoint
    return Starlette(routes=[WebSocketRoute('/execution/v1',make_execution_endpoint(rpc,'robot-exec/1')),
                             WebSocketRoute('/execution/v2',make_execution_endpoint(rpc,'robot-exec/2'))])


def build_app(*, rpc) -> Starlette:
    return build_execution_app(rpc)
