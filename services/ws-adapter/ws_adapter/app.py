# ws_adapter/app.py
"""Execution WebSocket factory; legacy wiring is explicit and not a deployment default."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import math

import anyio

from starlette.applications import Starlette
from starlette.routing import WebSocketRoute

from robot_gateway import GatewayConfig, build_legacy_gateway
from ws_adapter.config import WsAdapterConfig
from ws_adapter.server import make_execution_endpoint, make_ws_endpoint


def build_legacy_app(config: WsAdapterConfig, *, fleet) -> Starlette:
    gateway = build_legacy_gateway(
        GatewayConfig(tokens=config.tokens, grants=config.grants,
                      rate_per_s=config.rate_per_s, burst=config.burst),
        fleet=fleet)
    endpoint = make_ws_endpoint(gateway, driving_idle_timeout_s=config.driving_idle_timeout_s)
    return Starlette(routes=[WebSocketRoute(config.path, endpoint)])


def main() -> None:
    raise RuntimeError("Use an explicit execution deployment factory; legacy CLI is unsupported in 0.2")


def _execution_lifespan(coordinator, period: float, ready: asyncio.Event):
    async def run_cycle(operation):
        loop = asyncio.get_running_loop()
        try:
            while True:
                due = loop.time() + period
                await operation()
                await asyncio.sleep(max(0, due - loop.time()))
        except asyncio.CancelledError as exc:
            # TaskGroup otherwise treats an independently cancelled worker as a
            # normal exit. Shutdown clears readiness before cancelling both workers.
            if ready.is_set():
                raise RuntimeError("execution worker cancelled unexpectedly") from exc
            raise
        finally:
            # A failed worker must block subsequent frames on already open sockets.
            ready.clear()

    @asynccontextmanager
    async def lifespan(app):
        try:
            await coordinator.recover()
            async with asyncio.TaskGroup() as group:
                # Slow backend reconciliation must never stall lease supervision.
                supervisor = group.create_task(run_cycle(coordinator.supervise))
                reconciler = group.create_task(run_cycle(coordinator.reconcile))
                ready.set()
                try:
                    yield
                finally:
                    ready.clear()
                    supervisor.cancel()
                    reconciler.cancel()
        finally:
            with anyio.CancelScope(shield=True):
                coordinator.sessions.invalidate("host_shutdown")
                try:
                    await coordinator.poll()
                finally:
                    await coordinator.drain()

    return lifespan


def build_execution_app(rpc, *, supervise_period_s: float | None = None) -> Starlette:
    """Expose v1/v2 endpoints on one execution authority.

    For a standalone server, pass a positive supervision period and enable ASGI
    lifespan. The app then owns recovery, supervision, reconciliation and revocation.
    The caller retains ownership of the store. With a shared, already supervised
    RPC (e.g. MCP host), omit the period: the host owns the entire lifecycle.
    """
    ready = lifespan = None
    if supervise_period_s is not None:
        if (type(supervise_period_s) not in (int, float)
                or not math.isfinite(supervise_period_s) or supervise_period_s <= 0):
            raise ValueError("supervise_period_s must be positive and finite")
        ready = asyncio.Event()
        lifespan = _execution_lifespan(rpc.coordinator, supervise_period_s, ready)
    return Starlette(lifespan=lifespan, routes=[
        WebSocketRoute('/execution/v1', make_execution_endpoint(rpc, 'robot-exec/1', ready=ready)),
        WebSocketRoute('/execution/v2', make_execution_endpoint(rpc, 'robot-exec/2', ready=ready)),
    ])


def build_app(*, rpc, supervise_period_s: float | None = None) -> Starlette:
    return build_execution_app(rpc, supervise_period_s=supervise_period_s)
