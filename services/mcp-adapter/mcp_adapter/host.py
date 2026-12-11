"""Runnable robot-exec/2 MCP host (P12c): one gateway authority and the MCP tool server, from one JSON config.

    mcp-adapter serve --config host.json

Every safety value comes from the config: session and lease timing, supervision cadence, store limits, grants and
the MCP options are user values and nothing is defaulted. Tokens never appear in the config; each principal names
the environment variable holding its token. HTTP binds loopback only; stdio serves one principal. The host never
arms a robot: stop domains start latched and are rearmed through the gateway's stop-proof rearm (``robot_v2_rearm``
when ``allow_rearm`` is set, or another operator channel). On shutdown every claim is revoked and the robots stop.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

_log = logging.getLogger(__name__)

LOOPBACK = ("127.0.0.1", "::1", "localhost")
_TOP_COMMON = {"principals", "grants", "mcp"}
_TOP_EXEC = {"profiles", "store", "clock", "settings", "supervise_period_s"}
_TOP_OPTIONAL = {"vendor_profiles"}
_TOP = _TOP_COMMON | _TOP_EXEC
_STORE = {"path", "namespace_ttl_ns", "history_ttl_ns", "max_tasks"}
_CLOCK = {"suspend_tolerance_ns"}
_PRINCIPAL_REQUIRED, _PRINCIPAL_OPTIONAL = {"subject", "token_env"}, {"tenant"}
_GRANT_REQUIRED, _GRANT_OPTIONAL = {"principal", "robot_glob", "verb_allow"}, {"verb_deny", "tenant"}
_MCP_COMMON = {"transport", "allow_rearm", "keepalive_idle_s"}
_MCP_HTTP, _MCP_STDIO = {"host", "port", "mount_path"}, {"principal"}


def _fail(where: str, detail: str):
    raise ValueError(f"host config {where}: {detail}")


def _keys(value, where: str, required: set, optional: set = frozenset()) -> dict:
    if not isinstance(value, dict):
        _fail(where, "must be an object")
    missing, unknown = required - set(value), set(value) - required - optional
    if missing:
        _fail(where, f"missing {sorted(missing)} (no defaults: these are deployment values)")
    if unknown:
        _fail(where, f"unknown {sorted(unknown)}")
    return value


def _uint(value, where: str, *, positive: bool = True) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < (1 if positive else 0):
        _fail(where, "must be a positive integer" if positive else "must be a non-negative integer")
    return value


def _seconds(value, where: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        _fail(where, "must be a positive finite number of seconds")
    return float(value)


def _text(value, where: str) -> str:
    if not isinstance(value, str) or not value:
        _fail(where, "must be a non-empty string")
    return value


@dataclass(frozen=True)
class HostConfig:
    profiles: list            # robot-exec/2 profile dicts, loaded
    store: Optional[dict]
    clock: Optional[dict]
    settings: Optional[dict]
    principals: list
    grants: list
    supervise_period_s: Optional[float]
    mcp: dict
    vendor_profiles: list = field(default_factory=list)  # vendor-spec/1 profile dicts, loaded


def load_config(path) -> HostConfig:
    """Read and check a host config. Relative paths (profiles, store) resolve against the config's directory."""
    path = Path(path)
    return parse_config(json.loads(path.read_text()), base=path.parent)


def parse_config(raw: Any, *, base: Path) -> HostConfig:
    if not isinstance(raw, dict):
        _fail("", "must be an object")
    has_vendor = "vendor_profiles" in raw and isinstance(raw["vendor_profiles"], list) and bool(raw["vendor_profiles"])
    has_exec = "profiles" in raw and isinstance(raw["profiles"], list) and bool(raw["profiles"])
    if has_vendor and not has_exec:
        raw = _keys(raw, "", _TOP_COMMON | {"vendor_profiles"}, _TOP_EXEC)
    else:
        raw = _keys(raw, "", _TOP, _TOP_OPTIONAL)
    raw_profiles = raw.get("profiles", [])
    raw_vendor = raw.get("vendor_profiles", [])
    if not isinstance(raw_profiles, list):
        _fail("profiles", "must be a list of robot profile files")
    if not isinstance(raw_vendor, list):
        _fail("vendor_profiles", "must be a list of vendor profile files")
    if not raw_profiles and not raw_vendor:
        _fail("profiles", "must list at least one robot profile file (or vendor_profiles)")
    profiles = []
    for i, entry in enumerate(raw_profiles):
        profiles.append(json.loads((base / _text(entry, f"profiles[{i}]")).read_text()))
    vendor_profiles = []
    for i, entry in enumerate(raw_vendor):
        vendor_profiles.append(json.loads((base / _text(entry, f"vendor_profiles[{i}]")).read_text()))
    store: Optional[dict] = None
    clock: Optional[dict] = None
    settings: Optional[dict] = None
    supervise: Optional[float] = None
    if profiles:
        store = dict(_keys(raw["store"], "store", _STORE))
        store["path"] = base / _text(store["path"], "store.path")
        for key in ("namespace_ttl_ns", "history_ttl_ns", "max_tasks"):
            _uint(store[key], f"store.{key}")
        clock = dict(_keys(raw["clock"], "clock", _CLOCK))
        _uint(clock["suspend_tolerance_ns"], "clock.suspend_tolerance_ns")      # a measured deployment input
        if not isinstance(raw["settings"], dict):
            _fail("settings", "must be an object (checked by the gateway)")
        settings = dict(raw["settings"])
        supervise = _seconds(raw["supervise_period_s"], "supervise_period_s")
    principals = raw["principals"]
    if not isinstance(principals, list) or not principals:
        _fail("principals", "must list at least one principal")
    subjects = set()
    for i, p in enumerate(principals):
        _keys(p, f"principals[{i}]", _PRINCIPAL_REQUIRED, _PRINCIPAL_OPTIONAL)
        _text(p["subject"], f"principals[{i}].subject"); _text(p["token_env"], f"principals[{i}].token_env")
        if p["subject"] in subjects:
            _fail(f"principals[{i}]", "duplicate subject")
        subjects.add(p["subject"])
    grants = raw["grants"]
    if not isinstance(grants, list):
        _fail("grants", "must be a list")
    for i, g in enumerate(grants):
        _keys(g, f"grants[{i}]", _GRANT_REQUIRED, _GRANT_OPTIONAL)
        for key in ("verb_allow", "verb_deny"):
            if key in g and (not isinstance(g[key], list) or not all(isinstance(v, str) and v for v in g[key])):
                _fail(f"grants[{i}].{key}", "must be a list of verb globs")
    mcp = raw["mcp"]
    if not isinstance(mcp, dict) or mcp.get("transport") not in ("http", "stdio"):
        _fail("mcp.transport", 'must be "http" or "stdio"')
    _keys(mcp, "mcp", _MCP_COMMON | (_MCP_HTTP if mcp["transport"] == "http" else _MCP_STDIO))
    if not isinstance(mcp["allow_rearm"], bool):
        _fail("mcp.allow_rearm", "must be true or false")
    if mcp["keepalive_idle_s"] is not None:
        _seconds(mcp["keepalive_idle_s"], "mcp.keepalive_idle_s")
    if mcp["transport"] == "http":
        if mcp["host"] not in LOOPBACK:
            _fail("mcp.host", f"must be loopback {LOOPBACK}; the MCP host never listens on a network interface")
        _uint(mcp["port"], "mcp.port", positive=False)
        if mcp["port"] > 65535:
            _fail("mcp.port", "must be at most 65535")
        if not isinstance(mcp["mount_path"], str) or not mcp["mount_path"].startswith("/"):
            _fail("mcp.mount_path", 'must start with "/"')
    elif mcp["principal"] not in subjects:
        _fail("mcp.principal", "must name one of the principals")
    return HostConfig(profiles=profiles, store=store, clock=clock, settings=settings,
                      principals=[dict(p) for p in principals], grants=[dict(g) for g in grants],
                      supervise_period_s=supervise, mcp=dict(mcp), vendor_profiles=vendor_profiles)


def _tokens(config: HostConfig, environ) -> dict:
    tokens = {}
    for p in config.principals:
        token = environ.get(p["token_env"])
        if not token:
            raise ValueError(f"principal {p['subject']!r}: token environment variable {p['token_env']} is not set")
        if token in tokens:
            raise ValueError("two principals share one token")
        tokens[token] = p
    return tokens


class _ServingRpc:
    """The host's ExecutionRpc, closed once the host is stopping: no tool call reaches the gateway after a stop was
    asked (a signal, a supervision failure or close), so nothing can claim or rearm while the robots are revoked."""

    def __init__(self, rpc, stopping: asyncio.Event):
        self._rpc, self._stopping = rpc, stopping

    def __getattr__(self, name):
        return getattr(self._rpc, name)

    def _open(self):
        if self._stopping.is_set():
            from robot_gateway.execution.store import fail
            raise fail("SERVICE_STOPPING", "the execution host is stopping; every claim is revoked")

    async def handle(self, *args, **kwargs):
        self._open()
        return await self._rpc.handle(*args, **kwargs)

    async def handle_bytes(self, *args, **kwargs):
        self._open()
        return await self._rpc.handle_bytes(*args, **kwargs)

    def backend_binding(self, *args, **kwargs):
        self._open()
        return self._rpc.backend_binding(*args, **kwargs)


class _ServingVendorRpc:
    """The host's VendorSpecRpc, closed once the host is stopping."""

    def __init__(self, vendor_rpc, stopping: asyncio.Event):
        self._rpc, self._stopping = vendor_rpc, stopping

    def __getattr__(self, name):
        return getattr(self._rpc, name)

    def _open(self):
        if self._stopping.is_set():
            from robot_gateway.execution.store import fail
            raise fail("SERVICE_STOPPING", "the execution host is stopping; every robot is halted")

    async def discover(self, *args, **kwargs):
        self._open()
        return await self._rpc.discover(*args, **kwargs)

    async def read_state(self, *args, **kwargs):
        self._open()
        return await self._rpc.read_state(*args, **kwargs)

    async def invoke(self, *args, **kwargs):
        self._open()
        return await self._rpc.invoke(*args, **kwargs)

    async def estop(self, *args, **kwargs):
        self._open()
        return await self._rpc.estop(*args, **kwargs)

    async def rearm(self, *args, **kwargs):
        self._open()
        return await self._rpc.rearm(*args, **kwargs)


class Host:
    """One running authority: coordinator, ExecutionRpc and/or VendorSpecRpc and its supervision loop.

    ``stopping`` is the one stop request. Whoever sets it (a signal, a failed supervision loop, close), ``halt``
    then stops supervising and revokes every claim / halts every vendor robot, once; the serving loop runs it before
    it waits on any client.
    """

    def __init__(self, config: HostConfig, coordinator, rpc, tokens: dict, stack: contextlib.AsyncExitStack,
                 *, vendor_rpc=None):
        self.config, self.coordinator = config, coordinator
        self._tokens, self._stack = tokens, stack
        self._raw_vendor_rpc = vendor_rpc
        self._supervisor: Optional[asyncio.Task] = None
        self._reconciler: Optional[asyncio.Task] = None
        self._halting: Optional[asyncio.Task] = None
        self.stopping = asyncio.Event()
        self.rpc = _ServingRpc(rpc, self.stopping) if rpc is not None else None
        self.vendor_rpc = _ServingVendorRpc(vendor_rpc, self.stopping) if vendor_rpc is not None else None

    def token_of(self, subject: str) -> str:
        return next(t for t, p in self._tokens.items() if p["subject"] == subject)

    async def _supervise(self):
        # Supervision (localization refresh, lease renewal, health) runs on a fixed start-to-start cadence and never
        # waits behind reconciliation I/O (backend lookup or stop settlement).
        loop = asyncio.get_running_loop()
        period = self.config.supervise_period_s
        due = loop.time()
        try:
            while not self.stopping.is_set():
                await self.coordinator.supervise()
                due = max(due + period, loop.time())
                wait = due - loop.time()
                if wait > 0:
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self.stopping.wait(), wait)
        finally:
            self.stopping.set()          # a failed supervision loop stops the service (build_nav_execution)

    async def _reconcile(self):
        try:
            while not self.stopping.is_set():
                await self.coordinator.reconcile()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self.stopping.wait(), self.config.supervise_period_s)
        finally:
            self.stopping.set()

    def start(self):
        if self.coordinator is None:
            return
        loop = asyncio.get_running_loop()
        self._supervisor = loop.create_task(self._supervise(), name="gateway-supervision")
        self._reconciler = loop.create_task(self._reconcile(), name="gateway-reconciliation")

    def halt(self) -> asyncio.Task:
        """Stop the robots, once: stop supervising, then revoke every claim. The task is shared and runs on even if
        a caller awaiting it is cancelled."""
        self.stopping.set()
        if self._halting is None:
            self._halting = asyncio.get_running_loop().create_task(self._halt(), name="host-halt")
        return self._halting

    async def _halt(self):
        failure = None
        for task in (self._supervisor, self._reconciler):
            if task is not None:
                try:
                    await task
                except Exception as error:  # reported after the stop below
                    if failure is None:
                        failure = error
        try:
            if self.coordinator is not None:
                self.coordinator.sessions.invalidate("host_shutdown")
                await self.coordinator.poll()
                await self.coordinator.drain()
        except Exception as error:
            if failure is not None:
                failure = error
            else:
                failure = error
        finally:
            if self._raw_vendor_rpc is not None:
                try:
                    await self._raw_vendor_rpc.halt_all()
                except Exception as error:
                    if failure is None:
                        failure = error
        return failure

    async def close(self):
        """Stop supervising, revoke every claim (robots stop) and close the store. The store closes only after the
        revoke, even if this call is cancelled meanwhile; the cancellation is re-raised after."""
        halt, cancelled = self.halt(), False
        while not halt.done():
            try:
                await asyncio.shield(halt)
            except asyncio.CancelledError:
                cancelled = True
            except Exception:
                pass                                # re-raised by halt.result() below, after the store closes
        try:
            failure = halt.result()
        finally:
            await self._stack.aclose()
        if cancelled:
            if failure is not None:
                _log.error("execution host supervision failed before a cancelled close", exc_info=failure)
            raise asyncio.CancelledError()
        if failure is not None:
            raise failure


async def build_host(config: HostConfig, *, environ=os.environ, clock=None, rpc_factory=None,
                     arm_provider_factory=None, vendor_transport_factory=None) -> Host:
    """Assemble the authority and recover it; the caller serves MCP and then closes the host."""
    from robot_gateway.app import build_nav_execution
    from robot_gateway.authz import Principal, StaticTokenVerifier
    from robot_gateway.execution.rpc import ExecutionRpc
    from robot_gateway.execution.store import TaskStore
    from robot_gateway.policy import Grant, Policy
    from mcp_adapter.connection import ExecutionConnectionV2
    ExecutionConnectionV2.check_settings(allow_rearm=config.mcp["allow_rearm"],
                                         keepalive_idle_s=config.mcp["keepalive_idle_s"])
    tokens = _tokens(config, environ)
    verifier = StaticTokenVerifier({t: Principal(p["subject"], p.get("tenant")) for t, p in tokens.items()})
    grants = [Grant(g["principal"], g["robot_glob"], verb_allow=tuple(g["verb_allow"]),
                    verb_deny=tuple(g.get("verb_deny", ())), tenant=g.get("tenant")) for g in config.grants]
    policy = Policy(grants)
    stack = contextlib.AsyncExitStack()
    coordinator = None
    rpc = None
    vendor_rpc = None
    try:
        if config.profiles:
            if clock is None:
                from robot_gateway.execution.clock import SystemClock
                clock = SystemClock(suspend_tolerance_ns=config.clock["suspend_tolerance_ns"])
            store = stack.enter_context(TaskStore(config.store["path"], clock=clock,
                                                  namespace_ttl_ns=config.store["namespace_ttl_ns"],
                                                  history_ttl_ns=config.store["history_ttl_ns"],
                                                  max_tasks=config.store["max_tasks"]))
            coordinator = await build_nav_execution(config.profiles, store=store, clock=clock, policy=policy,
                                                    settings=config.settings, rpc_factory=rpc_factory,
                                                    arm_provider_factory=arm_provider_factory)
            await coordinator.recover()
            rpc = ExecutionRpc(coordinator, verifier)
        if config.vendor_profiles:
            from robot_gateway.providers.vendor_spec import build_vendor_rpc
            vendor_rpc = await build_vendor_rpc(
                config.vendor_profiles,
                verifier=verifier,
                policy=policy,
                transport_factory=vendor_transport_factory,
            )
    except BaseException:
        if vendor_rpc is not None:
            with contextlib.suppress(Exception):
                await vendor_rpc.halt_all()
        await stack.aclose()
        raise
    return Host(config, coordinator, rpc, tokens, stack, vendor_rpc=vendor_rpc)


async def serve_http(host: Host, *, ready: Optional[Callable[[str], None]] = None) -> None:
    """Serve the robot-exec/2 and/or vendor-spec/1 tools over Streamable HTTP on the loopback address."""
    import uvicorn
    from mcp_adapter.app import build_app_v2
    mcp = host.config.mcp
    app = build_app_v2(rpc=host.rpc, vendor_rpc=host.vendor_rpc, mount_path=mcp["mount_path"],
                       allow_rearm=mcp["allow_rearm"], keepalive_idle_s=mcp["keepalive_idle_s"])
    server = uvicorn.Server(uvicorn.Config(app, host=mcp["host"], port=mcp["port"], lifespan="on",
                                           log_level="warning", access_log=False))

    async def watch():
        announced = False
        while not (server.should_exit or host.stopping.is_set()):     # uvicorn's own signals set should_exit
            if server.started and not announced:
                announced = True
                if ready is not None:
                    bound = server.servers[0].sockets[0].getsockname()
                    name = f"[{bound[0]}]" if ":" in bound[0] else bound[0]
                    ready(f"http://{name}:{bound[1]}{mcp['mount_path']}/")
            await asyncio.sleep(0.01)
        server.should_exit = True                   # a stop asked before startup completes: never serve
        with contextlib.suppress(Exception):        # close() reports a failed halt
            await asyncio.shield(host.halt())       # every claim revoked before uvicorn waits on any client
        # Then nothing is left to serve: do not wait for clients. Dropping their connections also keeps uvicorn's
        # final Server.wait_closed() (which waits for every connection from Python 3.12.1) from waiting on an open
        # MCP stream.
        server.force_exit = True
        for listener in server.servers:             # no new connection after this one sweep
            listener.close()
        for connection in list(server.server_state.connections):
            transport = getattr(connection, "transport", None)
            if transport is not None:
                transport.close()
    watcher = asyncio.get_running_loop().create_task(watch())
    try:
        await server.serve()
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)


async def serve_stdio(host: Host, *, ready: Optional[Callable[[str], None]] = None) -> None:
    """Serve the robot-exec/2 tools on this process's stdin/stdout for the configured principal."""
    from mcp.server.stdio import stdio_server
    from mcp_adapter.server import build_mcp_server_v2
    mcp = host.config.mcp
    token = host.token_of(mcp["principal"])
    server = build_mcp_server_v2(host.rpc, vendor_rpc=host.vendor_rpc, token_provider=lambda: token,
                                 allow_rearm=mcp["allow_rearm"], keepalive_idle_s=mcp["keepalive_idle_s"])

    async def session():
        async with stdio_server() as (read, write):
            await server.run(read, write, server.create_initialization_options())
    loop = asyncio.get_running_loop()
    serving = loop.create_task(session(), name="mcp-stdio")
    stopped = loop.create_task(host.stopping.wait())
    if ready is not None and not host.stopping.is_set():
        ready("stdio")
    try:
        await asyncio.wait({serving, stopped}, return_when=asyncio.FIRST_COMPLETED)
    except BaseException:
        serving.cancel()
        raise
    finally:
        stopped.cancel()
    if serving.done():
        serving.result()                            # stdin closed: re-raises a failed session
        return
    # A stop was asked. The stdio reader blocks in a thread on stdin readline, which no cancellation interrupts
    # while the client keeps stdin open: cancel the session and do not wait for it (the CLI then exits).
    serving.cancel()


async def run(config: HostConfig, *, environ=os.environ, clock=None, rpc_factory=None, arm_provider_factory=None,
              vendor_transport_factory=None, ready: Optional[Callable[[str], None]] = None,
              started: Optional[Callable[[Host], None]] = None) -> None:
    host = await build_host(config, environ=environ, clock=clock, rpc_factory=rpc_factory,
                            arm_provider_factory=arm_provider_factory,
                            vendor_transport_factory=vendor_transport_factory)
    undo_signals, stopper = (lambda: None), None
    try:
        undo_signals = _stop_on_signals(host)
        stopper = asyncio.get_running_loop().create_task(_halt_when_stopping(host), name="host-stopper")
        host.start()
        if started is not None:
            started(host)
        if config.mcp["transport"] == "http":
            await serve_http(host, ready=ready)
        else:
            await serve_stdio(host, ready=ready)
    finally:
        try:
            await host.close()
        finally:
            if stopper is not None:
                stopper.cancel()
                await asyncio.gather(stopper, return_exceptions=True)
            undo_signals()


async def _halt_when_stopping(host: Host) -> None:
    """Whatever asked the stop (a signal, a failed supervision loop), revoke every claim at once, on any transport."""
    await host.stopping.wait()
    with contextlib.suppress(Exception):            # close() reports a failed halt
        await asyncio.shield(host.halt())


def _stop_on_signals(host: Host) -> Callable[[], None]:
    """While run() runs in the main thread, SIGINT and SIGTERM ask the host to stop: every claim is revoked and run()
    returns normally. uvicorn handles both itself while it serves and re-raises them after; these handlers keep that
    re-raise from killing the process before the store is closed. Returns the undo."""
    import signal
    import threading
    if threading.current_thread() is not threading.main_thread():
        return lambda: None
    loop = asyncio.get_running_loop()
    earlier = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
    for number in earlier:
        loop.add_signal_handler(number, host.stopping.set)

    def undo():
        for number, handler in earlier.items():
            loop.remove_signal_handler(number)
            if handler is not None:
                signal.signal(number, handler)      # e.g. asyncio.run's own SIGINT handler, or the embedder's
    return undo


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(prog="mcp-adapter", description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="run the robot-exec/2 MCP host from a JSON config")
    serve.add_argument("--config", required=True, help="host config (JSON)")
    args = parser.parse_args(argv)
    config = load_config(args.config)

    def announce(url):
        import sys
        print(json.dumps(dict(mcp=url)), file=sys.stderr, flush=True)   # stdout stays free for stdio MCP

    if config.mcp["transport"] == "stdio":
        asyncio.run(_run_then_exit(config, announce))
    else:
        asyncio.run(run(config, ready=announce))


async def _run_then_exit(config: HostConfig, announce: Callable[[str], None]) -> None:
    """stdio: MCP's stdin reader may stay blocked in a thread until the client closes stdin, and nothing interrupts
    it. Once run() has closed the host (every claim revoked, store closed), exit at once instead of waiting for it."""
    import sys
    import traceback
    code = 0
    try:
        await run(config, ready=announce)
    except BaseException:                           # also a late KeyboardInterrupt or a cancellation
        with contextlib.suppress(Exception):
            traceback.print_exc()
        code = 1
    finally:
        for stream in (sys.stdout, sys.stderr):
            with contextlib.suppress(Exception):    # e.g. EPIPE: the client closed our stdout
                stream.flush()
        os._exit(code)


if __name__ == "__main__":
    main()
