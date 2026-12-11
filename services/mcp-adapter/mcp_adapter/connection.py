"""Per-client connection state: UNBOUND -> BOUND(one robot) -> closed.
Dispatches base tools locally and robot verbs through a gateway
ControlSession. Holds no safety logic -- close() delegates to the session,
which the gateway turns into a safe-stop if driving."""

from __future__ import annotations

import json
import time
from typing import Awaitable, Callable, Optional

import mcp.types as types

from robot_gateway import GatewayError, SessionState
from mcp_adapter.errors import to_error_result
from mcp_adapter.naming import ToolNameMap
from mcp_adapter.tools import BASE_TOOLS, build_robot_tools


def _ok(data: dict) -> types.CallToolResult:
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=json.dumps(data))],
        structuredContent=data,
        isError=False,
    )


class Connection:
    def __init__(
        self,
        gateway,
        *,
        token: Optional[str],
        on_tools_changed: Callable[[], Awaitable],
        driving_idle_timeout_s: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._gateway = gateway
        self._token = token
        self._on_tools_changed = on_tools_changed
        self._idle_timeout = driving_idle_timeout_s
        self._clock = clock
        self._robot_id: Optional[str] = None
        self._session = None
        self._robot_tools: list = []
        self._name_map = ToolNameMap.from_verbs([])
        self._last_activity = clock()

    # ---- tool listing -------------------------------------------------
    def list_tools(self) -> list:
        return list(BASE_TOOLS) + list(self._robot_tools)

    # ---- dispatch -----------------------------------------------------
    async def call(self, name: str, arguments: dict) -> types.CallToolResult:
        arguments = dict(arguments or {})
        self._last_activity = self._clock()   # client is alive
        try:
            if name == "list_robots":
                return _ok({"robots": self._gateway.catalog.robots()})
            if name == "select_robot":
                return await self._select(arguments["robot_id"])
            if name == "release_robot":
                return await self._release()
            return await self._invoke_verb(name, arguments)
        except Exception as e:  # noqa: BLE001 -- collapse ALL failures to the taxonomy
            # Nothing throws past the transport boundary uncaught (spec §6):
            # gateway errors keep their code; anything else maps to INTERNAL.
            return to_error_result(e)

    async def _select(self, robot_id: str) -> types.CallToolResult:
        """Bind this connection to one robot, atomically.

        §16.2 admits UNBOUND and BOUND and nothing between. Everything derived
        from the advert is therefore built before any of it is committed, and
        the gateway session is released if that derivation fails -- otherwise a
        colliding advert would leave a control session open on a robot the
        caller is not bound to, which only the dead-man would ever reclaim, and
        only if the session had reached DRIVING.

        open() stays first so authorization is still the first gate: reading
        the catalog ahead of it would change which error an unauthorized caller
        sees, and ROBOT_NOT_FOUND tells them more than AUTHZ_DENIED does.
        """
        if self._session is not None:
            await self._release()
        session = self._gateway.sessions.open(self._token, robot_id)
        try:
            caps = self._gateway.catalog.capabilities(robot_id)
            verbs = [c["verb"] for c in caps.commands if c.get("verb")]
            name_map = ToolNameMap.from_verbs(verbs)
            robot_tools = build_robot_tools(self._gateway.catalog, robot_id)
        except Exception:
            # Nothing has been committed, so close the session directly rather
            # than via close(), which would tear down state we never set.
            session.close()
            raise
        self._session = session
        self._robot_id = robot_id
        self._name_map = name_map
        self._robot_tools = robot_tools
        # Notify after committing: the tools really are bound at this point,
        # and a dropped notification is a client-refresh problem, not a
        # half-bound connection.
        await self._on_tools_changed()
        return _ok({"bound": robot_id})

    async def _release(self) -> types.CallToolResult:
        prev = self._robot_id
        self.close()
        await self._on_tools_changed()
        return _ok({"released": prev})

    async def _invoke_verb(self, name: str, arguments: dict) -> types.CallToolResult:
        if self._session is None:
            return types.CallToolResult(
                content=[types.TextContent(
                    type="text", text="select a robot first (call select_robot)")],
                structuredContent={"code": "NOT_BOUND",
                                   "msg": "no robot bound"},
                isError=True,
            )
        verb = self._name_map.verb_for(name)
        if verb is None:
            return types.CallToolResult(
                content=[types.TextContent(type="text", text=f"unknown tool {name!r}")],
                structuredContent={"code": "VERB_UNSUPPORTED", "msg": name},
                isError=True,
            )
        data = self._session.invoke(verb, arguments)
        return _ok(data if isinstance(data, dict) else {"result": data})

    # ---- dead-man -----------------------------------------------------
    def check_deadman(self) -> None:
        """Safe-stop a DRIVING session whose client has gone silent past the
        idle timeout. A robot in motion with an absent controller must stop;
        the client keeps it alive by issuing calls. No-op unless DRIVING, so
        an idle OBSERVING session (no motion) is never disturbed."""
        session = self._session
        if session is None or session.state != SessionState.DRIVING:
            return
        if self._clock() - self._last_activity > self._idle_timeout:
            self.close()   # -> gateway safe-stop

    # ---- teardown -----------------------------------------------------
    def close(self) -> None:
        session, self._session = self._session, None
        self._robot_id = None
        self._robot_tools = []
        self._name_map = ToolNameMap.from_verbs([])
        if session is not None:
            session.close()   # gateway safe-stops if it was DRIVING


class ExecutionConnection:
    """A principal-bound view of the one ExecutionRpc authority.

    No Python task state machine or automatic lease keeper. Only sessions opened
    by this connection are released on close; observing an SDK session does not
    transfer ownership to MCP. The gateway enforces bounded liveness regardless
    of whether HTTP teardown is observed.
    """

    def __init__(self, rpc, *, token: str):
        self._rpc = rpc
        self._auth = rpc.authenticate(token)
        self._opened: dict[str, str] = {}
        self._closed = False

    def list_tools(self):
        from mcp_adapter.tools import execution_tools
        return execution_tools()

    async def call(self, name: str, arguments: dict) -> types.CallToolResult:
        from uuid import uuid4
        from open_robot_sdk import _native
        from open_robot_sdk.errors import SdkError
        from robot_gateway.execution.store import fail
        from robot_gateway.execution.rpc import wire
        try:
            if self._closed:
                raise fail("CLIENT_CLOSED", "MCP connection is closed")
            if name not in {tool.name for tool in self.list_tools()}:
                raise fail("INVALID_OPERATION", "unknown execution tool")
            if not isinstance(arguments, dict) or set(arguments) - {"robot_id", "params"}:
                raise fail("INVALID_ARGUMENT", "expected robot_id and params")
            op = name.removeprefix("robot_")
            request = _native.validate_request(json.dumps(dict(
                schema="robot-exec/1", call_id=uuid4().hex,
                robot_id=arguments.get("robot_id"),
                operation=dict(op=op, params=arguments.get("params")),
            ), allow_nan=False))
            raw = await self._rpc.handle(self._auth, request, route_robot=request["robot_id"])
            outcome = json.loads(raw)["outcome"]
            if outcome["status"] == "ok":
                if op == "open_session":
                    self._opened[outcome["value"]["session_id"]] = request["robot_id"]
                elif op == "release_session":
                    self._opened.pop(request["operation"]["params"]["session_id"], None)
        except SdkError as error:
            outcome = dict(status="error", error=wire("SdkError", {
                key: getattr(error, key) for key in (
                    "code", "category", "retry_advice", "submission", "request_id", "task_id", "detail")
            }))
        except (TypeError, ValueError):
            error = fail("INVALID_ARGUMENT", "arguments do not match execution contract")
            outcome = dict(status="error", error=wire("SdkError", {
                key: getattr(error, key) for key in (
                    "code", "category", "retry_advice", "submission", "request_id", "task_id", "detail")
            }))
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=json.dumps(outcome))],
            structuredContent=outcome, isError=outcome["status"] == "error",
        )

    async def close(self):
        # Sequential, bounded by gateway provider timeouts. On teardown failure,
        # the gateway's own heartbeat timeout remains the authority.
        if self._closed:
            return
        self._closed = True
        from uuid import uuid4
        opened, self._opened = self._opened, {}
        for session_id, robot_id in opened.items():
            await self._rpc.handle(self._auth, dict(
                schema="robot-exec/1", call_id=uuid4().hex, robot_id=robot_id,
                operation=dict(op="release_session", params=dict(session_id=session_id)),
            ), route_robot=robot_id)


_V2 = "robot-exec/2"
_STOPPED_KEPT = 32          # stopped session records kept for robot_v2_sessions, oldest dropped


def _positive_seconds(name: str, value) -> float:
    import math
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number of seconds")
    return float(value)


class _Kept:
    """One session this connection opened; with the keeper on, also its heartbeat task."""

    def __init__(self, robot_id: str, session_id: str, period_s: Optional[float]):
        import asyncio
        self.robot_id, self.session_id, self.period_s = robot_id, session_id, period_s
        self.sequence = 0
        self.heartbeats = 0
        self.keeper = "off" if period_s is None else "active"
        self.reason: Optional[str] = None
        self.error: Optional[str] = None
        self.wake = asyncio.Event()
        self.task = None

    @property
    def live(self) -> bool:
        return self.keeper in ("off", "active")

    def view(self) -> dict:
        return dict(session_id=self.session_id, robot_id=self.robot_id, keeper=self.keeper, heartbeats=self.heartbeats,
                    reason=self.reason, error=self.error)


class ExecutionConnectionV2:
    """A principal-bound robot-exec/2 view of the one ExecutionRpc authority (P12c contract).

    No task state machine. Tools are ``robot_v2_<op>`` with the shared schema's params; ``structuredContent`` is the
    gateway outcome unchanged. Sessions this connection opened are released when it closes. Background heartbeats
    are opt-in: without ``keepalive_idle_s`` the client sends ``robot_v2_heartbeat`` itself and the gateway's session
    timeout is the deadman if it dies. With it, a keeper renews each session this connection opened (liveness only,
    never a task budget or a motion lease), stops on release, on a heartbeat error (never reopens or re-claims) and
    on close, and releases the session after ``keepalive_idle_s`` without any tool call; heartbeat is then not a tool.
    """

    def __init__(self, rpc, *, token: str, keepalive_idle_s: Optional[float] = None,
                 heartbeat_period_s: Optional[float] = None, allow_rearm: bool = False,
                 monotonic: Callable[[], float] = time.monotonic, vendor_rpc=None):
        from mcp_adapter.tools import (
            V2_ADAPTER, V2_OPERATIONS, V2_PREFIX, V2_REARM,
            VENDOR_PREFIX, execution_tools_v2, vendor_tools,
        )
        self.check_settings(allow_rearm=allow_rearm, keepalive_idle_s=keepalive_idle_s,
                            heartbeat_period_s=heartbeat_period_s)
        if rpc is None and vendor_rpc is None:
            raise ValueError("ExecutionConnectionV2 requires rpc or vendor_rpc")
        self._idle_s = None if keepalive_idle_s is None else float(keepalive_idle_s)
        self._period_s = None if heartbeat_period_s is None else float(heartbeat_period_s)
        self._rpc = rpc
        self._vendor_rpc = vendor_rpc
        self._auth = (rpc or vendor_rpc).authenticate(token)
        v2_list = execution_tools_v2(allow_rearm=allow_rearm, keeper=self._idle_s is not None) if rpc is not None else []
        vendor_list = vendor_tools(allow_rearm=allow_rearm) if vendor_rpc is not None else []
        self._tools = v2_list + vendor_list
        operations = dict(V2_OPERATIONS, **(V2_REARM if allow_rearm else {}), **{op: False for op in V2_ADAPTER})
        self._ops = {t.name: (t.name.removeprefix(V2_PREFIX), operations[t.name.removeprefix(V2_PREFIX)])
                     for t in v2_list}
        self._vendor_ops = {t.name: t.name.removeprefix(VENDOR_PREFIX) for t in vendor_list}
        self._now = monotonic
        self._last_use = monotonic()
        self._kept: dict[str, _Kept] = {}
        self._owed: dict[str, _Kept] = {}       # keeper stopped, gateway may still hold it: released at close
        self._stopped: list[_Kept] = []
        self._closed = False

    @staticmethod
    def check_settings(*, allow_rearm=False, keepalive_idle_s=None, heartbeat_period_s=None) -> None:
        """Refuse a bad host setting at startup, not at the first MCP session."""
        if keepalive_idle_s is not None:
            _positive_seconds("keepalive_idle_s", keepalive_idle_s)
        if heartbeat_period_s is not None:
            if keepalive_idle_s is None:
                raise ValueError("heartbeat_period_s needs the keeper (keepalive_idle_s)")
            _positive_seconds("heartbeat_period_s", heartbeat_period_s)
        if not isinstance(allow_rearm, bool):
            raise ValueError("allow_rearm must be a boolean")

    def list_tools(self) -> list:
        return list(self._tools)

    def sessions(self, *, include_stopped: bool = False, robot_id: Optional[str] = None) -> list[dict]:
        kept = list(self._kept.values()) + (self._stopped if include_stopped else [])
        return [k.view() for k in kept if robot_id is None or k.robot_id == robot_id]

    async def call(self, name: str, arguments: dict) -> types.CallToolResult:
        from uuid import uuid4
        from open_robot_sdk import _native
        from open_robot_sdk.errors import SdkError
        from robot_gateway.execution.rpc import wire
        from robot_gateway.execution.store import fail
        try:
            if self._closed:
                raise fail("CLIENT_CLOSED", "MCP connection is closed")
            if name in self._vendor_ops:
                self._last_use = self._now()
                outcome = await self._call_vendor(self._vendor_ops[name], arguments)
            elif name not in self._ops:
                raise fail("INVALID_OPERATION", "unknown execution tool")
            else:
                self._last_use = self._now()
                op, dry = self._ops[name]
                if isinstance(arguments, dict) and "dry_run" in arguments and not dry:
                    raise fail("INVALID_ARGUMENT", f"{name} takes no dry_run: only open_session, claim, submit_motion and "
                                                   "rearm can be validated without sending")
                allowed = {"robot_id", "params"} | ({"dry_run"} if dry else set())
                if not isinstance(arguments, dict) or set(arguments) - allowed or "params" not in arguments:
                    raise fail("INVALID_ARGUMENT", "expected robot_id and params" + (" and dry_run" if dry else ""))
                dry_run = arguments.get("dry_run", False)
                if not isinstance(dry_run, bool):
                    raise fail("INVALID_ARGUMENT", "dry_run must be a boolean")
                robot, params = arguments.get("robot_id"), arguments["params"]
                if op == "sessions":
                    if params != {} or not (robot is None or isinstance(robot, str)):
                        raise fail("INVALID_ARGUMENT", "sessions takes an optional robot_id and empty params")
                    outcome = dict(status="ok", value=self.sessions(include_stopped=True, robot_id=robot))
                elif op == "binding":
                    if (not isinstance(robot, str) or not isinstance(params, dict) or set(params) != {"resource"}
                            or not isinstance(params["resource"], str)):
                        raise fail("INVALID_ARGUMENT", "binding takes robot_id and params {resource}")
                    outcome = dict(status="ok", value=self._rpc.backend_binding(self._auth, robot, params["resource"]))
                else:
                    request = _native.validate_request_v2(json.dumps(dict(
                        schema=_V2, call_id=uuid4().hex, robot_id=robot, operation=dict(op=op, params=params),
                    ), allow_nan=False))
                    if dry_run:
                        outcome = dict(status="ok", value=dict(dry_run=True, request=wire("RequestV2", request)))
                    else:
                        outcome = json.loads(await self._rpc.handle(self._auth, request, route_robot=request["robot_id"],
                                                                    schema=_V2))["outcome"]
                        self._observe(op, request, outcome)
        except SdkError as error:
            outcome = _error_outcome(error)
        except (TypeError, ValueError):
            outcome = _error_outcome(fail("INVALID_ARGUMENT", "arguments do not match the robot-exec/2 contract"))
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=json.dumps(outcome))],
            structuredContent=outcome, isError=outcome["status"] == "error",
        )

    async def _call_vendor(self, op: str, arguments: dict) -> dict:
        from robot_gateway.execution.store import fail
        if not isinstance(arguments, dict):
            raise fail("INVALID_ARGUMENT", "arguments must be an object")
        try:
            json.dumps(arguments, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise fail("INVALID_ARGUMENT", f"non-JSON or NaN/Infinity argument: {exc}") from exc
        if op == "discover":
            if arguments:
                raise fail("INVALID_ARGUMENT", "robot_vendor_discover takes no arguments")
            return dict(status="ok", value=await self._vendor_rpc.discover(self._auth))
        if op == "state":
            if set(arguments) != {"robot_id"} or not isinstance(arguments["robot_id"], str) or not arguments["robot_id"]:
                raise fail("INVALID_ARGUMENT", "robot_vendor_state requires {robot_id}")
            return dict(status="ok", value=await self._vendor_rpc.read_state(self._auth, arguments["robot_id"]))
        if op == "invoke":
            if (
                set(arguments) != {"robot_id", "verb", "params"}
                or not isinstance(arguments["robot_id"], str) or not arguments["robot_id"]
                or not isinstance(arguments["verb"], str) or not arguments["verb"]
                or not isinstance(arguments["params"], dict)
            ):
                raise fail("INVALID_ARGUMENT", "robot_vendor_invoke requires {robot_id, verb, params}")
            val = await self._vendor_rpc.invoke(
                self._auth, arguments["robot_id"], arguments["verb"], arguments["params"]
            )
            return dict(status="ok", value=val)
        if op in ("estop", "rearm"):
            if (
                "robot_id" not in arguments
                or set(arguments) - {"robot_id", "reason"}
                or not isinstance(arguments["robot_id"], str) or not arguments["robot_id"]
                or ("reason" in arguments and not isinstance(arguments["reason"], str))
            ):
                raise fail("INVALID_ARGUMENT", f"robot_vendor_{op} requires {{robot_id[, reason]}}")
            reason = arguments.get("reason", op if op == "estop" else "operator_rearm")
            fn = self._vendor_rpc.estop if op == "estop" else self._vendor_rpc.rearm
            return dict(status="ok", value=await fn(self._auth, arguments["robot_id"], reason))
        raise fail("INVALID_OPERATION", f"unknown vendor tool op {op!r}")

    def _observe(self, op: str, request: dict, outcome: dict):
        """Track the sessions this connection opened from what the gateway answered (never from guesses)."""
        params = request["operation"]["params"]
        if outcome["status"] != "ok":
            # The gateway ended the session (expiry, or a stop that took its resource): stop tracking it.
            if op in ("heartbeat", "claim", "get_session") and outcome["error"]["code"] == "SESSION_EXPIRED":
                self._released(params["session_id"], "session_expired")
            return
        value = outcome["value"]
        if op == "open_session":
            self._keep(request["robot_id"], value)
        elif op == "release_session":
            self._released(params["session_id"], "released")
        elif op == "get_session" and value["released"]:
            self._released(params["session_id"], "session_expired")
        elif op == "heartbeat":
            k = self._kept.get(params["session_id"])
            if k is not None:
                k.sequence, k.heartbeats = max(k.sequence, params["sequence"]), k.heartbeats + 1

    async def close(self):
        """Stop every keeper, then release each session this connection opened and has not seen released.
        Sequential and bounded by the gateway's provider timeouts; on a failed release the gateway's session timeout
        still holds."""
        import asyncio
        if self._closed:
            return
        self._closed = True
        kept = list(self._kept.values())
        for k in kept:
            k.wake.set()
        await asyncio.gather(*(k.task for k in kept if k.task is not None), return_exceptions=True)
        for k in list(self._kept.values()) + list(self._owed.values()):
            outcome = await self._send(k.robot_id, "release_session", dict(session_id=k.session_id))
            if k.live:
                k.error = None if outcome["status"] == "ok" else outcome["error"]["code"]
            self._retire(k, "connection_closed", ended=True)
            self._owed.pop(k.session_id, None)

    # -- keeper --------------------------------------------------------------------------------------------------

    def _keep(self, robot_id: str, session: dict):
        import asyncio
        period_s = None
        if self._idle_s is not None:
            period_s = int(session["heartbeat_interval_ns"]) / 1e9
            if self._period_s is not None:
                period_s = min(period_s, self._period_s)     # never slower than the gateway asks
        k = _Kept(robot_id, session["session_id"], period_s)
        self._kept[k.session_id] = k
        if period_s is not None:
            k.task = asyncio.get_running_loop().create_task(self._run(k), name=f"mcp-keeper-{k.session_id}")

    async def _run(self, k: _Kept):
        import asyncio
        try:
            while True:
                try:
                    await asyncio.wait_for(k.wake.wait(), k.period_s)
                    return                                  # released or closing
                except asyncio.TimeoutError:
                    pass
                if self._closed or not k.live:
                    return
                if self._now() - self._last_use >= self._idle_s:
                    outcome = await self._send(k.robot_id, "release_session", dict(session_id=k.session_id))
                    if outcome["status"] != "ok":
                        k.error = outcome["error"]["code"]
                    self._retire(k, "idle_released", ended=_ended(outcome))
                    return
                k.sequence += 1
                outcome = await self._send(k.robot_id, "heartbeat", dict(session_id=k.session_id, sequence=k.sequence))
                if outcome["status"] != "ok":
                    k.error = outcome["error"]["code"]
                    # Never reopens or re-claims. A session the gateway did not end is still released at close.
                    self._retire(k, "heartbeat_failed", ended=_ended(outcome))
                    return
                k.heartbeats += 1
        except Exception:   # the keeper must never die silently with the session still marked kept
            k.error = "KEEPER_FAILED"
            self._retire(k, "keeper_failed", ended=False)

    def _released(self, session_id: str, reason: str):
        """The gateway answered that the session ended: nothing is owed for it any more."""
        self._owed.pop(session_id, None)
        k = self._kept.get(session_id)
        if k is not None:
            k.wake.set()
            self._retire(k, reason, ended=True)

    def _retire(self, k: _Kept, reason: str, *, ended: bool):
        """Stop tracking ``k`` as live. Unless the gateway ended it (``ended``), close() still releases it."""
        if not k.live:
            return
        k.keeper, k.reason = "stopped", reason
        self._kept.pop(k.session_id, None)
        if not ended:
            self._owed[k.session_id] = k
        self._stopped = (self._stopped + [k])[-_STOPPED_KEPT:]

    async def _send(self, robot_id: str, op: str, params: dict) -> dict:
        from uuid import uuid4
        from open_robot_sdk.errors import SdkError
        try:
            raw = await self._rpc.handle(self._auth, dict(
                schema=_V2, call_id=uuid4().hex, robot_id=robot_id, operation=dict(op=op, params=params),
            ), route_robot=robot_id, schema=_V2)
            return json.loads(raw)["outcome"]
        except SdkError as error:
            return _error_outcome(error)


def _ended(outcome: dict) -> bool:
    """Whether a release or heartbeat outcome shows the gateway no longer holds the session."""
    return outcome["status"] == "ok" or outcome["error"]["code"] == "SESSION_EXPIRED"


def _error_outcome(error) -> dict:
    from robot_gateway.execution.rpc import wire
    return dict(status="error", error=wire("SdkError", {
        key: getattr(error, key) for key in (
            "code", "category", "retry_advice", "submission", "request_id", "task_id", "detail")
    }))
