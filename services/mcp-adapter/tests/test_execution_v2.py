"""The MCP surface on robot-exec/2 (P12c contract, frozen 2026-12-08): ``robot_v2_<op>`` tools projected from the
shared v2 schema, arm-only and composite robots, dry runs, the opt-in session keeper, the opt-in rearm, the arm
binding, and a Streamable HTTP round trip. Everything runs in process against fakes; no hardware."""
import asyncio
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'services/robot-gateway/tests'))

V2 = "robot-exec/2"
READS = {"discover", "describe", "read_state", "get_session", "lookup_submission", "get_task", "get_stop"}
WRITES = {"open_session", "claim", "heartbeat", "release_session", "submit_motion", "request_cancel", "stop"}
ADAPTER = {"binding", "sessions"}
DRY_RUN = {"open_session", "claim", "submit_motion"}       # never on stop/release/cancel/heartbeat (review 2026-12-08)


def names(ops):
    return {"robot_v2_" + op for op in ops}


@pytest.fixture
def clock():
    from open_robot_sdk.testing import FakeClock
    return FakeClock(boot_id="test-boot", now_ns=0)


@pytest.fixture
def store(tmp_path, clock):
    from robot_gateway.execution.store import TaskStore
    with TaskStore(tmp_path / "tasks.sqlite", clock=clock, namespace_ttl_ns=2_000_000_000,
                   history_ttl_ns=4_000_000_000, max_tasks=100) as store:
        yield store


def rpc_for(c, **tokens):
    from robot_gateway.authz import Principal, StaticTokenVerifier
    from robot_gateway.execution.rpc import ExecutionRpc
    return ExecutionRpc(c, StaticTokenVerifier({t: Principal(who) for t, who in (tokens or {"good": "alice"}).items()}))


def connect(rpc, token="good", **kw):
    from mcp_adapter.connection import ExecutionConnectionV2
    return ExecutionConnectionV2(rpc, token=token, **kw)


async def ok(conn, name, robot_id="r1", **params):
    result = await conn.call("robot_v2_" + name, dict(robot_id=robot_id, params=params))
    assert not result.isError, (name, result.structuredContent)
    assert result.structuredContent["status"] == "ok"
    assert json.loads(result.content[0].text) == result.structuredContent      # one text block, the same JSON
    return result.structuredContent["value"]


async def err(conn, name, arguments):
    result = await conn.call("robot_v2_" + name, arguments)
    assert result.isError and result.structuredContent["status"] == "error", result.structuredContent
    return result.structuredContent["error"]


async def until(predicate, timeout_s=10.0):
    """Wait for a keeper effect on real time: deadline-bounded, never a fixed sleep (the box may be loaded)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while not predicate():
        assert loop.time() < deadline, "keeper effect not observed before the deadline"
        await asyncio.sleep(0.005)


def test_v2_tools_are_the_contracts_fixed_set_projected_from_the_shared_schema():
    from mcp_adapter.tools import execution_tools_v2
    from open_robot_sdk import _native
    schema = json.loads(_native.contract_schemas_v2())["request"]
    branches = {b["properties"]["op"]["const"]: b["properties"]["params"] for b in schema["$defs"]["OperationV2"]["oneOf"]}
    tools = {t.name: t for t in execution_tools_v2()}
    assert set(tools) == names(READS | WRITES | ADAPTER)           # no streams, no rearm unless the host allows it
    assert not any("estop" in n or "velocity" in n or "rearm" in n for n in tools)
    for name, tool in tools.items():
        op, s = name.removeprefix("robot_v2_"), tool.inputSchema
        assert s["additionalProperties"] is False and "$defs" in s, name
        if op in ADAPTER:
            continue
        assert s["properties"]["params"] == branches[op], name
        assert s["properties"]["robot_id"] == schema["properties"]["robot_id"], name
        assert ("dry_run" in s["properties"]) == (op in DRY_RUN), name
        assert s["required"] == (["params"] if op == "discover" else ["robot_id", "params"]), name
    binding = tools["robot_v2_binding"].inputSchema
    assert binding["required"] == ["robot_id", "params"]
    assert binding["properties"]["params"]["required"] == ["resource"]
    with_rearm = {t.name: t for t in execution_tools_v2(allow_rearm=True)}
    rearm = with_rearm["robot_v2_rearm"]
    assert rearm.inputSchema["properties"]["params"] == branches["rearm"] and "dry_run" in rearm.inputSchema["properties"]
    assert "hardware" in rearm.description and "stop proof" in rearm.description
    kept = {t.name for t in execution_tools_v2(keeper=True)}
    assert kept == names(READS | WRITES | ADAPTER) - {"robot_v2_heartbeat"}   # the keeper owns the sequence


def test_arm_only_robot_through_mcp_never_meets_schema_too_old(store, clock):
    from execution.test_arm_only import arm_only_robot

    async def run():
        c, fake = await arm_only_robot(store, clock)
        conn = connect(rpc_for(c))
        try:
            (entry,) = await ok(conn, "discover", robot_id=None)
            assert entry["robot_id"] == "r1" and entry["schemas"] == [V2]
            assert [x["resource"] for x in (await ok(conn, "describe"))["components"]] == ["arm", "gripper"]
            state = await ok(conn, "read_state")                    # the outcome, unchanged: ArmRobotStateV2
            assert set(state) == {"robot_id", "arm", "resources"} and state["arm"] is not None
            assert [(r["resource"], r["latched"]) for r in state["resources"]] == [("arm", False), ("gripper", False)]
            assert await ok(conn, "sessions", robot_id=None) == []
            session = await ok(conn, "open_session")
            claimed = await ok(conn, "claim", session_id=session["session_id"], resources=["arm", "gripper"])
            epoch = {x["resource"]: x["control_epoch"] for x in claimed["claims"]}
            await ok(conn, "heartbeat", session_id=session["session_id"], sequence="1")
            motion = dict(kind="arm_named", name="home", plan_only=True, budget_ns="5000000000", valid_until=None)
            submitted = await ok(conn, "submit_motion", session_id=session["session_id"], control_epoch=epoch["arm"],
                                 request_id=dict(namespace_id=session["namespace_id"], sequence="1"),
                                 definition_version=c.definitions_v2["r1"]["definition_version"], resource="arm",
                                 motion=motion)
            assert submitted["kind"] == "accepted", submitted
            task = await ok(conn, "get_task", task_id=submitted["value"]["task_id"])
            assert task["resource"] == "arm"
            sid = session["namespace_id"] + ":s1"
            stopped = await ok(conn, "stop", scope=dict(resource="gripper"), stop_request_id=sid)
            assert (await ok(conn, "get_stop", stop_request_id=sid))["stop_request_id"] == stopped["stop_request_id"]
            (kept,) = await ok(conn, "sessions", robot_id="r1")
            assert (kept["session_id"], kept["keeper"], kept["heartbeats"]) == (session["session_id"], "off", 1)
        finally:
            await conn.close()
    asyncio.run(run())


def test_composite_robot_claims_base_arm_and_gripper_through_mcp(store, clock):
    from execution.test_arm_tasks import arm_robot
    from execution.test_task_v2 import vector

    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        gateway = rpc_for(c)
        base = {k: v for k, v in vector("state_base_only").items() if k != "arm"}

        async def base_state(robot):          # this harness's Nav gate has no state source (as test_arm_tasks)
            return dict(base)
        gateway._base_state = base_state
        conn = connect(gateway)
        try:
            state = await ok(conn, "read_state")
            assert {"x", "y", "yaw", "arm"} <= set(state)                  # RobotStateV2 for a base robot
            session = await ok(conn, "open_session")
            claimed = await ok(conn, "claim", session_id=session["session_id"], resources=["base", "arm", "gripper"])
            assert [x["resource"] for x in claimed["claims"]] == ["base", "arm", "gripper"]
            await ok(conn, "release_session", session_id=session["session_id"])
            (released,) = await ok(conn, "sessions", robot_id="r1")
            assert (released["keeper"], released["reason"]) == ("stopped", "released")
        finally:
            await conn.close()
    asyncio.run(run())


def test_dry_run_returns_the_validated_frame_and_never_reaches_the_gateway(store, clock):
    from execution.test_arm_only import arm_only_robot

    async def run():
        c, fake = await arm_only_robot(store, clock)
        conn = connect(rpc_for(c))
        try:
            before = (len(fake.calls), c.store.saved_sessions())
            dry = await conn.call("robot_v2_open_session", dict(robot_id="r1", params={}, dry_run=True))
            assert not dry.isError
            value = dry.structuredContent["value"]
            assert value["dry_run"] is True and value["request"]["schema"] == V2
            assert value["request"]["operation"] == dict(op="open_session", params={})
            assert (len(fake.calls), c.store.saved_sessions()) == before and await ok(conn, "sessions", robot_id=None) == []
            bad = await err(conn, "submit_motion", dict(robot_id="r1", params=dict(resource="arm"), dry_run=True))
            assert bad["code"] == "INVALID_ARGUMENT"              # a dry run validates exactly like a real call
            # A stop, release, cancel or heartbeat that "succeeds" without happening would be a trap: never dry.
            safety = dict(stop=dict(scope=dict(robot=True), stop_request_id="x:1"), release_session=dict(session_id="s"),
                          request_cancel=dict(handle="h", cancel_request_id="c"), heartbeat=dict(session_id="s", sequence="1"))
            for op, params in safety.items():
                refused = await err(conn, op, dict(robot_id="r1", params=params, dry_run=True))
                assert refused["code"] == "INVALID_ARGUMENT" and "dry_run" in refused["detail"], (op, refused)
            assert (len(fake.calls), c.store.saved_sessions()) == before
            assert (await err(conn, "describe", dict(robot_id="r1", params={}, dry_run=True)))["code"] == \
                "INVALID_ARGUMENT"                                  # reads take no dry_run
        finally:
            await conn.close()
    asyncio.run(run())


def test_without_a_keeper_nothing_heartbeats_in_the_background_and_close_releases(store, clock):
    """The proxy deployment (#21): the client heartbeats; if it dies, the gateway's session timeout is the deadman."""
    from execution.test_arm_only import arm_only_robot

    async def run():
        c, fake = await arm_only_robot(store, clock)
        conn = connect(rpc_for(c))
        session = await ok(conn, "open_session")
        sid = session["session_id"]
        await asyncio.sleep(0.05)
        assert c.sessions._sessions[sid].sequence == 0               # no background heartbeat
        await ok(conn, "heartbeat", session_id=sid, sequence="1")
        assert (await err(conn, "heartbeat", dict(robot_id="r1", params=dict(session_id=sid, sequence="1"))))["code"] \
            == "STALE_SEQUENCE"
        await conn.close()
        assert c.sessions._sessions[sid].released
        assert (await err(conn, "describe", dict(robot_id="r1", params={})))["code"] == "CLIENT_CLOSED"
    asyncio.run(run())


def test_keeper_heartbeats_until_release_and_close_releases_what_it_opened(store, clock):
    from execution.test_arm_only import arm_only_robot

    async def run():
        c, fake = await arm_only_robot(store, clock)
        conn = connect(rpc_for(c), keepalive_idle_s=30.0, heartbeat_period_s=0.01)
        assert "robot_v2_heartbeat" not in {t.name for t in conn.list_tools()}
        session = await ok(conn, "open_session")
        sid = session["session_id"]
        await until(lambda: c.sessions._sessions[sid].sequence >= 3)   # liveness renewed without any tool call
        (kept,) = await ok(conn, "sessions", robot_id=None)
        assert kept["session_id"] == sid and kept["keeper"] == "active" and kept["heartbeats"] >= 3
        await ok(conn, "release_session", session_id=sid)
        after = c.sessions._sessions[sid].sequence
        await asyncio.sleep(0.05)
        assert c.sessions._sessions[sid].sequence == after and conn.sessions() == []   # the keeper stopped with it
        other = await ok(conn, "open_session")
        await conn.close()                                    # releases what this connection opened
        assert c.sessions._sessions[other["session_id"]].released
    asyncio.run(run())


def test_keeper_releases_an_idle_session_and_stops_on_a_heartbeat_error(store, clock):
    from execution.test_arm_only import arm_only_robot

    async def run():
        c, fake = await arm_only_robot(store, clock)
        conn = connect(rpc_for(c), heartbeat_period_s=0.01, keepalive_idle_s=0.08)
        try:
            session = await ok(conn, "open_session")
            await until(lambda: c.sessions._sessions[session["session_id"]].released)   # no tool call for 80 ms
            (gone,) = conn.sessions(include_stopped=True)
            assert gone["keeper"] == "stopped" and gone["reason"] == "idle_released"
        finally:
            await conn.close()
        # A session released behind the keeper's back: its next heartbeat fails and the keeper stops for good.
        conn = connect(rpc_for(c), heartbeat_period_s=0.01, keepalive_idle_s=30.0)
        other = connect(rpc_for(c))                           # same principal, another MCP connection
        try:
            second = await ok(conn, "open_session")
            await ok(other, "release_session", session_id=second["session_id"])
            await until(lambda: conn.sessions() == [])
            (stopped,) = conn.sessions(include_stopped=True)
            assert (stopped["keeper"], stopped["reason"], stopped["error"]) == ("stopped", "heartbeat_failed",
                                                                                "SESSION_EXPIRED")
            sequence = c.sessions._sessions[second["session_id"]].sequence
            await asyncio.sleep(0.05)
            assert c.sessions._sessions[second["session_id"]].sequence == sequence      # never reopens or renews
        finally:
            await conn.close(); await other.close()
    asyncio.run(run())


def test_close_releases_a_session_whose_keeper_stopped_while_the_gateway_still_holds_it(store, clock):
    """Review 2026-12-08 #3: a keeper that stops on an error other than the gateway ending the session leaves that
    session alive at the gateway; close() still releases it (M2), never leaving it to the session timeout."""
    from execution.test_arm_only import arm_only_robot
    from robot_gateway.execution.store import fail

    async def run():
        c, fake = await arm_only_robot(store, clock)
        rpc = rpc_for(c)

        class FlakyHeartbeat:
            def __getattr__(self, name):
                return getattr(rpc, name)

            async def handle(self, auth, request, **kw):
                if request["operation"]["op"] == "heartbeat":
                    raise fail("INTERNAL_ERROR", "injected heartbeat failure")
                return await rpc.handle(auth, request, **kw)
        conn = connect(FlakyHeartbeat(), heartbeat_period_s=0.01, keepalive_idle_s=30.0)
        try:
            sid = (await ok(conn, "open_session"))["session_id"]
            await until(lambda: conn.sessions() == [])
            (stopped,) = conn.sessions(include_stopped=True)
            assert (stopped["reason"], stopped["error"]) == ("heartbeat_failed", "INTERNAL_ERROR")
            assert not c.sessions._sessions[sid].released          # the gateway still holds it
        finally:
            await conn.close()
        assert c.sessions._sessions[sid].released                  # close released it
    asyncio.run(run())


def test_keeper_settings_are_checked():
    from mcp_adapter.connection import ExecutionConnectionV2

    class Rpc:
        def authenticate(self, token):
            return object()
    for bad in (0, -1.0, float("inf"), float("nan"), True, "60"):
        with pytest.raises(ValueError):
            ExecutionConnectionV2(Rpc(), token="t", keepalive_idle_s=bad)
    with pytest.raises(ValueError):
        ExecutionConnectionV2(Rpc(), token="t", heartbeat_period_s=0.5)   # a period without a keeper
    with pytest.raises(ValueError):
        ExecutionConnectionV2(Rpc(), token="t", allow_rearm="yes")


def test_rearm_is_offered_only_when_the_host_allows_it(store, clock):
    from execution.test_arm_only import arm_only_robot

    async def run():
        c, fake = await arm_only_robot(store, clock)
        hidden, allowed = connect(rpc_for(c)), connect(rpc_for(c), allow_rearm=True)
        try:
            params = dict(resource="arm", expected_epoch="2", reason="llm")
            assert "robot_v2_rearm" not in {t.name for t in hidden.list_tools()}
            refused = await err(hidden, "rearm", dict(robot_id="r1", params=params))
            assert refused["code"] == "INVALID_OPERATION"
            assert "robot_v2_rearm" in {t.name for t in allowed.list_tools()}
            # Offered, it is still the gateway's guarded rearm: an armed domain is refused, nothing is released.
            answer = await err(allowed, "rearm", dict(robot_id="r1", params=params))
            assert answer["code"] in ("GATE_NOT_LATCHED", "STALE_EPOCH"), answer
        finally:
            await hidden.close(); await allowed.close()
    asyncio.run(run())


def test_binding_names_the_arm_instance_the_gateway_drives(store, clock):
    from execution.test_arm_only import all_grants, arm_only_robot
    from robot_gateway.policy import Grant

    async def run():
        c, fake = await arm_only_robot(store, clock, grants=all_grants() + [
            Grant("nobody", "r1", verb_allow=("telemetry.read",))])
        conn, stranger = connect(rpc_for(c)), connect(rpc_for(c, other="nobody"), token="other")
        try:
            arm = c.sessions.resource("r1", "arm")
            assert await ok(conn, "binding", resource="arm") == dict(
                resource="arm", backend_instance=fake.binding["backend_instance"], boot_id=fake.binding["boot_id"],
                latched=arm.latched, control_epoch=str(arm.control_epoch), latch_reason=None)
            assert (await ok(conn, "binding", resource="gripper"))["backend_instance"] == fake.binding["backend_instance"]
            assert (await err(conn, "binding", dict(robot_id="r1", params=dict(resource="base"))))["code"] == \
                "RESOURCE_UNAVAILABLE"
            assert (await err(stranger, "binding", dict(robot_id="r1", params=dict(resource="arm"))))["code"] == \
                "PERMISSION_DENIED"
            for bad in (dict(robot_id="r1", params={}), dict(robot_id="r1", params=dict(resource="arm", x=1)),
                        dict(robot_id=None, params=dict(resource="arm")), dict(robot_id="r1", params=dict(resource=7))):
                assert (await err(conn, "binding", bad))["code"] == "INVALID_ARGUMENT", bad
        finally:
            await conn.close(); await stranger.close()
    asyncio.run(run())


def test_a_robot_served_only_with_robot_exec_1_gets_the_gateways_schema_mismatch(tmp_path):
    from execution.test_coordinator import make_service
    from open_robot_sdk.testing import FakeClock
    from robot_gateway.execution.store import TaskStore

    async def run():
        clock = FakeClock(boot_id="test-boot", now_ns=20_000_000)
        with TaskStore(tmp_path / "s.sqlite", clock=clock, namespace_ttl_ns=2_000_000_000,
                       history_ttl_ns=4_000_000_000, max_tasks=100) as store:
            c, p = make_service(store, clock)
            conn = connect(rpc_for(c))
            try:
                mismatch = await err(conn, "describe", dict(robot_id="r1", params={}))
                assert mismatch["code"] == "SCHEMA_MISMATCH"   # never translated to robot-exec/1
            finally:
                await conn.close()
    asyncio.run(run())


@pytest.mark.anyio
async def test_m3_streamable_http_round_trip_on_an_arm_only_robot(store, clock):
    """M3: describe -> open_session -> claim -> submit_motion(plan_only) -> get_task -> stop -> rearm over the real
    Streamable HTTP transport (in process via ASGI), and the HTTP session's end releases the v2 session."""
    import httpx
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import streamable_http_client
    from mcp_adapter.app import build_app_v2
    from execution.test_arm_only import arm_only_robot
    from execution.fake_arm_exec import MS

    c, fake = await arm_only_robot(store, clock)
    app = build_app_v2(rpc=rpc_for(c), mount_path="/mcp", allow_rearm=True)

    async def call(session, op, robot_id="r1", **params):
        result = await session.call_tool("robot_v2_" + op, dict(robot_id=robot_id, params=params))
        assert result.isError is False, (op, result.structuredContent)
        assert json.loads(result.content[0].text) == result.structuredContent
        return result.structuredContent["value"]

    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://mcp",
                             headers={"Authorization": "Bearer good"})
    async with app.router.lifespan_context(app):
        async with streamable_http_client("http://mcp/mcp/", http_client=http) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                listed = {t.name for t in (await session.list_tools()).tools}
                assert names(READS | WRITES | ADAPTER | {"rearm"}) == listed
                definition = await call(session, "describe")
                opened = await call(session, "open_session")
                claim = await call(session, "claim", session_id=opened["session_id"], resources=["arm"])
                (arm_claim,) = claim["claims"]
                motion = dict(kind="arm_named", name="home", plan_only=True, budget_ns="5000000000", valid_until=None)
                submitted = await call(session, "submit_motion", session_id=opened["session_id"],
                                       control_epoch=arm_claim["control_epoch"],
                                       request_id=dict(namespace_id=opened["namespace_id"], sequence="1"),
                                       definition_version=definition["definition_version"], resource="arm",
                                       motion=motion)
                assert submitted["kind"] == "accepted"
                await c.drain()
                await c.reconcile()
                task = await call(session, "get_task", task_id=submitted["value"]["task_id"])
                assert task["phase"] == "succeeded" and task["result"]["executed"] is False     # planned, not moved
                sid = opened["namespace_id"] + ":stop-1"
                stop = await call(session, "stop", scope=dict(resource="arm"), stop_request_id=sid)
                assert set(stop["per_resource"]) == {"arm", "gripper"} and fake.latched
                clock.advance_ns(20 * MS)
                await c.reconcile()                                  # the stop window proves the domain still
                epoch = await call(session, "rearm", resource="arm", expected_epoch=arm_claim["control_epoch"],
                                   reason="p12c round trip")
                assert int(epoch) == int(arm_claim["control_epoch"]) + 1 and not fake.latched
                # The scope stop ended the session holding the arm: its heartbeat is refused, and the record says so.
                refused = await session.call_tool("robot_v2_heartbeat", dict(
                    robot_id="r1", params=dict(session_id=opened["session_id"], sequence="1")))
                assert refused.isError and refused.structuredContent["error"]["code"] == "SESSION_EXPIRED"
                (ended,) = await call(session, "sessions", robot_id=None)
                assert (ended["keeper"], ended["reason"]) == ("stopped", "session_expired")
                # After the rearm the client opens a new session and claims again under the new epoch.
                again = await call(session, "open_session")
                reclaimed = await call(session, "claim", session_id=again["session_id"], resources=["arm"])
                assert reclaimed["claims"][0]["control_epoch"] == epoch
                await call(session, "heartbeat", session_id=again["session_id"], sequence="1")
    # The MCP session ended: the connection released the v2 session it still held.
    assert c.sessions._sessions[again["session_id"]].released
