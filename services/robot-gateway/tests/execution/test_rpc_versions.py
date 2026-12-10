"""robot-exec/2 beside a frozen robot-exec/1 (spec §2.1): routes, old clients, discovery."""
import asyncio
import copy
import json
from pathlib import Path

import pytest
from open_robot_sdk import _native
from robot_gateway.authz import Principal, StaticTokenVerifier
from robot_gateway.policy import Grant, Policy

from .fake_provider import FakeProvider
from .test_coordinator import auth, definition

VECTORS = json.loads((Path(__file__).resolve().parents[4]
                      / "packages/arp-sdk/contracts/execution-v2/vectors.json").read_text())
V1, V2 = "robot-exec/1", "robot-exec/2"


def v2_definition(robot="r2"):
    (value,) = [v["value"] for v in VECTORS["models"] if v["name"] == "definition_base_arm_gripper"]
    return dict(copy.deepcopy(value), robot_id=robot)


def base_view(d):
    """The robot-exec/1 view: no components, only the operations that involve the base."""
    view = {k: copy.deepcopy(v) for k, v in d.items() if k != "components"}
    view["operations"] = [{k: v for k, v in op.items() if k != "resources"} for op in view["operations"]
                          if "base" in op["resources"]]
    assert [op["name"] for op in view["operations"]] == ["move_to"]
    return view


def make_two_robots(store, clock, *, r2_definition=None, r2_resources=("base", "arm", "gripper")):
    """r1: one component (robot-exec/1). r2: base, arm and gripper (robot-exec/2)."""
    from robot_gateway.execution.coordinator import ExecutionCoordinator
    from robot_gateway.execution.rpc import ExecutionRpc
    from robot_gateway.execution.sessions import ExecutionSessions, RecoveryLimits
    from robot_gateway.execution.supervisor import Supervisor
    backends = {"base": "fake-nav-2", "arm": "fake-arm", "gripper": "fake-arm"}
    resources = {("r1", "base"): "fake-nav", **{("r2", r): backends[r] for r in r2_resources}}
    sessions = ExecutionSessions(store, clock=clock, policy=Policy([
        Grant("alice", "r1", verb_allow=("execution.*",)), Grant("alice", "r2", verb_allow=("execution.*",))]),
        resources=resources, session_timeout_ns=300_000_000, heartbeat_interval_ns=80_000_000,
        recovery_limits=RecoveryLimits(0.01, 0.01, 20_000_000, 50_000_000))
    supervisor = Supervisor(sessions, gate_lease_ns=100_000_000, renewal_period_ns=80_000_000)
    providers = {("r1", "base"): FakeProvider(clock),
                 **{("r2", r): FakeProvider(clock, robot_id="r2", backend_instance=backends[r]) for r in r2_resources}}
    coordinator = ExecutionCoordinator(sessions, supervisor, providers=providers,
                                       definitions={"r1": definition(), "r2": r2_definition or v2_definition()},
                                       max_state_age_ns=100_000_000, provider_timeout_s=0.2)
    return coordinator, providers, ExecutionRpc(coordinator, StaticTokenVerifier({"good": Principal("alice")}))


def frame(schema, op, params=None, robot="r2"):
    kind = "Request" if schema == V1 else "RequestV2"
    return _native.encode_model(kind, dict(schema=schema, call_id="t", robot_id=robot,
                                           operation=dict(op=op, params=params or {})))


async def call(rpc, schema, op, params=None, robot="r2"):
    raw = frame(schema, op, params, robot)
    reply = json.loads(await rpc.handle_bytes("good", raw, route_robot=robot, schema=schema))
    assert reply["schema"] == schema and reply["call_id"] == "t"
    return reply["outcome"]


def test_v1_control_refused_on_multi_component_robot(store, clock, motion):
    """Decision 2026-12-06 (a): a robot-exec/1 client may hold an observe-and-stop session on a multi-component
    robot, never control: claim, submit and rearm are SCHEMA_TOO_OLD, and so is a session on another resource than
    the base its view shows."""
    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        request_id = dict(namespace_id="ns-unknown", sequence=1)
        for op, params in [
            ("open_session", dict(resource="arm")),
            ("open_session", dict(resource="gripper")),
            ("claim", dict(session_id="s-unknown", resource="base")),
            ("submit_move_to", dict(session_id="s-unknown", control_epoch=1, request_id=request_id,
                                    definition_version="2", resource="base", motion=motion)),
            ("rearm", dict(resource="base", expected_epoch=1, reason="old client")),
        ]:
            outcome = await call(rpc, V1, op, params)
            assert outcome["status"] == "error", op
            error = outcome["error"]
            assert (error["code"], error["category"], error["retry_advice"]) == (
                "SCHEMA_TOO_OLD", "refused", "never"), op
        assert all(not p.calls for p in providers.values()), "an old client never reaches a component"
        assert c.store.saved_sessions() == []
    asyncio.run(run())


def test_v1_client_gets_an_observe_and_stop_session_on_multi_component_robot(store, clock):
    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        opened = await call(rpc, V1, "open_session", dict(resource="base"))
        assert opened["status"] == "ok" and opened["value"]["claimed"] is False
        session = opened["value"]
        sid = session["session_id"]
        assert (await call(rpc, V1, "heartbeat", dict(session_id=sid, sequence=1)))["status"] == "ok"
        got = await call(rpc, V1, "get_session", dict(session_id=sid))
        assert got["status"] == "ok" and got["value"]["session"]["claimed"] is False
        claim = await call(rpc, V1, "claim", dict(session_id=sid, resource="base"))
        assert claim["error"]["code"] == "SCHEMA_TOO_OLD"
        assert c.sessions.controller("r2") is None and c.store.controller("r2") is None, "never the slot"
        assert all(c.sessions.resource("r2", r).owner is None for r in ("base", "arm", "gripper"))
        latched = {r: c.sessions.resource("r2", r).latched for r in ("base", "arm", "gripper")}
        released = await call(rpc, V1, "release_session", dict(session_id=sid))
        assert released["status"] == "ok" and released["value"]["released"] is True
        assert {r: c.sessions.resource("r2", r).latched for r in ("base", "arm", "gripper")} == latched
        assert all(not p.calls for p in providers.values()), "observing never reaches a component"
    asyncio.run(run())


def test_sessions_layer_itself_refuses_v1_control_on_multi_component_robot(store, clock):
    """Defence in depth: an in-process caller of ExecutionSessions gets the same refusals as the RPC route."""
    from open_robot_sdk.errors import SdkError
    c, providers, rpc = make_two_robots(store, clock)
    session = c.sessions.open(auth(), "r2", "base")
    with pytest.raises(SdkError) as error:
        c.sessions.claim(auth(), session["session_id"])
    assert (error.value.code, error.value.category, error.value.retry_advice) == ("SCHEMA_TOO_OLD", "refused", "never")
    assert c.sessions.resource("r2", "base").owner is None and c.sessions.controller("r2") is None
    for resource in ("arm", "gripper"):
        with pytest.raises(SdkError) as error:
            c.sessions.open(auth(), "r2", resource)
        assert error.value.code == "SCHEMA_TOO_OLD"
    clock.advance_ns(20_000_000)
    asyncio.run(c.rearm(auth(), "r1", "base", 1, "test startup"))
    single = c.sessions.open(auth(), "r1", "base")      # a one-component robot is unchanged
    assert c.sessions.claim(auth(), single["session_id"])["claimed"] is True


def test_v1_describe_and_read_state_still_answer_base_view(store, clock):
    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        described = await call(rpc, V1, "describe")
        assert described == dict(status="ok", value=base_view(v2_definition()))
        _native.validate_model("DeviceDefinition", described["value"])
        state = await call(rpc, V1, "read_state")
        assert state["status"] == "ok"
        expected = await providers[("r2", "base")].read_state()
        assert state["value"] == json.loads(_native.encode_model("RobotState", expected))
        events = await call(rpc, V1, "subscribe_state", dict(cursor=None))
        assert [e["kind"] for e in events["value"]] == ["state"]
        assert "arm" not in events["value"][0]["value"]
    asyncio.run(run())


def test_v1_unchanged_on_single_component_robot(store, clock, motion):
    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        assert await call(rpc, V1, "describe", robot="r1") == dict(status="ok", value=definition())
        clock.advance_ns(20_000_000)
        await c.rearm(auth(), "r1", "base", 1, "test startup")
        opened = await call(rpc, V1, "open_session", dict(resource="base"), robot="r1")
        assert opened["status"] == "ok" and opened["value"]["resource"] == "base"
        claimed = await call(rpc, V1, "claim", dict(session_id=opened["value"]["session_id"], resource="base"),
                             robot="r1")
        assert claimed["status"] == "ok" and claimed["value"]["claimed"] is True
        state = await call(rpc, V1, "read_state", robot="r1")
        assert state["status"] == "ok" and state["value"]["robot_id"] == "r1"
        refused = await call(rpc, V2, "describe", robot="r1")
        assert (refused["error"]["code"], refused["error"]["category"]) == ("SCHEMA_MISMATCH", "refused")
    asyncio.run(run())


def test_v2_describe_and_read_state_on_multi_component_robot(store, clock):
    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        assert await call(rpc, V2, "describe") == dict(status="ok", value=v2_definition())
        state = await call(rpc, V2, "read_state")
        assert state["status"] == "ok" and state["value"]["arm"] is None
        assert _native.decode_model("RobotStateV2", json.dumps(state["value"]))["robot_id"] == "r2"
        events = await call(rpc, V2, "subscribe_state", dict(cursor=None))
        assert [e["kind"] for e in events["value"]] == ["state"]
        assert _native.decode_model("WireEventV2", json.dumps(events["value"][0]))["value"]["arm"] is None
    asyncio.run(run())


def test_v2_route_rejects_v1_frames(store, clock):
    async def run():
        from websockets.asyncio.client import connect
        from websockets.exceptions import ConnectionClosed
        from robot_gateway.transports.ws import WsExecutionServer
        c, providers, rpc = make_two_robots(store, clock)
        with pytest.raises(Exception):
            await rpc.handle_bytes("good", frame(V1, "describe"), route_robot="r2", schema=V2)
        with pytest.raises(Exception):
            await rpc.handle_bytes("good", frame(V2, "describe"), route_robot="r2", schema=V1)
        with pytest.raises(Exception):
            await rpc.handle_bytes("good", frame(V2, "describe"), route_robot="r2", schema="robot-exec/3")
        ws = await WsExecutionServer.start(rpc, host="127.0.0.1", port=0)
        try:
            assert ws.url.endswith("/execution/v1") and ws.url_v2.endswith("/execution/v2")
            async with connect(ws.url_v2, additional_headers={"Authorization": "Bearer good"}) as conn:
                await conn.send(frame(V2, "describe").decode())
                assert json.loads(await conn.recv())["outcome"]["value"]["components"][1]["resource"] == "arm"
            async with connect(ws.url_v2, additional_headers={"Authorization": "Bearer good"}) as conn:
                await conn.send(frame(V1, "describe").decode())
                with pytest.raises(ConnectionClosed):
                    await conn.recv()
            async with connect(ws.url, additional_headers={"Authorization": "Bearer good"}) as conn:
                await conn.send(frame(V2, "describe").decode())
                with pytest.raises(ConnectionClosed):
                    await conn.recv()
        finally:
            await ws.close()
    asyncio.run(run())


def test_both_versions_mounted_on_the_execution_app_and_zenoh(store, clock):
    async def run():
        import zenoh
        from starlette.testclient import TestClient
        from ws_adapter.app import build_execution_app
        from robot_gateway.transports.zenoh import ZenohExecutionServer
        c, providers, rpc = make_two_robots(store, clock)

        def connect():
            with TestClient(build_execution_app(rpc)) as client:
                with client.websocket_connect("/execution/v2", headers={"Authorization": "Bearer good"}) as ws:
                    ws.send_text(frame(V2, "describe").decode())
                    assert ws.receive_json()["schema"] == V2
                with client.websocket_connect("/execution/v1", headers={"Authorization": "Bearer good"}) as ws:
                    ws.send_text(frame(V1, "describe").decode())
                    assert ws.receive_json()["schema"] == V1
        await asyncio.to_thread(connect)
        z = await ZenohExecutionServer.start(rpc, listen="tcp/127.0.0.1:0")
        config = zenoh.Config()
        config.insert_json5("mode", '"client"')
        config.insert_json5("connect/endpoints", json.dumps([z.endpoint]))
        config.insert_json5("scouting/multicast/enabled", "false")
        session = await asyncio.to_thread(zenoh.open, config)

        def get(key, raw):
            replies = list(session.get(key, payload=raw, attachment="good", timeout=2.0))
            assert len(replies) == 1
            return replies[0]
        try:
            ok = await asyncio.to_thread(get, "robot-exec/v2/r2/rpc", frame(V2, "describe"))
            assert json.loads(ok.ok.payload.to_bytes())["schema"] == V2
            old = await asyncio.to_thread(get, "robot-exec/v1/r2/rpc", frame(V1, "describe"))
            assert json.loads(old.ok.payload.to_bytes())["outcome"]["value"] == base_view(v2_definition())
            mixed = await asyncio.to_thread(get, "robot-exec/v2/r2/rpc", frame(V1, "describe"))
            assert mixed.ok is None
            listed = await asyncio.to_thread(get, "robot-exec/v2/_discovery/rpc", frame(V2, "discover", robot=None))
            assert [e["robot_id"] for e in json.loads(listed.ok.payload.to_bytes())["outcome"]["value"]] == [
                "r1", "r2"]
        finally:
            await asyncio.to_thread(session.close)
            await z.close()
    asyncio.run(run())


def test_discover_lists_schemas_per_robot(store, clock):
    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        listed = await call(rpc, V2, "discover", robot=None)
        assert listed == dict(status="ok", value=[
            dict(robot_id="r1", schemas=[V1], definition=None),
            dict(robot_id="r2", schemas=[V2], definition=v2_definition())])
        for entry in listed["value"]:
            _native.validate_model("DiscoveryEntry", entry)
        old = await call(rpc, V1, "discover", robot=None)
        assert old == dict(status="ok", value=[definition(), base_view(v2_definition())])
    asyncio.run(run())


def test_coordinator_requires_a_v2_definition_matching_its_components(store, clock):
    with pytest.raises(ValueError, match="robot-exec/2"):
        make_two_robots(store, clock, r2_definition=dict(definition(), robot_id="r2"))
    with pytest.raises(ValueError, match="components"):
        make_two_robots(store, clock, r2_resources=("base", "arm"))


def test_v1_stop_on_multi_component_robot_stops_whole_robot(store, clock):
    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        # A pure robot-exec/1 client: its stop id's namespace comes from its own observe-and-stop session.
        namespace = (await call(rpc, V1, "open_session", dict(resource="base")))["value"]["namespace_id"]
        epochs = {r: str(c.sessions.resource("r2", r).control_epoch) for r in ("base", "arm", "gripper")}
        sid = namespace + ":stop-1"
        handle = await call(rpc, V1, "stop", dict(resource="base", stop_request_id=sid))
        assert handle == dict(status="ok", value=dict(robot_id="r2", resource="base", stop_request_id=sid,
                                                      control_epoch=epochs["base"]))
        assert all(c.sessions.resource("r2", r).latched for r in ("base", "arm", "gripper")), "the whole robot"
        for r in ("base", "arm", "gripper"):
            assert ("revoke", int(epochs[r])) in providers[("r2", r)].calls, r
        got = await call(rpc, V1, "get_stop", dict(stop_request_id=sid))
        assert got == dict(status="ok", value=dict(handle=handle["value"], stop_status="stopping", evidence=None))

        providers[("r2", "arm")].can_fence = False      # the arm's revoke is not confirmed
        sid = namespace + ":stop-2"
        await call(rpc, V1, "stop", dict(resource="base", stop_request_id=sid))
        got = await call(rpc, V1, "get_stop", dict(stop_request_id=sid))
        assert got["value"]["stop_status"] == "unknown", "the weakest component, never confirmed"
    asyncio.run(run())
