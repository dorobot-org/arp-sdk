"""An arm-only robot (EPYC loopback F2, 2026-12-07): a robot-exec/2 profile of an arm and maybe its gripper, with no
base and no Nav, such as a table-top B601. robot-exec/1 still needs a base, and profiles with a base are unchanged.

Simulated throughout: the in-process arm-exec/2 authority synthesizes its samples; nothing here is hardware evidence."""
import asyncio
import copy
import json

import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import ExecutionAuthContext, Principal, StaticTokenVerifier
from robot_gateway.policy import Grant, Policy
from robot_gateway.providers.arm_execution import ArmProvider

from .fake_arm_exec import MS, FakeArmExec
from .test_aggregation import ARM, ARM_MANAGED, SETTINGS, arm_endpoint, checked, no_gripper, robot_profile
from .test_arm_provider import EXECUTION, GRIP, NAMED, STOP_EVIDENCE
from .test_arm_tasks import goal, latched, running, submit, view
from .test_controller_slot import ALICE, BOB, GateRpc, claimed, code, epoch, session
from .test_nav_v2 import profile_v2

V1, V2 = "robot-exec/1", "robot-exec/2"
OPERATOR = ExecutionAuthContext(Principal("operator"))
# No base: no base recovery limits (stop speeds, window, age). The arm's stop_evidence carries its own.
ARM_SETTINGS = {k: v for k, v in SETTINGS.items() if k != "recovery"}
NAV_FIELDS = dict(resource="arm", endpoint=arm_endpoint(), frames=["map"],
                  limits=dict(linear_speed_m_s=0.25, angular_speed_rad_s=0.1), sources={}, max_state_age_ns=1,
                  execution={}, source_validation={})


def arm_only_profile(*, gripper=True, robot_id="r1", execution=EXECUTION):
    arm = dict(resource="arm", kind="arm", provider="arm-exec/2", capabilities=copy.deepcopy(ARM["pin"]),
               frames={"base": "arm_base"}, endpoint=arm_endpoint(), stop_evidence=dict(STOP_EVIDENCE),
               execution=copy.deepcopy(execution))
    components = [arm, dict(resource="gripper", kind="gripper", provider="arm-exec/2")] if gripper else [arm]
    return dict(robot_id=robot_id, definition_version="1", simulation=True,
                versions=dict(schema="robot-exec/2", core="0.2.0a1", package="sdk-sim-arm/1"), components=components)


def all_grants(robot="r1"):
    return [Grant(who, robot, verb_allow=("execution.*",)) for who in ("alice", "bob", "operator")]


async def arm_only_robot(store, clock, *, gripper=True, grants=None, robot_id="r1", settings=ARM_SETTINGS,
                         execution=EXECUTION):
    """The arm-only robot over the real ArmProvider, its domain rearmed at startup by the operator."""
    from robot_gateway.app import build_nav_execution
    fakes, factory_calls = [], []

    async def arm_factory(component, *, robot_id, clock, resources, simulated):
        factory_calls.append(list(resources))
        payload = copy.deepcopy(ARM_MANAGED["payload"])
        if not gripper:
            no_gripper(payload)
        fakes.append(FakeArmExec(clock, payload, robot_id=robot_id, gripper=gripper))
        return await ArmProvider.connect(component, robot_id=robot_id, clock=clock, resources=resources,
                                         simulated=simulated, rpc=fakes[-1])

    def no_nav(profile):
        raise AssertionError("an arm-only robot opens no Nav endpoint")
    c = await build_nav_execution([arm_only_profile(gripper=gripper, robot_id=robot_id, execution=execution)],
                                  store=store, clock=clock, policy=Policy(grants or all_grants(robot_id)), settings=settings,
                                  rpc_factory=no_nav, arm_provider_factory=arm_factory)
    assert factory_calls == [["arm", "gripper"] if gripper else ["arm"]], "one arm-exec/2 provider for the domain"
    clock.advance_ns(20 * MS)
    await c.reconcile()                     # the first proof revokes the domain; its stop window then fills
    clock.advance_ns(20 * MS)
    await c.rearm(OPERATOR, robot_id, "arm", 1, "startup")
    return c, fakes[0]


def stop_id(c, n, auth=ALICE):
    return c.store.issue_namespace(auth.identity, "r1") + f":stop-{n}"


# ---- profile -------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("gripper", [True, False])
def test_an_arm_only_profile_parses_without_nav_fields(gripper):
    from robot_gateway.execution.robot_profile import RobotProfile
    robot = RobotProfile.parse(arm_only_profile(gripper=gripper))
    assert [c.resource for c in robot.components] == (["arm", "gripper"] if gripper else ["arm"])
    assert robot.robot_id == "r1" and robot.simulation is True and robot.definition_version == "1"
    assert robot.versions == dict(schema="robot-exec/2", core="0.2.0a1", package="sdk-sim-arm/1")
    assert robot.policies == dict(arm_requires_still_base=False, gripper_during_arm=True), "no base to hold still"
    arm = robot.components[0]
    assert arm.stop_evidence == STOP_EVIDENCE and arm.execution == EXECUTION and arm.endpoint == arm_endpoint()
    if gripper:
        assert robot.components[1].stop_evidence == STOP_EVIDENCE, "the gripper rides the arm's policy"
    p = arm_only_profile(gripper=gripper)
    p["policies"] = dict(gripper_during_arm=False)
    assert RobotProfile.parse(p).policies == dict(arm_requires_still_base=False, gripper_during_arm=False)


def _without(key):
    def change(p):
        del p[key]
    return change


@pytest.mark.parametrize("name,change", [
    *[(f"nav field {key}", lambda p, key=key: p.update({key: copy.deepcopy(NAV_FIELDS[key])})) for key in NAV_FIELDS],
    ("unknown field", lambda p: p.update(extra=1)),
    *[(f"missing {key}", _without(key)) for key in ("robot_id", "definition_version", "simulation", "versions")],
    ("robot-exec/1", lambda p: p["versions"].update(schema="robot-exec/1")),
    ("unknown schema", lambda p: p["versions"].update(schema="robot-exec/3")),
    ("a nav version", lambda p: p["versions"].update(nav_api="nav-exec/2")),
    ("no package version", lambda p: p["versions"].pop("package")),
    ("an empty version", lambda p: p["versions"].update(core="")),
    ("simulation not a boolean", lambda p: p.update(simulation="true")),
    ("empty definition_version", lambda p: p.update(definition_version="")),
    ("empty robot_id", lambda p: p.update(robot_id="")),
    ("no components", lambda p: p.update(components=[])),
    ("components not a list", lambda p: p.update(components={})),
    ("a gripper alone", lambda p: p.update(components=p["components"][1:])),
    ("gripper before arm", lambda p: p.update(components=p["components"][::-1])),
    ("the arm twice", lambda p: p.update(components=[p["components"][0]] * 2)),
    ("a still-base policy", lambda p: p.update(policies=dict(arm_requires_still_base=False))),
    ("an unknown policy", lambda p: p.update(policies=dict(base_first=True))),
    ("a policy not a boolean", lambda p: p.update(policies=dict(gripper_during_arm="no"))),
    ("arm without endpoint", lambda p: p["components"][0].pop("endpoint")),
    ("arm stop_evidence without max_age_ns", lambda p: p["components"][0]["stop_evidence"].pop("max_age_ns")),
])
def test_an_arm_only_profile_is_exact(name, change):
    from robot_gateway.execution.robot_profile import RobotProfile
    p = arm_only_profile()
    change(p)
    with pytest.raises(ValueError):
        RobotProfile.parse(p)


def test_a_base_component_needs_the_nav_profile():
    """Without the Nav fields there is no base: a base component then names nothing to drive."""
    from robot_gateway.execution.robot_profile import RobotProfile
    p = arm_only_profile()
    p["components"].insert(0, copy.deepcopy(robot_profile()["components"][0]))
    with pytest.raises(ValueError, match="Nav"):
        RobotProfile.parse(p)


def test_robot_exec_1_still_needs_a_base():
    from robot_gateway.execution.robot_profile import RobotProfile
    from robot_gateway.providers.nav import NavProfile
    with pytest.raises(ValueError):
        NavProfile.parse(arm_only_profile())          # no Nav profile, so no robot-exec/1 robot
    v1 = profile_v2()
    v1["resource"] = "arm"
    with pytest.raises(ValueError, match="base"):
        NavProfile.parse(v1)
    p = arm_only_profile()
    p["versions"]["schema"] = "robot-exec/1"
    with pytest.raises(ValueError, match="robot-exec/2"):
        RobotProfile.parse(p)


def test_profiles_with_a_base_are_unchanged():
    from robot_gateway.execution.robot_profile import RobotProfile
    robot = RobotProfile.parse(robot_profile())
    assert [c.resource for c in robot.components] == ["base", "arm", "gripper"]
    assert robot.policies == dict(arm_requires_still_base=True, gripper_during_arm=True)
    p = robot_profile()
    p["policies"] = dict(arm_requires_still_base=False)
    assert RobotProfile.parse(p).policies["arm_requires_still_base"] is False
    p = robot_profile()
    p["components"] = robot_profile()["components"][1:]      # a Nav profile must list its base
    with pytest.raises(ValueError):
        RobotProfile.parse(p)
    p = robot_profile()
    p["components"] = robot_profile()["components"][:1]      # a standalone base may opt into robot-exec/2
    base_only = RobotProfile.parse(p)
    assert base_only.has_base and not base_only.has_arm and [c.resource for c in base_only.components] == ["base"]


# ---- definition ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("gripper", [True, False])
def test_an_arm_only_definition_drives_nowhere(gripper):
    from robot_gateway.execution.robot_profile import RobotProfile, assemble_definition
    robot = RobotProfile.parse(arm_only_profile(gripper=gripper))
    arm = checked(ARM) if gripper else checked(ARM, no_gripper)
    caps = {"arm": arm, "gripper": arm} if gripper else {"arm": arm}
    d = assemble_definition(robot, caps)
    resources = ["arm", "gripper"] if gripper else ["arm"]
    assert [c["resource"] for c in d["components"]] == resources
    assert d["static_limits"] == dict(linear_speed_m_s=0.0, angular_speed_rad_s=0.0)
    assert d["frames"] == ["arm_base"]
    expected = [("arm_move", ["arm"]), ("gripper", ["gripper"]), ("stop", resources)]
    assert [(op["name"], op["resources"]) for op in d["operations"]] == [x for x in expected if set(x[1]) <= set(resources)]
    assert d["backend_versions"] == dict(schema="robot-exec/2", core="0.2.0a1", package="sdk-sim-arm/1",
                                         feedback="simulated", arm_api_version="1.0",
                                         arm_description_sha256=ARM["pin"]["digest"])
    assert _native.validate_model("DeviceDefinitionV2", d) == d


# ---- startup -------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("gripper", [True, False])
def test_an_arm_only_robot_starts_without_nav_or_base_settings(store, clock, gripper):
    async def run():
        c, fake = await arm_only_robot(store, clock, gripper=gripper)
        resources = ["arm", "gripper"] if gripper else ["arm"]
        assert c.schema("r1") == V2 and sorted(c.providers) == [("r1", r) for r in resources]
        assert len({id(p) for p in c.providers.values()}) == 1, "one provider serves the stop domain"
        assert c.definitions_v2["r1"]["static_limits"] == dict(linear_speed_m_s=0.0, angular_speed_rad_s=0.0)
        assert c.sessions.recovery_limits is None and c.max_state_age_ns is None
        assert c.policies["r1"]["arm_requires_still_base"] is False
        assert not latched(c, "arm") and fake.epoch == 2 and not fake.latched, "rearmed by its own proof"
        assert not any(op in ("dispatch", "lease") for op, _ in fake.calls)
    asyncio.run(run())


def test_base_recovery_settings_stay_required_when_a_base_is_served(store, clock):
    from robot_gateway.app import build_nav_execution

    async def run():
        with pytest.raises(ValueError, match="recovery"):
            await build_nav_execution([profile_v2()], store=store, clock=clock, policy=Policy(all_grants()),
                                      settings=ARM_SETTINGS, rpc_factory=lambda p: GateRpc(clock, store))
    asyncio.run(run())


def test_one_gateway_serves_a_nav_robot_beside_an_arm_only_robot(store, clock):
    from robot_gateway.app import build_nav_execution

    async def run():
        async def arm_factory(component, *, robot_id, clock, resources, simulated):
            fake = FakeArmExec(clock, ARM_MANAGED["payload"], robot_id=robot_id)
            return await ArmProvider.connect(component, robot_id=robot_id, clock=clock, resources=resources,
                                             simulated=simulated, rpc=fake)
        nav = profile_v2()
        c = await build_nav_execution([nav, arm_only_profile(robot_id="r2")], store=store, clock=clock,
                                      policy=Policy(all_grants("*")), settings=SETTINGS,
                                      rpc_factory=lambda p: GateRpc(clock, store), arm_provider_factory=arm_factory)
        assert (c.schema("r1"), c.schema("r2")) == (V1, V2)
        assert sorted(c.providers) == [("r1", "base"), ("r2", "arm"), ("r2", "gripper")]
        assert c.max_state_age_ns == nav["max_state_age_ns"]
        with pytest.raises(ValueError):
            await build_nav_execution([nav, arm_only_profile(robot_id="r1")], store=store, clock=clock,
                                      policy=Policy(all_grants("*")), settings=SETTINGS,
                                      rpc_factory=lambda p: GateRpc(clock, store), arm_provider_factory=arm_factory)
    asyncio.run(run())


def test_the_coordinator_needs_a_state_age_only_for_a_base(store, clock):
    from robot_gateway.execution.coordinator import ExecutionCoordinator
    from robot_gateway.execution.sessions import ExecutionSessions
    from robot_gateway.execution.supervisor import Supervisor
    from .fake_provider import FakeProvider

    from robot_gateway.execution.sessions import RecoveryLimits

    def build(resources, definition, age):
        recovery = RecoveryLimits(0.01, 0.01, 20 * MS, 50 * MS) if "base" in resources else None
        sessions = ExecutionSessions(store, clock=clock, policy=Policy(all_grants()),
                                     resources={("r1", r): "fake" for r in resources}, session_timeout_ns=300 * MS,
                                     heartbeat_interval_ns=80 * MS, recovery_limits=recovery)
        provider = FakeProvider(clock, backend_instance="fake")
        return ExecutionCoordinator(sessions, Supervisor(sessions, gate_lease_ns=100 * MS, renewal_period_ns=40 * MS),
                                    providers={("r1", r): provider for r in resources}, definitions={"r1": definition},
                                    max_state_age_ns=age, provider_timeout_s=0.2)
    vectors = json.loads((__import__("pathlib").Path(__file__).resolve().parents[4]
                          / "packages/arp-sdk/contracts/execution-v2/vectors.json").read_text())
    arm_only = next(v["value"] for v in vectors["models"] if v["name"] == "definition_arm_only")
    arm_only = dict(arm_only, robot_id="r1")
    assert build(["arm"], arm_only, None).schema("r1") == V2
    from .test_coordinator import definition
    assert build(["base"], definition(), 100 * MS).schema("r1") == V1
    with pytest.raises(SdkError) as error:
        build(["base"], definition(), None)                          # a base needs its state age
    assert code(error) == "INVALID_ARGUMENT"
    base_only = next(v["value"] for v in vectors["models"] if v["name"] == "definition_base_only")
    assert build(["base"], dict(base_only, robot_id="r1"), 100 * MS).schema("r1") == V2
    with pytest.raises(SdkError) as error:
        build(["base"], dict(base_only, robot_id="r1"), None)        # a robot-exec/2 base still needs its state age
    assert code(error) == "INVALID_ARGUMENT"
    with pytest.raises(SdkError):
        ExecutionSessions(store, clock=clock, policy=Policy(all_grants()), resources={("r1", "base"): "fake"},
                          session_timeout_ns=300 * MS, heartbeat_interval_ns=80 * MS, recovery_limits=None)


# ---- dispatch, stop, revoke, rearm ---------------------------------------------------------------------------------


def test_an_arm_motion_on_an_arm_only_robot_needs_no_still_base(store, clock):
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        assert view(c, task_id)["phase"] == "running" and motion["record"]["phase"] == "ACTIVE"
        assert motion["params"]["resource"] == "arm" and motion["params"]["task_id"] == task_id
        clock.advance_ns(60 * MS)
        await c.supervise()
        assert motion["lease_seq"] == 2, "the supervisor renews the arm's lease"
        fake.complete(goal(c, task_id))
        await c.reconcile()
        task = view(c, task_id)
        assert task["phase"] == "succeeded" and task["result"]["executed"] is True
        # The Phase 2A ruling stands: a finished executed motion is proven still by a domain revoke, then rearmed.
        assert latched(c, "arm") and latched(c, "gripper") and task["stop_status"] == "stopping"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert view(c, task_id)["stop_status"] == "confirmed"
        await c.rearm(OPERATOR, "r1", "arm", c.sessions.resource("r1", "arm").control_epoch, "checked")
        assert not latched(c, "arm") and c.store.resource_status("r1", "arm")["task_id"] is None
        with pytest.raises(SdkError):                    # the old claim's epoch no longer authorizes motion
            await submit(c, s, "arm", NAMED)
        s = await c.claim(ALICE, "r1", s["session_id"], ["arm"])          # the client claims again (EPYC L9)
        assert epoch(s, "arm") == c.sessions.resource("r1", "arm").control_epoch
        task_id, motion = await running(c, s, "arm", dict(NAMED, plan_only=True), fake)
        assert motion["record"]["phase"] == "SUCCEEDED"                  # plan only: nothing moved
        await c.reconcile()
        task = view(c, task_id)
        assert task["result"]["executed"] is False and task["stop_status"] == "not_executed"
        assert not latched(c, "arm"), "a plan-only task settles without a domain proof"
    asyncio.run(run())


def test_a_gripper_task_and_its_scoped_stop_on_an_arm_only_robot(store, clock):
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, arm_motion = await running(c, s, "arm", NAMED, fake)
        grip_task, _ = await running(c, s, "gripper", GRIP, fake)
        snapshot = await c.stop(ALICE, "r1", scope={"resource": "gripper"}, stop_request_id=stop_id(c, 1))
        assert set(snapshot["per_resource"]) == {"arm", "gripper"} and fake.latched
        assert arm_motion["record"]["reason"] == "revoked"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        for task_id, kind in ((arm_task, "arm"), (grip_task, "gripper")):
            task = view(c, task_id)
            assert (task["phase"], task["stop_status"]) == ("cancelled", "confirmed")
            assert task["evidence"]["evidence"]["kind"] == kind
        stopped = c.sessions.resource("r1", "arm").control_epoch
        await c.rearm(OPERATOR, "r1", "arm", stopped, "checked")
        assert not latched(c, "arm") and not latched(c, "gripper") and fake.epoch == stopped + 1
    asyncio.run(run())


def test_a_robot_stop_on_an_arm_only_robot_stops_its_domain(store, clock):
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        stop = stop_id(c, 1, BOB)
        snapshot = await c.stop(BOB, "r1", scope={"robot": True}, stop_request_id=stop)
        assert set(snapshot["per_resource"]) == {"arm", "gripper"}
        assert motion["record"]["phase"] == "CANCELED" and fake.latched
        assert c.sessions.controller("r1") is None, "a stop releases the controller slot"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert view(c, task_id)["stop_status"] == "confirmed"
        snapshot = c.get_stop_v2(BOB.identity, "r1", stop)
        assert snapshot["stop_status"] == "confirmed"
        assert {r: e["stop_status"] for r, e in snapshot["per_resource"].items()} == dict(arm="confirmed",
                                                                                           gripper="confirmed")
    asyncio.run(run())


def test_an_arm_only_robot_has_no_base_to_claim_or_move(store, clock, motion):
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = session(c)
        for resources in (["base"], ["base", "arm"]):
            with pytest.raises(SdkError) as error:
                await c.claim(ALICE, "r1", s["session_id"], resources)
            assert code(error) == "RESOURCE_UNAVAILABLE", resources
        s = await c.claim(ALICE, "r1", s["session_id"], ["arm"])
        move = dict(motion, kind="move_to")
        with pytest.raises(SdkError) as error:
            await c.submit_motion(ALICE, "r1", session_id=s["session_id"], control_epoch=epoch(s, "arm"),
                                  request_id=dict(namespace_id=s["namespace_id"], sequence=1),
                                  definition_version="1", resource="base", motion=move)
        assert code(error) == "RESOURCE_UNAVAILABLE"
        assert not any(op == "dispatch" for op, _ in fake.calls)
    asyncio.run(run())


# ---- permissions ---------------------------------------------------------------------------------------------------


def test_arm_only_permissions_are_per_resource(store, clock):
    async def run():
        grants = [Grant("alice", "r1", verb_allow=("execution.read", "execution.arm.move")),
                  Grant("bob", "r1", verb_allow=("execution.stop",)),
                  Grant("operator", "r1", verb_allow=("execution.*",))]
        c, fake = await arm_only_robot(store, clock, grants=grants)
        s = session(c)
        with pytest.raises(SdkError) as error:
            await c.claim(ALICE, "r1", s["session_id"], ["arm", "gripper"])
        assert code(error) == "PERMISSION_DENIED"
        s = await c.claim(ALICE, "r1", s["session_id"], ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        with pytest.raises(SdkError) as error:
            await c.stop(ALICE, "r1", scope={"robot": True}, stop_request_id=stop_id(c, 1))
        assert code(error) == "PERMISSION_DENIED"
        with pytest.raises(SdkError) as error:
            c.sessions.open_robot(ExecutionAuthContext(Principal("mallory")), "r1")
        assert code(error) == "PERMISSION_DENIED"
        await c.stop(BOB, "r1", scope={"robot": True}, stop_request_id=stop_id(c, 1, BOB))
        assert motion["record"]["phase"] == "CANCELED"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        stopped = c.sessions.resource("r1", "arm").control_epoch
        for who in (ALICE, BOB):
            with pytest.raises(SdkError) as error:
                await c.rearm(who, "r1", "arm", stopped, "checked")
            assert code(error) == "PERMISSION_DENIED"
        await c.rearm(OPERATOR, "r1", "arm", stopped, "checked")
        assert not latched(c, "arm")
    asyncio.run(run())


# ---- the two schemas -----------------------------------------------------------------------------------------------


async def call(rpc, schema, op, params=None, token="good"):
    kind = "Request" if schema == V1 else "RequestV2"
    raw = _native.encode_model(kind, dict(schema=schema, call_id="t", robot_id="r1",
                                          operation=dict(op=op, params=params or {})))
    reply = json.loads(await rpc.handle_bytes(token, raw, route_robot="r1", schema=schema))
    return reply["outcome"]


@pytest.mark.parametrize("gripper", [True, False])
def test_robot_exec_1_clients_never_see_an_arm_only_robot(store, clock, motion, gripper):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        c, fake = await arm_only_robot(store, clock, gripper=gripper)
        assert c.sessions.serves_v2("r1"), "a lone arm is a robot-exec/2 robot too"
        rpc = ExecutionRpc(c, StaticTokenVerifier({"good": Principal("alice"), "none": Principal("mallory")}))
        assert await call(rpc, V1, "discover") == dict(status="ok", value=[])
        before = len(fake.calls)
        request_id = dict(namespace_id="ns-unknown", sequence=1)
        for op, params in [("describe", None), ("read_state", None), ("subscribe_state", dict(cursor=None)),
                           ("open_session", dict(resource="arm")), ("open_session", dict(resource="base")),
                           ("claim", dict(session_id="s-unknown", resource="base")),
                           ("submit_move_to", dict(session_id="s-unknown", control_epoch=1, request_id=request_id,
                                                   definition_version="1", resource="base", motion=motion)),
                           ("stop", dict(resource="base", stop_request_id="ns-unknown:stop-1")),
                           ("rearm", dict(resource="base", expected_epoch=1, reason="old client"))]:
            outcome = await call(rpc, V1, op, params)
            assert outcome["status"] == "error", op
            error = outcome["error"]
            assert (error["code"], error["category"], error["retry_advice"]) == ("SCHEMA_TOO_OLD", "refused", "never"), op
            assert "robot-exec/2" in error["detail"], op
            outcome = await call(rpc, V1, op, params, token="none")
            assert outcome["error"]["code"] == "PERMISSION_DENIED", op
        assert len(fake.calls) == before, "an old client never reaches the arm"
        assert c.store.saved_sessions() == []
        with pytest.raises(SdkError) as error:          # the sessions layer refuses it by itself too
            c.sessions.open(ALICE, "r1", "arm")
        assert code(error) == "SCHEMA_TOO_OLD"
        with pytest.raises(SdkError) as error:
            c.sessions.open(ALICE, "r1", "base")
        assert code(error) == "SCHEMA_TOO_OLD"
    asyncio.run(run())


def test_robot_exec_2_describes_an_arm_only_robot_and_reads_its_arm_state_without_a_base_pose(store, clock):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        c, fake = await arm_only_robot(store, clock)
        rpc = ExecutionRpc(c, StaticTokenVerifier({"good": Principal("alice")}))
        (entry,) = (await call(rpc, V2, "discover"))["value"]
        assert entry == dict(robot_id="r1", schemas=[V2], definition=c.definitions_v2["r1"])
        assert await call(rpc, V2, "describe") == dict(status="ok", value=c.definitions_v2["r1"])
        # ArmRobotStateV2: the arm part only (no base pose is invented); the event kind is arm_state.
        state = await call(rpc, V2, "read_state")
        assert state["status"] == "ok" and set(state["value"]) == {"robot_id", "arm", "resources"}, state
        epoch = str(c.sessions.resource("r1", "arm").control_epoch)
        assert state["value"]["resources"] == [dict(resource="arm", control_epoch=epoch, latched=False),
                                               dict(resource="gripper", control_epoch=epoch, latched=False)]
        arm = state["value"]["arm"]
        assert state["value"]["robot_id"] == "r1" and arm["joints"]["names"] == ["j1", "j2", "j3", "j4"]
        assert arm["valid"] is True and arm["source_timestamp"]["clock_domain"] == "test-boot"
        assert arm["gripper"] == dict(position=0.5, state="idle")
        decoded = _native.decode_model("ArmRobotStateV2", json.dumps(state["value"]))   # the wire form decodes
        assert json.loads(_native.encode_model("ArmRobotStateV2", decoded)) == state["value"]
        (event,) = (await call(rpc, V2, "subscribe_state", dict(cursor=None)))["value"]
        assert event["kind"] == "arm_state" and event["value"]["robot_id"] == "r1" and event["value"]["arm"] is not None
        # No stamped sample yet: the arm part is null, still not a base state and not an error.
        fake.state_unavailable = True
        assert await call(rpc, V2, "read_state") == dict(status="ok", value=dict(
            robot_id="r1", arm=None, resources=state["value"]["resources"]))
        fake.state_unavailable = False
        # The per-resource control state follows the gateway: a stop latches the whole stop domain.
        await c.stop(BOB, "r1", scope={"resource": "gripper"}, stop_request_id=stop_id(c, 9, BOB))
        stopped = (await call(rpc, V2, "read_state"))["value"]["resources"]
        assert [(r["resource"], r["latched"]) for r in stopped] == [("arm", True), ("gripper", True)]
        clock.advance_ns(20 * MS)
        await c.reconcile()
        await c.rearm(OPERATOR, "r1", "arm", int(epoch), "checked")
        rearmed = (await call(rpc, V2, "read_state"))["value"]["resources"]
        assert [(r["control_epoch"], r["latched"]) for r in rearmed] == [(str(int(epoch) + 1), False)] * 2
        opened = await call(rpc, V2, "open_session")
        assert opened["status"] == "ok"
        claimed_set = await call(rpc, V2, "claim", dict(session_id=opened["value"]["session_id"],
                                                        resources=["arm", "gripper"]))
        assert [x["resource"] for x in claimed_set["value"]["claims"]] == ["arm", "gripper"]
    asyncio.run(run())


def test_a_lone_arm_domain_rearms_with_its_policy_checks_and_a_health_pulse(store, clock):
    """An arm without a gripper is a stop domain of one: it rearms like the arm-and-gripper domain, refusing
    without its stop_evidence policy before any provider I/O, and pulsing health first (arm-exec/2 rearms only with
    current health). Before, a lone arm took the single-resource path and arm-exec/2 refused HEALTH."""
    async def run():
        c, fake = await arm_only_robot(store, clock, gripper=False)
        await c.stop(BOB, "r1", scope={"robot": True}, stop_request_id=stop_id(c, 1, BOB))
        clock.advance_ns(20 * MS)
        await c.reconcile()
        stopped = c.sessions.resource("r1", "arm").control_epoch
        policy, before = c.sessions.evidence_policies["r1"], len(fake.calls)
        c.sessions.evidence_policies["r1"] = None
        with pytest.raises(SdkError) as error:
            await c.rearm(OPERATOR, "r1", "arm", stopped, "checked")
        assert code(error) == "EVIDENCE_POLICY_MISSING" and len(fake.calls) == before
        c.sessions.evidence_policies["r1"] = policy
        clock.advance_ns(400 * MS)                                   # no supervisor cycle: health has lapsed
        await c.rearm(OPERATOR, "r1", "arm", stopped, "checked")
        ops = [op for op, _ in fake.calls[before:]]
        assert ops.index("health") < ops.index("rearm"), ops
        assert not latched(c, "arm") and fake.epoch == stopped + 1 and not fake.latched
    asyncio.run(run())


def test_a_rearm_attempt_owns_its_stop_domain_until_it_returns(store, clock):
    """Scoped review (Important 1): between a rearm attempt's stop-window reads and its rearm, reconcile proved the same
    domain; a SEQ_GAP it met moved the revoke on, and the rearm then cited a fence whose window nobody had read. Now
    reconcile starts no proof of a domain while a rearm attempt runs, and a second rearm of it is refused STALE_RESET.
    (A proof already under way can still end alongside; ArmProvider's proven-fence check keeps that fail-closed.)"""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        await c.stop(BOB, "r1", scope={"robot": True}, stop_request_id=stop_id(c, 1, BOB))
        clock.advance_ns(20 * MS)
        await c.reconcile()
        stopped = c.sessions.resource("r1", "arm").control_epoch
        provider = c.providers[("r1", "arm")]
        real, own, during = provider.rpc, [], {}

        class Interleave:
            async def call(self, op, params):
                reply = await real.call(op, params)
                if op == "evidence" and not during:
                    own.append(params["after_fence_seq"])
                    if len(own) == 2:                 # the attempt read both windows; now a sample is lost
                        fake.drop_joint_sample()
                        clock.advance_ns(MS)
                        before = len(fake.calls)
                        await c.reconcile()
                        during["reconcile"] = [o for o, _ in fake.calls[before:]]
                        with pytest.raises(SdkError) as error:
                            await c.rearm(OPERATOR, "r1", "arm", stopped, "again")
                        during["second"] = code(error)
                return reply
        provider.rpc = Interleave()
        await c.rearm(OPERATOR, "r1", "arm", stopped, "checked")
        assert during == dict(reconcile=[], second="STALE_RESET")
        cited = [p for op, p in fake.calls if op == "rearm"][-1]["fence"]["fence_seq"]
        assert own[0] == own[1] == cited and not fake.latched and not latched(c, "arm")
    asyncio.run(run())
