"""One robot assembled from its components (spec §1.2, §1.3, §3.1): base (nav_api), arm and gripper (arm_api)."""
import asyncio
import copy
import importlib.util
import json
import os
import subprocess
import sys
import types
import uuid
from pathlib import Path

import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from robot_gateway.policy import Grant, Policy

from .test_fence_store import BINDING
from .test_nav_v2 import Rpc, profile_v2

ROOT = Path(__file__).resolve().parents[4]
CAPS = {v["name"]: v for v in json.loads(
    (ROOT / "packages/arp-sdk/contracts/capabilities/vectors.json").read_text())["valid"]}
NAV = CAPS["nav_api_1_5_managed_with_limits"]
NAV_UNVERIFIED = CAPS["nav_api_1_5_managed_without_limits_config"]
ARM = CAPS["arm_api_1_0_reference_arm_with_gripper"]
ARM_MANAGED = CAPS["arm_api_1_0_managed_reference_arm_with_gripper"]   # what an arm-exec/2 describe carries
TOOL = ROOT / "services/robot-gateway/tools/pin_capabilities.py"
# A nav_api 1.5 Dora Nav checkout, given explicitly: no machine-specific default, so the pin test skips without it.
NAV_ROOT = Path(os.environ["NAV_API_1_5_ROOT"]) if os.environ.get("NAV_API_1_5_ROOT") else None
SETTINGS = dict(session_timeout_ns=300_000_000, heartbeat_interval_ns=80_000_000, gate_lease_ns=100_000_000,
                renewal_period_ns=40_000_000, provider_timeout_s=.2,
                recovery=dict(max_linear_speed=.01, max_angular_speed=.01, window_ns=20_000_000,
                              max_age_ns=50_000_000))
PULSE = dict(binding=BINDING, simulated=True, sequence='1', issued_at_ns='0', valid_until_ns='100')


def arm_endpoint():
    return dict(host="127.0.0.1", port=9990, timeout_s=1.0, token_env="ARM_EXEC_TOKEN")


def robot_profile(*, nav=NAV, arm=ARM, gripper=True, limits=None, reverse=0.2, arm_frames=None):
    """A P4B-shaped nav-exec/2 profile that also lists its components (robot-exec/2)."""
    p = profile_v2()
    p["versions"]["schema"] = "robot-exec/2"
    p["definition_version"] = "2"
    p["limits"] = limits or dict(linear_speed_m_s=0.25, angular_speed_rad_s=0.1)
    p["components"] = [
        dict(resource="base", kind="mobile_base", provider="nav-exec/2", capabilities=copy.deepcopy(nav["pin"]),
             frames={"map": "map"}, reverse_speed_m_s=reverse),
        dict(resource="arm", kind="arm", provider="arm-exec/2", capabilities=copy.deepcopy(arm["pin"]),
             frames={"base": "arm_base"} if arm_frames is None else arm_frames, endpoint=arm_endpoint())]
    if gripper:
        p["components"].append(dict(resource="gripper", kind="gripper", provider="arm-exec/2"))
    return p


def checked(vector, change=None):
    from robot_gateway.providers.capabilities import CapabilityPin, check_capabilities
    payload = copy.deepcopy(vector["payload"])
    if change:
        change(payload)
    pin = vector["pin"]
    return check_capabilities(payload, CapabilityPin(pin["api"], tuple(pin["min_version"]), pin["digest"],
                                                     pin["component_robot"]))


def no_gripper(payload):
    payload["end_effector"] = None
    payload["resources"] = ["arm"]


def assemble(profile, *, nav=None, arm=None):
    from robot_gateway.execution.robot_profile import RobotProfile, assemble_definition
    robot = RobotProfile.parse(profile)
    arm = arm or checked(ARM)
    caps = {"base": nav or checked(NAV), "arm": arm}
    if any(c.resource == "gripper" for c in robot.components):
        caps["gripper"] = arm
    return assemble_definition(robot, caps)


def code(error):
    return getattr(error.value, "code", None)


class FakeArm:
    """In-process stand-in until the arm-exec/2 provider exists (Task 8): capabilities and validity only."""
    protocol = "arm-exec/2"

    def __init__(self, capabilities):
        self.capabilities = capabilities
        self.backend_instance = capabilities.instance_id
        self.invalid = False


async def build(store, clock, profile, *, arm=None, rpc=None):
    from robot_gateway.app import build_nav_execution
    rpc = rpc or Rpc(clock, store)
    rpc.description["api_capabilities"] = copy.deepcopy(NAV["payload"])
    arms = []

    async def arm_factory(component, *, robot_id, clock, **kw):
        arms.append(FakeArm(arm or checked(ARM)))
        return arms[-1]
    c = await build_nav_execution([profile], store=store, clock=clock,
                                  policy=Policy([Grant("alice", "*", verb_allow=("execution.*",))]),
                                  settings=SETTINGS, rpc_factory=lambda p: rpc, arm_provider_factory=arm_factory)
    return c, rpc, arms


def test_one_provider_per_resource(store, clock):
    from robot_gateway.execution.robot_profile import RobotProfile
    p = robot_profile()
    p["components"].append(copy.deepcopy(p["components"][1]))
    with pytest.raises(ValueError, match="one provider per resource"):
        RobotProfile.parse(p)
    p = robot_profile()
    del p["components"][0]
    with pytest.raises(ValueError, match="base"):
        RobotProfile.parse(p)
    p = robot_profile()
    del p["components"][1]
    with pytest.raises(ValueError, match="gripper"):
        RobotProfile.parse(p)
    p = robot_profile()
    p["components"][2]["endpoint"] = arm_endpoint()
    with pytest.raises(ValueError, match="gripper"):
        RobotProfile.parse(p)
    p = robot_profile()
    p["components"] = []
    with pytest.raises(ValueError, match="base"):
        RobotProfile.parse(p)
    p = robot_profile()
    p["components"] = p["components"][:1]
    base_only = RobotProfile.parse(p)
    assert base_only.has_base and not base_only.has_arm and [c.resource for c in base_only.components] == ["base"]
    from robot_gateway.providers.nav import NavProfile
    p = robot_profile()
    p["versions"]["schema"] = "robot-exec/1"
    with pytest.raises(ValueError, match="robot-exec/2"):
        RobotProfile.parse(p)
    p = profile_v2()
    p["versions"]["schema"] = "robot-exec/2"
    with pytest.raises(ValueError, match="robot-exec/2"):
        NavProfile.parse(p)
    with pytest.raises(ValueError, match="components"):
        RobotProfile.parse(profile_v2())

    async def run():
        from robot_gateway.app import build_nav_execution
        with pytest.raises(ValueError, match="one provider per resource"):
            await build_nav_execution([profile_v2(), profile_v2()], store=store, clock=clock,
                                      policy=Policy([]), settings=SETTINGS, rpc_factory=lambda p: Rpc(clock, store))
        # The default arm factory is ArmProvider.connect: without the arm's credential nothing is sent to it.
        os.environ.pop("ARM_EXEC_TOKEN", None)
        with pytest.raises(ValueError, match="arm-exec/2 credential environment variable missing"):
            rpc = Rpc(clock, store)
            rpc.description["api_capabilities"] = copy.deepcopy(NAV["payload"])
            await build_nav_execution([robot_profile()], store=store, clock=clock, policy=Policy([]),
                                      settings=SETTINGS, rpc_factory=lambda p: rpc)
        c, rpc, arms = await build(store, clock, robot_profile())
        assert c.providers[("r1", "arm")] is c.providers[("r1", "gripper")] is arms[0]
        assert c.schema("r1") == "robot-exec/2"
    asyncio.run(run())


def test_frames_are_mapped_and_never_collide():
    from robot_gateway.execution.robot_profile import RobotProfile
    d = assemble(robot_profile())
    assert d["frames"] == ["map", "arm_base"]
    assert [(c["resource"], c["frames"]) for c in d["components"]] == [
        ("base", ["map"]), ("arm", ["arm_base"]), ("gripper", ["arm_base"])]
    with pytest.raises(ValueError, match="collide"):
        RobotProfile.parse(robot_profile(arm_frames={"base": "map"}))
    with pytest.raises(ValueError, match="frames"):
        RobotProfile.parse(robot_profile(arm_frames={"base": "arm_base", "tool": "arm_base"}))
    with pytest.raises(ValueError, match="frames"):
        RobotProfile.parse(robot_profile(arm_frames={}))
    with pytest.raises(SdkError) as error:
        assemble(robot_profile(), arm=checked(ARM, lambda p: p.update(frames=["base", "tool"])))
    assert code(error) == "DEFINITION_MISMATCH"
    with pytest.raises(SdkError) as error:
        assemble(robot_profile(arm_frames={"world": "arm_base"}))
    assert code(error) == "DEFINITION_MISMATCH"


def test_profile_limits_must_not_exceed_capability_limits():
    exact = dict(linear_speed_m_s=0.3, angular_speed_rad_s=0.1472072816879318)
    base = assemble(robot_profile(limits=exact, reverse=0.2))["components"][0]["limits"]
    assert base == {"mobile_base": dict(exact, reverse_speed_m_s=0.2)}
    for limits, reverse in [(dict(exact, linear_speed_m_s=0.31), 0.2), (dict(exact, angular_speed_rad_s=0.15), 0.2),
                            (exact, 0.21)]:
        with pytest.raises(SdkError) as error:
            assemble(robot_profile(limits=limits, reverse=reverse))
        assert code(error) == "DEFINITION_MISMATCH"
    no_reverse = checked(NAV, lambda p: p["limits"].update(max_reverse=0.0, reverse=False))
    with pytest.raises(SdkError) as error:
        assemble(robot_profile(reverse=0.1), nav=no_reverse)
    assert code(error) == "DEFINITION_MISMATCH"
    assert assemble(robot_profile(reverse=0.0), nav=no_reverse)["components"][0]["limits"]["mobile_base"][
        "reverse_speed_m_s"] == 0.0


def test_null_nav_limits_recorded_unverified():
    profile = robot_profile(limits=dict(linear_speed_m_s=0.9, angular_speed_rad_s=0.9), reverse=0.5,
                            nav=NAV_UNVERIFIED)
    d = assemble(profile, nav=checked(NAV_UNVERIFIED))
    assert d["backend_versions"]["nav_limits"] == "unverified"
    assert d["components"][0]["limits"] == {"mobile_base": dict(linear_speed_m_s=0.9, angular_speed_rad_s=0.9,
                                                                reverse_speed_m_s=0.5)}
    assert d["static_limits"] == dict(linear_speed_m_s=0.9, angular_speed_rad_s=0.9)
    assert "nav_limits" not in assemble(robot_profile())["backend_versions"]


def test_instance_change_invalidates_provider_and_blocks_new_claims(store, clock):
    from robot_gateway.providers.nav import NavProvider

    async def run():
        rpc = Rpc(clock, store)
        with pytest.raises(SdkError) as error:
            await NavProvider.connect(robot_profile(), clock=clock, rpc=rpc)
        assert code(error) == "BACKEND_IDENTITY", "a components profile needs the api_capabilities block"
        rpc.description["api_capabilities"] = dict(copy.deepcopy(NAV["payload"]), config_sha256="0" * 64)
        with pytest.raises(SdkError) as error:
            await NavProvider.connect(robot_profile(), clock=clock, rpc=rpc)
        assert code(error) == "BACKEND_IDENTITY"

        c, rpc, arms = await build(store, clock, robot_profile())
        base = c.providers[("r1", "base")]
        assert base.capabilities.instance_id == NAV["payload"]["instance_id"]
        c.require_available("r1")
        await base.health(PULSE)
        c.require_available("r1")
        rpc.description["api_capabilities"]["instance_id"] = str(uuid.uuid4())
        with pytest.raises(SdkError) as error:
            await base.health(PULSE)
        assert code(error) == "BACKEND_IDENTITY"
        assert base.invalid
        with pytest.raises(SdkError) as error:
            c.require_available("r1")
        assert code(error) == "ROBOT_UNAVAILABLE"
        rpc.description["api_capabilities"]["instance_id"] = NAV["payload"]["instance_id"]
        with pytest.raises(SdkError):
            await base.health(PULSE)
        assert base.invalid, "no hot rebind: a restart is required"

        c, rpc, arms = await build(store, clock, robot_profile())
        c.require_available("r1")
        arms[0].invalid = True
        with pytest.raises(SdkError) as error:
            c.require_available("r1")
        assert code(error) == "ROBOT_UNAVAILABLE"
    asyncio.run(run())


def test_backend_versions_carry_api_and_digest_per_component():
    d = assemble(robot_profile())
    versions = d["backend_versions"]
    assert versions["nav_api"] == "nav-exec/2"
    assert (versions["nav_api_version"], versions["nav_config_sha256"]) == ("1.5", NAV["pin"]["digest"])
    assert (versions["arm_api_version"], versions["arm_description_sha256"]) == ("1.0", ARM["pin"]["digest"])
    assert [(c["api"], c["config_digest"]) for c in d["components"]] == [
        (dict(name="nav_api", version="1.5"), NAV["pin"]["digest"]),
        (dict(name="arm_api", version="1.0"), ARM["pin"]["digest"]),
        (dict(name="arm_api", version="1.0"), ARM["pin"]["digest"])]
    newer = checked(NAV, lambda p: p.update(version="1.7"))
    assert assemble(robot_profile(), nav=newer)["backend_versions"]["nav_api_version"] == "1.7"
    assert _native.validate_model("DeviceDefinitionV2", d) == d
    from robot_gateway.execution.robot_profile import RobotProfile, assemble_definition
    import dataclasses
    other = dataclasses.replace(checked(ARM), digest="1" * 64)
    with pytest.raises(SdkError) as error:
        assemble_definition(RobotProfile.parse(robot_profile()), {"base": checked(NAV), "arm": other,
                                                                   "gripper": other})
    assert code(error) == "BACKEND_IDENTITY", "assembly re-checks each component's pin"


def test_operations_name_their_resources_and_v1_sees_only_base_operations():
    from robot_gateway.execution.versions import v1_definition_view
    d = assemble(robot_profile())
    assert [(op["name"], op["resources"], op["required_permissions"]) for op in d["operations"]] == [
        ("move_to", ["base"], ["execution.move_to"]),
        ("arm_move", ["arm"], ["execution.arm.move"]),
        ("gripper", ["gripper"], ["execution.gripper.move"]),
        ("read_state", ["base", "arm", "gripper"], ["execution.read"]),
        ("stop", ["base", "arm", "gripper"], ["execution.stop"])]
    assert [op["name"] for op in v1_definition_view(d)["operations"]] == ["move_to", "read_state", "stop"]


def test_base_only_profiles_need_no_capabilities_block(store, clock):
    from robot_gateway.providers.nav import NavProvider

    async def run():
        plain = await NavProvider.connect(profile_v2(), clock=clock, rpc=Rpc(clock, store))
        assert plain.capabilities is None
        rpc = Rpc(clock, store)
        rpc.description["api_capabilities"] = copy.deepcopy(NAV["payload"])
        ignored = await NavProvider.connect(profile_v2(), clock=clock, rpc=rpc)
        assert ignored.capabilities is None, "api_capabilities is not an authority input for base-only profiles"
        assert ignored.definition == plain.definition
        assert plain.definition["backend_versions"]["schema"] == "robot-exec/1"
        assert "nav_api_version" not in plain.definition["backend_versions"]
        from robot_gateway.app import build_nav_execution
        c = await build_nav_execution([profile_v2()], store=store, clock=clock, policy=Policy([]), settings=SETTINGS,
                                      rpc_factory=lambda p: Rpc(clock, store))
        assert c.schema("r1") == "robot-exec/1" and c.definitions_v2 == {}
        assert c.definitions["r1"] == plain.definition
        c.require_available("r1")
    asyncio.run(run())


def load_nav_command():
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location(
        "nav_command_under_test", NAV_ROOT / "modules/interface/nav_command/nav_command.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.skipif(NAV_ROOT is None or not (NAV_ROOT / "modules/interface/nav_command/nav_command.py").exists(),
                    reason="needs a nav_api 1.5 Dora Nav checkout (NAV_API_1_5_ROOT)")
def test_pin_tool_matches_runtime_digest(tmp_path):
    from robot_gateway.providers.capabilities import CapabilityPin, check_capabilities
    config = tmp_path / "caps.json"
    config.write_text(json.dumps({"limits": {"max_linear": 0.3, "max_angular": 0.1472072816879318,
                                             "max_reverse": 0.2}}))
    before = subprocess.run(["git", "-C", str(NAV_ROOT), "status", "--porcelain", "--ignored"],
                            capture_output=True, text=True, check=True).stdout

    def tool(*args):
        out = subprocess.run([sys.executable, str(TOOL), "--nav-root", str(NAV_ROOT), *args],
                             capture_output=True, text=True, check=True).stdout
        return json.loads(out)
    nc = load_nav_command()
    managed = tool("--robot", "p4b-hunter", "--execution-mode", "--operator-resets",
                   "--capabilities-config", str(config))
    runtime = nc.observed_capabilities(nc.build_capabilities(
        "p4b-hunter", uuid.uuid4(), operator_port=31001, app_port=None,
        config=nc.load_capabilities_config(str(config)), execution_mode=True, operator_resets=True), None)
    assert managed == dict(api="nav_api", min_version=[1, 5], digest=runtime["config_sha256"],
                           component_robot="p4b-hunter")
    assert managed["digest"] == NAV["pin"]["digest"]
    check_capabilities(runtime, CapabilityPin("nav_api", tuple(managed["min_version"]), managed["digest"],
                                              managed["component_robot"]))
    open_app = tool("--app-port")
    runtime = nc.build_capabilities(None, uuid.uuid4(), operator_port=31002, app_port=31003)
    assert open_app["digest"] == runtime["config_sha256"] and open_app["component_robot"] is None
    assert open_app["digest"] != tool()["digest"], "turning the app port off changes the digest"
    after = subprocess.run(["git", "-C", str(NAV_ROOT), "status", "--porcelain", "--ignored"],
                           capture_output=True, text=True, check=True).stdout
    assert after == before, "the tool leaves the Nav checkout untouched"


def test_gripper_limits_from_arm_api_1_0_end_effector_and_tolerances():
    arm = checked(ARM, lambda p: p["tolerances"].update(ee_timeout_s=4.5))
    d = assemble(robot_profile(), arm=arm)
    gripper = [c for c in d["components"] if c["resource"] == "gripper"]
    assert gripper == [dict(resource="gripper", kind="gripper", api=dict(name="arm_api", version="1.0"),
                            config_digest=ARM["pin"]["digest"], frames=["arm_base"],
                            limits={"gripper": dict(kind="gripper",
                                                    position=dict(min=0.0, max=1.0, open=1.0, closed=0.0),
                                                    effort=dict(min=0.0, max=1.0), command_timeout_s=4.5)})]
    arm_limits = d["components"][1]["limits"]["arm"]
    assert arm_limits["named_poses"] == ["home", "ready", "safe"]
    assert arm_limits["motion_timeout_s"] == 30.0 and arm_limits["max_relative_step_m"] == 0.1
    bare = assemble(robot_profile(gripper=False), arm=checked(ARM, no_gripper))
    assert [c["resource"] for c in bare["components"]] == ["base", "arm"]
    assert "gripper" not in [op["name"] for op in bare["operations"]]
    for profile, capabilities in [(robot_profile(gripper=True), checked(ARM, no_gripper)),
                                  (robot_profile(gripper=False), checked(ARM))]:
        with pytest.raises(SdkError) as error:
            assemble(profile, arm=capabilities)
        assert code(error) == "DEFINITION_MISMATCH"


def test_arm_stop_evidence_policy_is_optional_exact_and_bounded():
    """Arm stop thresholds are the user's safety values: read from the profile, never defaulted (plan, Global
    Constraints). A robot without them parses, and its arm rearm is refused later (EVIDENCE_POLICY_MISSING)."""
    from robot_gateway.execution.robot_profile import RobotProfile
    assert RobotProfile.parse(robot_profile()).components[1].stop_evidence is None
    policy = dict(simulated=True, stillness_rad=0.01, window_ns=10_000_000, max_gap_ns=10_000_000,
                  max_age_ns=150_000_000)
    p = robot_profile()
    p["components"][1]["stop_evidence"] = dict(policy)
    arm, gripper = RobotProfile.parse(p).components[1:]
    assert arm.stop_evidence == policy and gripper.stop_evidence == policy, "the gripper rides the arm's policy"
    for change in (dict(stillness_rad=-0.01), dict(stillness_rad=float("nan")), dict(window_ns=0),
                   dict(max_gap_ns=1.5), dict(simulated="yes"), dict(extra=1), dict(max_age_ns=0),
                   dict(max_age_ns=-1), dict(max_age_ns=1.5), dict(max_age_ns=True), dict(max_age_ns=2**64)):
        p = robot_profile()
        p["components"][1]["stop_evidence"] = dict(policy, **change)
        with pytest.raises(ValueError, match="stop_evidence"):
            RobotProfile.parse(p)
    for required in ("window_ns", "max_age_ns"):   # the arm's own evidence age: never the base's, never defaulted
        p = robot_profile()
        p["components"][1]["stop_evidence"] = {k: v for k, v in policy.items() if k != required}
        with pytest.raises(ValueError, match="stop_evidence"):
            RobotProfile.parse(p)
    p = robot_profile()
    p["components"][2]["stop_evidence"] = dict(policy)
    with pytest.raises(ValueError, match="gripper"):
        RobotProfile.parse(p)
