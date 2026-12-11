"""The templates under examples/profiles/ load with the loaders a deployment uses, carry no credential, and fail
closed until their placeholders are replaced. Simulated arm throughout; no hardware, no network interface."""
import asyncio
import copy
import json
from pathlib import Path
import shutil
import sys

import pytest

ROOT = Path(__file__).resolve().parents[3]
EXAMPLES = ROOT / "examples" / "profiles"
sys.path.insert(0, str(ROOT / "services/robot-gateway/tests"))

MS = 1_000_000
ZERO = "0" * 64
TOKEN_ENVS = {"ARP_MCP_TOKEN", "ARP_ARM_TOKEN", "ARP_NAV_TOKEN"}
B601, TRACER, HUNTER, VENDOR_SIM, HOST = (
    "rebot-b601-rs.profile.json", "tracer-mini.profile.json", "hunter-se.profile.json",
    "vendor-spec-sim.profile.json", "host.example.json",
)
BASES = [(TRACER, "tracer-mini", "agilex_tracer_mini"), (HUNTER, "hunter-se", "agilex_hunter_se")]


def load(name: str) -> dict:
    return json.loads((EXAMPLES / name).read_text())


def walk(value, path=""):
    if isinstance(value, dict):
        for key, item in value.items():
            yield f"{path}.{key}", key, item
            yield from walk(item, f"{path}.{key}")
    elif isinstance(value, list):
        for i, item in enumerate(value):
            yield from walk(item, f"{path}[{i}]")


def test_the_examples_are_the_documented_set():
    assert sorted(p.name for p in EXAMPLES.glob("*.json")) == sorted([B601, TRACER, HUNTER, VENDOR_SIM, HOST])
    readme = (EXAMPLES / "README.md").read_text()
    for name in (B601, TRACER, HUNTER, VENDOR_SIM, HOST):
        assert f"`{name}`" in readme, name


def test_the_vendor_spec_sim_template_parses_cleanly():
    from robot_gateway.providers.vendor_spec import VendorSpecProfile
    raw = load(VENDOR_SIM)
    assert not [where for where, key, _ in walk(raw) if key in ("token", "password", "secret")]
    profile = VendorSpecProfile.parse(raw)
    assert profile.simulation is True
    assert profile.max_safety_tier == "safe_motion"


@pytest.mark.parametrize("name", [B601, TRACER, HUNTER, HOST])
def test_no_template_carries_a_credential_or_a_hardware_claim(name):
    raw = load(name)
    envs = [item for _, key, item in walk(raw) if key == "token_env"]
    assert envs and set(envs) <= TOKEN_ENVS, envs
    assert not [where for where, key, _ in walk(raw) if key in ("token", "password", "secret")]
    for where, key, item in walk(raw):
        if key == "simulation":
            assert item is True, where           # synthetic values: never a hardware profile
        if key == "host":
            assert item == "127.0.0.1", where    # robot-local loopback only


def test_the_b601_profile_is_an_arm_only_robot_exec_2_robot():
    from robot_gateway.execution.robot_profile import RobotProfile
    raw = load(B601)
    robot = RobotProfile.parse(raw)
    assert robot.robot_id == "rebot-b601-rs" and robot.simulation is True
    assert robot.versions["schema"] == "robot-exec/2" and not robot.has_base
    assert [(c.resource, c.provider) for c in robot.components] == [("arm", "arm-exec/2"), ("gripper", "arm-exec/2")]
    assert robot.policies == dict(arm_requires_still_base=False, gripper_during_arm=True)
    arm = robot.arm
    assert (arm.pin.api, arm.pin.min_version, arm.pin.digest, arm.pin.component_robot) == (
        "arm_api", (1, 0), ZERO, "b601_rs")
    assert arm.endpoint == dict(host="127.0.0.1", port=9990, timeout_s=1.0, token_env="ARP_ARM_TOKEN")
    assert arm.stop_evidence["simulated"] is True and arm.execution["simulated"] is True


@pytest.mark.parametrize("name,robot_id,component_robot", BASES)
def test_base_only_profiles_are_robot_exec_2_robots(name, robot_id, component_robot):
    from robot_gateway.execution.robot_profile import RobotProfile
    from robot_gateway.providers.nav import NavProfile
    raw = load(name)
    value = NavProfile.parse(raw).value
    assert value["robot_id"] == robot_id and value["resource"] == "base" and value["simulation"] is True
    assert (value["versions"]["schema"], value["versions"]["nav_api"]) == ("robot-exec/2", "nav-exec/2")
    assert value["endpoint"]["token_env"] == "ARP_NAV_TOKEN"
    assert value["execution"]["manifest_sha256"] == ZERO
    robot = RobotProfile.parse(raw)
    assert robot.robot_id == robot_id and robot.has_base and not robot.has_arm
    assert [(c.resource, c.provider) for c in robot.components] == [("base", "nav-exec/2")]
    base = robot.components[0]
    assert (base.pin.api, base.pin.min_version, base.pin.digest, base.pin.component_robot) == (
        "nav_api", (1, 5), ZERO, component_robot)
    without_components = copy.deepcopy(raw)
    del without_components["components"]
    with pytest.raises(ValueError, match="components"):
        NavProfile.parse(without_components)
    v1_legacy = copy.deepcopy(without_components)
    v1_legacy["versions"]["schema"] = "robot-exec/1"
    assert NavProfile.parse(v1_legacy).value["versions"]["schema"] == "robot-exec/1"


def host_dir(tmp_path) -> Path:
    for name in (B601, HOST):
        shutil.copy(EXAMPLES / name, tmp_path / name)
    (tmp_path / "state").mkdir()
    return tmp_path / HOST


def test_the_host_example_loads_and_serves_the_arm_only_on_loopback(tmp_path):
    from mcp_adapter.host import load_config
    config = load_config(host_dir(tmp_path))
    assert config.profiles == [load(B601)]
    assert config.store["path"] == tmp_path / "state/tasks.sqlite"
    assert config.mcp == dict(transport="http", host="127.0.0.1", port=8765, mount_path="/mcp", allow_rearm=False,
                              keepalive_idle_s=None)
    assert config.principals == [dict(subject="operator", token_env="ARP_MCP_TOKEN")]
    assert [g["robot_glob"] for g in config.grants] == ["rebot-b601-rs"]
    assert "recovery" not in config.settings, "an arm-only robot has no base recovery limits"


def _arm_factory(fakes):
    from execution.fake_arm_exec import FakeArmExec
    from execution.test_aggregation import ARM_MANAGED
    from robot_gateway.providers.arm_execution import ArmProvider

    async def factory(component, *, robot_id, clock, resources, simulated):
        fakes.append(FakeArmExec(clock, copy.deepcopy(ARM_MANAGED["payload"]), robot_id=robot_id))
        return await ArmProvider.connect(component, robot_id=robot_id, clock=clock, resources=resources,
                                         simulated=simulated, rpc=fakes[-1])
    return factory


def test_the_host_example_needs_its_token_from_the_environment(tmp_path):
    from mcp_adapter.host import build_host, load_config
    config = load_config(host_dir(tmp_path))
    with pytest.raises(ValueError, match="ARP_MCP_TOKEN"):
        asyncio.run(build_host(config, environ={}))


def test_the_host_example_fails_closed_until_the_pin_is_replaced(tmp_path):
    """The zero digest never matches a backend; with the backend's real pin the same config builds and serves."""
    from execution.test_aggregation import ARM
    from mcp_adapter.connection import ExecutionConnectionV2
    from mcp_adapter.host import build_host, load_config
    from open_robot_sdk.errors import SdkError
    from open_robot_sdk.testing import FakeClock

    path = host_dir(tmp_path)

    async def build(config):
        return await build_host(config, environ={"ARP_MCP_TOKEN": "tok"},
                                clock=FakeClock(boot_id="test-boot", now_ns=1_000 * MS),
                                arm_provider_factory=_arm_factory([]))

    with pytest.raises(SdkError) as refused:
        asyncio.run(build(load_config(path)))
    assert refused.value.code == "BACKEND_IDENTITY", refused.value

    profile = load(B601)
    profile["components"][0]["capabilities"] = copy.deepcopy(ARM["pin"])    # the simulated reference arm's pin
    (tmp_path / B601).write_text(json.dumps(profile))

    async def serve():
        host = await build(load_config(path))
        try:
            conn = ExecutionConnectionV2(host.rpc, token="tok")
            described = await conn.call("robot_v2_describe", dict(robot_id="rebot-b601-rs", params={}))
            assert not described.isError, described
            definition = described.structuredContent
            definition = definition.get("value", definition)
            assert [c["resource"] for c in definition["components"]] == ["arm", "gripper"]
            assert definition["static_limits"] == dict(linear_speed_m_s=0.0, angular_speed_rad_s=0.0)
        finally:
            await host.close()
    asyncio.run(serve())
