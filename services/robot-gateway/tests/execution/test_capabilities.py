"""The shared capabilities contract (spec §1): structure, pinning and fail-closed codes."""
import copy
import json
from pathlib import Path

import jsonschema
import pytest

from robot_gateway.providers.capabilities import (DIGEST_FIELD, CapabilityError, CapabilityPin,
                                                  CheckedCapabilities, check_capabilities)

CONTRACT = Path(__file__).resolve().parents[4] / "packages/arp-sdk/contracts/capabilities"
VECTORS = json.loads((CONTRACT / "vectors.json").read_text())
SCHEMA = json.loads((CONTRACT / "schema.json").read_text())


def valid(name):
    (vector,) = [v for v in VECTORS["valid"] if v["name"] == name]
    return copy.deepcopy(vector["payload"]), pin_of(vector["pin"])


def pin_of(raw, **change):
    return CapabilityPin(**dict(dict(raw, min_version=tuple(raw["min_version"])), **change))


NAV = "nav_api_1_5_managed_with_limits"
NAV_NULL = "nav_api_1_5_managed_without_limits_config"
ARM = "arm_api_1_0_reference_arm_with_gripper"
ARM_MANAGED = "arm_api_1_0_managed_reference_arm_with_gripper"


def code_of(payload, pin):
    with pytest.raises(CapabilityError) as caught:
        check_capabilities(payload, pin)
    return caught.value.code


def test_vectors_validate():
    jsonschema.Draft202012Validator.check_schema(SCHEMA)
    validator = jsonschema.Draft202012Validator(SCHEMA)
    assert [v["name"] for v in VECTORS["valid"]] == [NAV, NAV_NULL, ARM, ARM_MANAGED]
    for vector in VECTORS["valid"]:
        validator.validate(vector["payload"])
        checked = check_capabilities(vector["payload"], pin_of(vector["pin"]))
        assert isinstance(checked, CheckedCapabilities)
        assert checked.api == vector["payload"]["api"]
        assert checked.version == tuple(int(x) for x in vector["payload"]["version"].split("."))
        assert checked.instance_id == vector["payload"]["instance_id"]
        assert checked.digest == vector["payload"][DIGEST_FIELD[checked.api]] == vector["pin"]["digest"]
        assert list(checked.resources) == vector["expect"]["resources"]
        for key, value in vector["expect"].get("limits", {}).items():
            assert checked.limits[key] == value
        assert checked.raw == vector["payload"]
    assert {v["code"] for v in VECTORS["invalid"]} == {"BACKEND_IDENTITY", "BACKEND_VERSION"}
    for vector in VECTORS["invalid"]:
        assert code_of(vector["payload"], pin_of(vector["pin"])) == vector["code"], vector["name"]


def test_digest_field_per_api():
    assert DIGEST_FIELD == {"nav_api": "config_sha256", "arm_api": "description_sha256"}


def test_digest_mismatch_is_backend_identity():
    for name in (NAV, ARM):
        payload, pin = valid(name)
        assert code_of(payload, pin_of(dict(pin.__dict__, min_version=list(pin.min_version)),
                                       digest="f" * 64)) == "BACKEND_IDENTITY"


def test_digest_is_compared_to_the_pin_and_never_recomputed():
    payload, pin = valid(NAV)
    payload["commands"]["status"]["params"] = {"note": "a hashed field changed without a new digest"}
    assert check_capabilities(payload, pin).digest == pin.digest


def test_newer_minor_and_unknown_fields_are_accepted():
    payload, pin = valid(NAV)
    payload["version"] = "1.7"
    payload["future_field"] = {"anything": [1, 2]}
    payload["units"]["torque"] = "N*m"
    checked = check_capabilities(payload, pin)
    assert checked.version == (1, 7)
    assert checked.raw["future_field"] == {"anything": [1, 2]}


def test_lower_minor_is_refused():
    payload, pin = valid(NAV)
    payload["version"] = "1.4"
    assert code_of(payload, pin) == "BACKEND_VERSION"
    payload["version"] = "2.5"
    assert code_of(payload, pin) == "BACKEND_VERSION"
    payload["version"] = "1.05"
    assert code_of(payload, pin) == "BACKEND_VERSION"


def test_null_nav_limits_are_unverified_not_zero():
    payload, pin = valid(NAV_NULL)
    checked = check_capabilities(payload, pin)
    assert checked.limits == {"verified": False}
    with_limits, pin = valid(NAV)
    assert check_capabilities(with_limits, pin).limits == dict(
        verified=True, max_linear=0.3, max_angular=0.1472072816879318, max_reverse=0.2, reverse=True)


def test_nav_limits_must_be_finite_non_negative_and_reverse_consistent():
    for change in (dict(max_linear=-0.1), dict(max_angular=float("inf")), dict(max_linear=True),
                   dict(reverse=False), dict(reverse=None)):
        payload, pin = valid(NAV)
        payload["limits"].update(change)
        assert code_of(payload, pin) == "BACKEND_IDENTITY", change


def test_component_robot_name_must_match_pin():
    payload, pin = valid(ARM)
    assert code_of(payload, pin_of(dict(pin.__dict__, min_version=list(pin.min_version)),
                                   component_robot="other_arm")) == "BACKEND_IDENTITY"
    payload["robot"] = None
    assert code_of(payload, pin) == "BACKEND_IDENTITY"
    nav, nav_pin = valid(NAV)
    nav["robot"] = None
    assert check_capabilities(nav, pin_of(dict(nav_pin.__dict__, min_version=list(nav_pin.min_version)),
                                          component_robot=None)).raw["robot"] is None


def test_arm_limits_carry_the_commandable_chain_and_gripper():
    payload, pin = valid(ARM)
    limits = check_capabilities(payload, pin).limits
    assert limits["verified"] is True
    assert (limits["max_relative_step_m"], limits["workspace"], limits["motion_timeout_s"]) == (0.1, None, 30.0)
    assert [j["name"] for j in limits["joints"]] == ["j1", "j2", "j3", "j4"]
    assert limits["joints"][0] == {"name": "j1", "lower": -2.8, "upper": 2.8, "velocity": 2.0}
    assert limits["named_poses"] == ["home", "ready", "safe"]
    assert limits["gripper"] == {"kind": "gripper", "command_timeout_s": 5.0}


def test_arm_resources_follow_end_effector():
    payload, pin = valid(ARM)
    payload["end_effector"] = None
    assert code_of(payload, pin) == "BACKEND_IDENTITY"
    payload["resources"] = ["arm"]
    assert check_capabilities(payload, pin).limits["gripper"] is None
    payload, pin = valid(ARM)
    payload["end_effector"] = {"kind": "suction"}
    assert code_of(payload, pin) == "BACKEND_IDENTITY"
    payload, pin = valid(ARM)
    del payload["tolerances"]["ee_timeout_s"]
    assert code_of(payload, pin) == "BACKEND_IDENTITY"


def test_arm_chains_and_joints_are_checked():
    for change in (lambda p: p["chains"][0].update(commandable=False),
                   lambda p: p["chains"].append(dict(p["chains"][0], name="second")),
                   lambda p: p["chains"][0]["joints"][0].update(lower=3.0),
                   lambda p: p["chains"][0]["joints"][0].update(velocity=0.0),
                   lambda p: p["chains"][0]["joints"].append(dict(p["chains"][0]["joints"][0])),
                   lambda p: p["limits"].update(workspace={"min": [0, 0, 1], "max": [1, 1, 0]}),
                   lambda p: p["limits"].update(motion_timeout_s=0.0)):
        payload, pin = valid(ARM)
        change(payload)
        assert code_of(payload, pin) == "BACKEND_IDENTITY"


def test_structural_errors_are_backend_identity_never_exceptions():
    payload, pin = valid(NAV)
    for broken in (None, [], "capabilities", dict(payload, resources="base"), dict(payload, frames=[]),
                   dict(payload, frames=["map", "map"]), dict(payload, commands=[]),
                   dict(payload, units={"position": "m"}), dict(payload, api=None)):
        assert code_of(broken, pin) == "BACKEND_IDENTITY"
