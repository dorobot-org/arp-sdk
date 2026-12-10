"""The gateway reaches the robot-exec/2 models through the same native validator as v1."""
import json
from pathlib import Path

import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError

VECTORS = json.loads((Path(__file__).resolve().parents[4]
                      / "packages/arp-sdk/contracts/execution-v2/vectors.json").read_text())["models"]


def named(name):
    (vector,) = [v for v in VECTORS if v["name"] == name]
    return vector


def test_native_exports_the_v2_schemas_the_contract_directory_holds():
    """Python tools (the MCP adapter) read robot-exec/2 schemas from the binding, as they read v1's."""
    exported = json.loads(_native.contract_schemas_v2())
    on_disk = json.loads((Path(__file__).resolve().parents[4]
                          / "packages/arp-sdk/contracts/execution-v2/schema.json").read_text())
    assert exported == on_disk
    assert {"request", "reply", "definition", "state", "event", "motion", "stop_scope"} <= set(exported)
    assert json.loads(_native.contract_schemas()) != exported          # v1 is unchanged and separate
    assert _native.schema_version == "robot-exec/1"                    # frozen marker kept for v1 callers
    assert tuple(_native.schema_versions) == ("robot-exec/1", "robot-exec/2")


def test_native_validates_v2_models():
    definition = named("definition_base_arm_gripper")["value"]
    decoded = _native.decode_model("DeviceDefinitionV2", json.dumps(definition))
    assert _native.validate_model("DeviceDefinitionV2", decoded) == decoded
    assert json.loads(_native.encode_model("DeviceDefinitionV2", decoded)) == definition
    with pytest.raises(SdkError):
        _native.decode_model("DeviceDefinitionV2", json.dumps(named("definition_gripper_without_arm")["value"]))
    with pytest.raises(SdkError):
        _native.decode_model("DeviceDefinition", json.dumps(definition))
    for vector in VECTORS:
        wire = json.dumps(vector["value"])
        if vector["valid"]:
            value = _native.decode_model(vector["kind"], wire)
            assert _native.validate_model(vector["kind"], value) == value, vector["name"]
            if vector["name"] != "gripper_limits_empty":   # its canonical form spells out the nulls
                assert json.loads(_native.encode_model(vector["kind"], value)) == vector["value"], vector["name"]
        else:
            with pytest.raises(SdkError):
                _native.decode_model(vector["kind"], wire)


def test_v2_counters_are_python_integers():
    evidence = _native.decode_model("StopEvidenceV2", json.dumps(named("stop_evidence_arm")["value"]))
    assert (evidence["first_seq"], evidence["last_seq"], evidence["samples"], evidence["max_gap_ns"]) == (
        40, 44, 5, 50_000_000)
    assert evidence["control_epoch"] == 3
    motion = _native.decode_model("Motion", json.dumps(named("motion_arm_named")["value"]))
    assert motion["budget_ns"] == 30_000_000_000
    assert _native.validate_model("StopEvidenceV2", evidence) == evidence


WIRE = json.loads((Path(__file__).resolve().parents[4]
                   / "packages/arp-sdk/contracts/execution-v2/vectors.json").read_text())["wire"]


def test_native_validates_v2_requests():
    for vector in WIRE:
        if vector["valid"]:
            request = _native.validate_request_v2(vector["wire"])
            assert request["schema"] == "robot-exec/2"
            assert _native.validate_model("RequestV2", request) == request, vector["name"]
        else:
            with pytest.raises(SdkError):
                _native.validate_request_v2(vector["wire"])
    (claim,) = [v for v in WIRE if v["name"] == "submit_motion_gripper_u64_max_epoch"]
    assert _native.validate_request_v2(claim["wire"])["operation"]["params"]["control_epoch"] == 2**64 - 1
    with pytest.raises(SdkError):
        _native.validate_request(next(v for v in WIRE if v["name"] == "describe")["wire"])
