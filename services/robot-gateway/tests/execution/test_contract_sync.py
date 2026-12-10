"""Cross-machine contract copies (design §4.4, Task 9): what the SDK copied is what its owner published.

The SHA-256 values and heads live in packages/arp-sdk/contracts/SYNC.md, parsed here; nothing is fetched."""
import hashlib
import json
import re
from pathlib import Path

import pytest
from open_robot_sdk.errors import SdkError

ROOT = Path(__file__).resolve().parents[4]
SYNC = ROOT / "packages/arp-sdk/contracts/SYNC.md"
PROVIDERS = ROOT / "services/robot-gateway/robot_gateway/providers"
CAPABILITIES = ROOT / "packages/arp-sdk/contracts/capabilities/vectors.json"
ROW = re.compile(r"^\|\s*`(?P<path>[^`]+)`\s*\|(?P<source>[^|]+)\|\s*`(?P<sha>[0-9a-f]{64})`\s*\|\s*$")


def pinned() -> dict:
    """SYNC.md's copied-file table: SDK path -> SHA-256."""
    rows = {}
    for line in SYNC.read_text(encoding="utf-8").splitlines():
        match = ROW.match(line)
        if match:
            assert match["path"] not in rows, f"{match['path']} pinned twice"
            rows[match["path"]] = match["sha"]
    return rows


def sync_value(name: str) -> str:
    """A `name: value` line of SYNC.md's pinned heads."""
    (value,) = re.findall(rf"^- {re.escape(name)}: `([^`]+)`", SYNC.read_text(encoding="utf-8"), re.M)
    return value


def test_arm_exec_schema_sha256_pinned():
    rows = pinned()
    for required in ("services/robot-gateway/robot_gateway/providers/arm_exec_v2.schema.json",
                     "services/robot-gateway/tests/fixtures/arm_execution/arm_exec_v2.json",
                     "services/robot-gateway/robot_gateway/providers/execution_v2.schema.json",
                     "services/robot-gateway/tests/fixtures/nav_execution/execution_v2.json"):
        assert required in rows, f"SYNC.md pins no {required}"
    assert rows["services/robot-gateway/robot_gateway/providers/arm_exec_v2.schema.json"] == (
        "f4472ef2e929eef6fa03817a495b8206632954008c69f77bcd278028e5a32446")
    assert rows["services/robot-gateway/tests/fixtures/arm_execution/arm_exec_v2.json"] == (
        "1f80980b56d4d9649f10b3868fe9cd15c7b0f7d375d980a719b8ea3098e15f8d")
    for path, sha in rows.items():
        data = (ROOT / path).read_bytes()
        assert hashlib.sha256(data).hexdigest() == sha, path
        sidecar = ROOT / (path + ".sha256")
        if sidecar.exists():                  # the owner's sha256sum-format file travels with the copy
            assert sidecar.read_text(encoding="utf-8").split()[0] == sha, sidecar


def test_arm_exec_fingerprint_recomputed_from_schema():
    """dora-moveit versions.yaml arm_exec 2.0: 16 hex digits of SHA-256 over the schema's sorted field paths."""
    from robot_gateway.providers.arm_execution_wire import SCHEMA, field_paths
    assert sync_value("arm_exec version") == "2.0"
    joined = "\n".join(sorted(field_paths(SCHEMA)))
    assert hashlib.sha256(joined.encode()).hexdigest()[:16] == sync_value("arm_exec fingerprint") == "e26df3702934be77"


def _canonical(value) -> bytes:
    """Spec §1.1: sorted keys, ","/":" separators, UTF-8 with non-ASCII kept, floats as floats."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def test_capabilities_vectors_digests_recomputed_from_inputs():
    vectors = json.loads(CAPABILITIES.read_text(encoding="utf-8"))["valid"]
    seen = set()
    for vector in vectors:
        payload, api = vector["payload"], vector["payload"]["api"]
        seen.add(api)
        if api == "nav_api":           # nav_command.config_sha256: the HASHED fields of the payload itself
            hashed = {k: payload[k] for k in ("robot", "resources", "commands", "limits", "frames", "units")}
            digest, field = hashlib.sha256(_canonical(hashed)).hexdigest(), "config_sha256"
        else:                          # arm_api description_sha256: {description, config}
            description = vector["description"]
            (chain,) = [c for c in payload["chains"] if c["commandable"]]
            (described,) = [c for c in description["chains"] if c["name"] == chain["name"]]
            assert description["robot"] == payload["robot"] and described["joints"] == chain["joints"]
            assert sorted(described["named_poses"]) == sorted(chain["named_poses"])
            config = {k: payload[k] for k in ("end_effector", "limits", "tolerances")}
            digest = hashlib.sha256(_canonical({"description": description, "config": config})).hexdigest()
            field = "description_sha256"
        assert digest == payload[field] == vector["pin"]["digest"], vector["name"]
    assert seen == {"nav_api", "arm_api"}


def _arm_error_enums() -> dict:
    from robot_gateway.providers.arm_execution_wire import SCHEMA
    enums = {"codes": set(), "refused": set(), "backend_unconfirmed": set()}
    for variant in SCHEMA["ArmError"]["one_of"]:
        codes = variant["fields"]["code"]["enum"]
        detail = variant["fields"].get("detail", {}).get("enum")
        if codes == ["REFUSED"]:
            enums["refused"] |= set(detail)
        elif codes == ["BACKEND_UNCONFIRMED"]:
            enums["backend_unconfirmed"] |= set(detail)
        else:
            enums["codes"] |= set(codes)
    return enums


def test_error_table_matches_provider_mapping():
    """§4.3 as data: every arm-exec/2 code and detail the pinned schema allows has exactly one SdkError code, and the
    provider maps each through the table."""
    from robot_gateway.providers.arm_execution import arm_error, definite_refusal
    table = json.loads((PROVIDERS / "arm_errors.json").read_text(encoding="utf-8"))
    enums = _arm_error_enums()
    for group in ("codes", "refused", "backend_unconfirmed"):
        assert set(table[group]) == enums[group], group
        assert all(re.fullmatch(r"[A-Z][A-Z_]*", v) for v in table[group].values()), group
    assert set(table["definite_refusals"]) <= enums["codes"] | {"REFUSED"}
    for code, mapped in table["codes"].items():
        error = dict(code=code)
        if code == "FENCE_SUPERSEDED":
            error["superseded"] = dict(current_fence_seq="1")
        assert arm_error(error).code == mapped
    for group, wire in (("refused", "REFUSED"), ("backend_unconfirmed", "BACKEND_UNCONFIRMED")):
        for detail, mapped in table[group].items():
            error = arm_error(dict(code=wire, detail=detail))
            assert isinstance(error, SdkError) and error.code == mapped and detail in str(error)
    assert not definite_refusal(arm_error(dict(code="REFUSED", detail="DUPLICATE_MOTION_ID")))
    assert definite_refusal(arm_error(dict(code="REFUSED", detail="LATCHED")))
    assert not definite_refusal(arm_error(dict(code="BACKEND_UNCONFIRMED", detail="UNSTAMPED")))
    # §4.3's names, shared with nav-exec/2 and from arm_api, all appear.
    for name in ("FENCE_SUPERSEDED", "STOP_PENDING", "BACKEND_IDENTITY", "GATE_UNKNOWN", "ESTOP_ACTIVE", "BUSY",
                 "NOT_ACTIVE", "NOT_FOUND"):
        assert name in table["codes"]
    for detail in ("unknown_name", "limits", "step_too_long", "bad_params", "no_end_effector", "multi_chain",
                   "DUPLICATE_MOTION_ID"):
        assert detail in table["refused"]


@pytest.mark.parametrize("name", ["dora-moveit arm-exec/2", "dora-moveit arm_controller_contract 1.2", "dora-moveit arm_api 1.0",
                                  "dora-nav nav_api 1.5"])
def test_sync_records_the_compared_heads(name):
    assert re.fullmatch(r"[0-9a-f]{7,40}", sync_value(name))
