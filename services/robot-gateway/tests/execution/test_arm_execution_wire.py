"""The gateway's own arm-exec/2 validator against the vectors dora-moveit pinned (ARM_EXEC.md, schema wins)."""
import json
from pathlib import Path

import pytest

from robot_gateway.providers import arm_execution_wire as wire

VECTORS = json.loads((Path(__file__).parent.parent / "fixtures" / "arm_execution" / "arm_exec_v2.json").read_text())


@pytest.mark.parametrize("vector", VECTORS, ids=[v["name"] for v in VECTORS])
def test_every_pinned_vector_decides_as_declared(vector):
    if vector["valid"]:
        message = wire.parse_message(vector["kind"], vector["raw"])
        assert message.wire.decode() == vector["canonical"]
        assert wire.encode_message(vector["kind"], message.value) == vector["canonical"].encode()
    else:
        with pytest.raises(ValueError):
            wire.parse_message(vector["kind"], vector["raw"])


def test_the_vectors_cover_every_definition_and_both_outcomes():
    kinds = {v["kind"] for v in VECTORS}
    assert kinds == set(wire.SCHEMA)
    assert {True, False} == {v["valid"] for v in VECTORS}


@pytest.mark.parametrize("raw", [
    b'{"a":1,"a":2}',                       # duplicate key
    b'{"a":NaN}', b'{"a":Infinity}', b'{"a":1e400}',
    b'{"a":' + b"9" * 400 + b"}",            # integer beyond float range
    b'"\\ud800"',                           # lone surrogate
    b"\xff",                                # malformed UTF-8
    b"[" * 65 + b"]" * 65,                  # nesting deeper than 64
    b" " * 65508,                           # above one datagram
])
def test_strict_json_refuses_what_arm_exec_refuses(raw):
    with pytest.raises(ValueError):
        wire.strict_loads(raw)


def test_strict_json_takes_nesting_of_exactly_64():
    assert wire.strict_loads(b"[" * 64 + b"]" * 64) is not None


def test_map_keys_are_free_text_and_one_of_needs_exactly_one_match():
    # Joint names are free text (ARM_EXEC.md `state`), unlike nav-exec/2's id-keyed maps.
    plan = dict(duration_s=1.0, points=3, max_joint_change_rad=0.1, final_joints={"shoulder pan/1": 0.5})
    assert wire.parse_message("Plan", json.dumps(plan)).value == plan
    wire.SCHEMA["Twice"] = {"one_of": [{"type": "u32"}, {"type": "number"}]}
    try:
        with pytest.raises(ValueError):
            wire.parse_message("Twice", "3")         # both alternatives match
        assert wire.parse_message("Twice", "3.5").value == 3.5
    finally:
        del wire.SCHEMA["Twice"]


def test_uint64_is_canonical_decimal():
    assert wire.uint64("18446744073709551615") == 2**64 - 1
    for bad in ("01", "-1", "18446744073709551616", 1, "1 "):
        with pytest.raises(ValueError):
            wire.uint64(bad)
