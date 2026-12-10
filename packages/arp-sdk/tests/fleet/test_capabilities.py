"""Unit tests for :class:`arp_sdk.fleet.Capabilities`.

Asserts the typed view over a §10 capabilities advert:
  * well-formed adverts parse cleanly;
  * missing required fields raise ``ValueError``;
  * verb lookup helpers behave as documented;
  * ``.raw`` preserves the full input.
"""

from __future__ import annotations

import pytest

from arp_sdk.fleet import Capabilities


def _good_advert() -> dict:
    return {
        "envelope_version": "1.0",
        "spec_version": "1.0.0",
        "robot_id": "demo-navi-001",
        "vendor": "demo",
        "model": "navi",
        "node_version": "0.7.0",
        "sdk_version": "0.7.0",
        "commands": [
            {"verb": "robot.heartbeat"},
            {"verb": "robot.estop"},
            {"verb": "vendor.demo.navi.motion.set_velocity",
             "params": {"vx": "float"}},
        ],
        "streams": [
            {"name": "robot.state", "schema": "...", "rate_hz": 10},
        ],
        "safety": {"max_velocity_vx": 1.5},
    }


def test_from_advert_parses_required_fields() -> None:
    caps = Capabilities.from_advert(_good_advert())
    assert caps.robot_id == "demo-navi-001"
    assert caps.vendor == "demo"
    assert caps.model == "navi"
    assert caps.node_version == "0.7.0"
    assert caps.sdk_version == "0.7.0"


def test_from_advert_preserves_collections() -> None:
    caps = Capabilities.from_advert(_good_advert())
    assert len(caps.commands) == 3
    assert caps.commands[0] == {"verb": "robot.heartbeat"}
    assert caps.streams == [
        {"name": "robot.state", "schema": "...", "rate_hz": 10}
    ]
    assert caps.safety == {"max_velocity_vx": 1.5}


def test_from_advert_raw_contains_full_dict() -> None:
    advert = _good_advert()
    caps = Capabilities.from_advert(advert)
    assert caps.raw == advert
    # Ensure raw is a copy: mutating raw should NOT mutate the input.
    caps.raw["robot_id"] = "tampered"
    assert advert["robot_id"] == "demo-navi-001"


def test_verb_names_returns_expected_set() -> None:
    caps = Capabilities.from_advert(_good_advert())
    assert caps.verb_names() == {
        "robot.heartbeat",
        "robot.estop",
        "vendor.demo.navi.motion.set_velocity",
    }


def test_has_verb_true_and_false() -> None:
    caps = Capabilities.from_advert(_good_advert())
    assert caps.has_verb("robot.heartbeat") is True
    assert caps.has_verb("vendor.demo.navi.motion.set_velocity") is True
    assert caps.has_verb("not.a.real.verb") is False


@pytest.mark.parametrize(
    "missing_field",
    ["robot_id", "vendor", "model", "node_version"],
)
def test_from_advert_missing_required_field_raises(missing_field: str) -> None:
    advert = _good_advert()
    del advert[missing_field]
    with pytest.raises(ValueError, match=missing_field):
        Capabilities.from_advert(advert)


def test_from_advert_empty_required_field_raises() -> None:
    """Empty-string required fields are treated as missing -- §10
    mandates these to be non-empty identifiers."""
    advert = _good_advert()
    advert["robot_id"] = ""
    with pytest.raises(ValueError, match="robot_id"):
        Capabilities.from_advert(advert)


def test_from_advert_tolerant_of_missing_optional_fields() -> None:
    advert = _good_advert()
    del advert["sdk_version"]
    del advert["safety"]
    del advert["streams"]
    del advert["commands"]
    caps = Capabilities.from_advert(advert)
    assert caps.sdk_version is None
    assert caps.safety == {}
    assert caps.streams == []
    assert caps.commands == []
    assert caps.verb_names() == set()


def test_verb_names_skips_malformed_command_entries() -> None:
    """Defensive: commands lists with non-dict entries or entries
    missing ``verb`` should be silently skipped, not raise."""
    advert = _good_advert()
    advert["commands"] = [
        {"verb": "robot.heartbeat"},
        {"no_verb_field": "x"},
        "string-instead-of-dict",
    ]
    caps = Capabilities.from_advert(advert)
    assert caps.verb_names() == {"robot.heartbeat"}
