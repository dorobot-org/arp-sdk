"""Unit tests for :mod:`arp_sdk.fleet._envelope`.

The envelope builder is the single source of truth for the §7.1 wire
shape -- it MUST emit every mandatory field every time.
"""

from __future__ import annotations

import re
import uuid

import pytest

from arp_sdk.fleet._envelope import build_request_envelope, now_iso


REQUIRED_FIELDS = {
    "envelope_version",
    "spec_version",
    "verb",
    "target",
    "request_id",
    "ts",
    "auth",
    "params",
}


def test_envelope_has_all_required_fields() -> None:
    env = build_request_envelope(verb="robot.heartbeat", target="demo-navi-001")
    assert set(env.keys()) == REQUIRED_FIELDS


def test_envelope_versions_match_spec() -> None:
    env = build_request_envelope(verb="robot.heartbeat", target="demo-navi-001")
    assert env["envelope_version"] == "1.0"
    assert env["spec_version"] == "1.0.0"


def test_envelope_verb_and_target_passthrough() -> None:
    env = build_request_envelope(
        verb="vendor.demo.navi.motion.set_velocity", target="demo-navi-001"
    )
    assert env["verb"] == "vendor.demo.navi.motion.set_velocity"
    assert env["target"] == "demo-navi-001"


def test_auto_request_id_is_uuid_shaped() -> None:
    env = build_request_envelope(verb="robot.heartbeat", target="demo-navi-001")
    # Parses as a UUID; raises if not.
    parsed = uuid.UUID(env["request_id"])
    assert str(parsed) == env["request_id"]


def test_explicit_request_id_preserved() -> None:
    env = build_request_envelope(
        verb="robot.heartbeat",
        target="demo-navi-001",
        request_id="my-custom-id",
    )
    assert env["request_id"] == "my-custom-id"


def test_cmd_token_lands_under_auth() -> None:
    env = build_request_envelope(
        verb="robot.heartbeat",
        target="demo-navi-001",
        cmd_token="ctrl-42",
    )
    assert env["auth"] == {"cmd_token": "ctrl-42"}


def test_no_cmd_token_yields_empty_auth_dict() -> None:
    env = build_request_envelope(verb="robot.heartbeat", target="demo-navi-001")
    assert env["auth"] == {}


def test_no_params_yields_empty_params_dict() -> None:
    env = build_request_envelope(verb="robot.heartbeat", target="demo-navi-001")
    assert env["params"] == {}


def test_params_passthrough_and_copy() -> None:
    src = {"vx": 0.1, "vy": 0.0, "wz": 0.0}
    env = build_request_envelope(
        verb="vendor.demo.navi.motion.set_velocity",
        target="demo-navi-001",
        params=src,
    )
    assert env["params"] == src
    # Builder takes a copy: mutating the source should not mutate the
    # envelope.
    src["vx"] = 99.0
    assert env["params"]["vx"] == 0.1


def test_ts_is_iso8601_with_milliseconds_and_z() -> None:
    env = build_request_envelope(verb="robot.heartbeat", target="demo-navi-001")
    ts = env["ts"]
    # ISO 8601 with millisecond precision, ending in Z.
    assert re.match(
        r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$", ts
    ), ts


def test_now_iso_shape_matches_envelope_ts() -> None:
    iso = now_iso()
    assert re.match(
        r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$", iso
    ), iso
