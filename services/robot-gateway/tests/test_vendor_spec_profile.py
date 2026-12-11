"""Unit tests for strict VendorSpecProfile parsing and fail-closed Policy.decide_vendor."""

from __future__ import annotations

import pytest

from robot_gateway.policy import Grant, Policy
from robot_gateway.providers.vendor_spec import SAFETY_TIER_ORDER, VendorSpecProfile


def _valid_profile() -> dict:
    return {
        "schema": "vendor-spec/1",
        "robot_id": "sim-humanoid-001",
        "vendor": "acme",
        "model": "h1",
        "simulation": True,
        "endpoint": {
            "transport": "zenoh",
            "connect_to": ["tcp/127.0.0.1:17447"],
            "key_prefix": "robot/sim-humanoid-001",
        },
        "heartbeat_interval_s": 0.4,
        "heartbeat_timeout_s": 1.0,
        "call_timeout_s": 5.0,
        "max_safety_tier": "safe_motion",
    }


def test_parse_valid_profile_and_tier_order():
    p = VendorSpecProfile.parse(_valid_profile())
    assert p.schema == "vendor-spec/1"
    assert p.robot_id == "sim-humanoid-001"
    assert p.vendor == "acme"
    assert p.model == "h1"
    assert p.simulation is True
    assert p.endpoint.transport == "zenoh"
    assert p.endpoint.connect_to == ("tcp/127.0.0.1:17447",)
    assert p.endpoint.listen == ()
    assert p.endpoint.key_prefix == "robot/sim-humanoid-001"
    assert p.heartbeat_interval_s == 0.4
    assert p.heartbeat_timeout_s == 1.0
    assert p.call_timeout_s == 5.0
    assert p.max_safety_tier == "safe_motion"
    assert SAFETY_TIER_ORDER == {"observe": 0, "safe_motion": 1, "full_actuation": 2}


def test_parse_valid_listen_and_non_sim_remote_endpoint():
    raw = _valid_profile()
    raw["simulation"] = False
    raw["endpoint"] = {
        "transport": "zenoh",
        "listen": ["tcp/0.0.0.0:17447"],
        "key_prefix": "robot/real-001",
    }
    p = VendorSpecProfile.parse(raw)
    assert p.simulation is False
    assert p.endpoint.listen == ("tcp/0.0.0.0:17447",)
    assert p.endpoint.connect_to == ()


@pytest.mark.parametrize(
    "mutator",
    [
        lambda d: d.update({"extra": 1}),
        lambda d: d.update({"schema": "robot-exec/2"}),
        lambda d: d.update({"robot_id": ""}),
        lambda d: d.update({"simulation": "yes"}),
        lambda d: d.update({"max_safety_tier": "emergency_override"}),
        lambda d: d.update({"heartbeat_interval_s": 1.5, "heartbeat_timeout_s": 1.0}),
        lambda d: d.update({"heartbeat_interval_s": 1.0, "heartbeat_timeout_s": 1.0}),
        lambda d: d.update({"call_timeout_s": float("nan")}),
        lambda d: d.update({"call_timeout_s": 0.0}),
        lambda d: d["endpoint"].update({"transport": "ros2"}),
        lambda d: d["endpoint"].update({"connect_to": []}),
        lambda d: d["endpoint"].update(
            {"connect_to": ["tcp/127.0.0.1:7447"], "listen": ["tcp/127.0.0.1:7448"]}
        ),
        lambda d: d["endpoint"].update({"connect_to": ["tcp/192.168.1.10:7447"]}),
        lambda d: d["endpoint"].update({"unknown_key": True}),
        lambda d: d.pop("call_timeout_s"),
    ],
)
def test_parse_rejects_invalid_or_unknown_fields(mutator):
    raw = _valid_profile()
    mutator(raw)
    with pytest.raises(ValueError):
        VendorSpecProfile.parse(raw)


def test_policy_decide_vendor_is_strict_fail_closed():
    policy = Policy(
        [
            Grant(
                "op",
                "sim-*",
                verb_allow=("vendor.acme.h1.*",),
                verb_deny=("vendor.acme.h1.motion.danger",),
                tenant="t1",
            ),
        ]
    )
    assert (
        policy.decide_vendor("op", "sim-humanoid-001", "vendor.acme.h1.state.get", tenant="t1").allowed
        is True
    )
    assert (
        policy.decide_vendor("op", "sim-humanoid-001", "vendor.acme.h1.motion.danger", tenant="t1").allowed
        is False
    )
    # Fail-closed: no default allow for non-motion verbs
    assert policy.decide_vendor("op", "sim-humanoid-001", "robot.state", tenant="t1").allowed is False
    # Exact tenant match required
    assert (
        policy.decide_vendor("op", "sim-humanoid-001", "vendor.acme.h1.state.get", tenant=None).allowed
        is False
    )
