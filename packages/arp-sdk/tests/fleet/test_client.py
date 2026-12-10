"""FleetClient unit tests over an InMemoryTransport -- no zenoh."""
from __future__ import annotations

import pytest

from arp_sdk.fleet import FleetClient, FleetTimeoutError, RobotNotFoundError, RobotResponseError
from arp_sdk.fleet._inmemory_transport import InMemoryTransport


def _advert(robot_id="demo-navi-001"):
    return {"spec_version": "1.0.0", "robot_id": robot_id, "vendor": "demo",
            "model": "navi", "node_version": "0.7.0",
            "commands": [{"verb": "robot.heartbeat"}], "streams": []}


def test_requires_exactly_one_construction_mode():
    with pytest.raises(ValueError):
        FleetClient()
    with pytest.raises(ValueError):
        FleetClient(zenoh_endpoint="tcp/x", transport=InMemoryTransport())


def test_discovery_populates_catalog_from_capabilities_stream():
    t = InMemoryTransport()
    t.push("capabilities", _advert("r1"))
    with FleetClient(transport=t) as fleet:
        assert fleet.wait_for_robots(["r1"], timeout_s=1.0)
        assert fleet.robots() == ["r1"]


def test_getitem_unknown_robot_raises():
    with FleetClient(transport=InMemoryTransport()) as fleet:
        with pytest.raises(RobotNotFoundError):
            fleet["ghost"]


def test_invoke_sends_envelope_and_returns_data():
    t = InMemoryTransport()
    t.push("capabilities", _advert("r1"))
    seen = {}
    def handler(env):
        seen["env"] = env
        return {"ok": True, "data": {"deadline_ms": 1000}}
    t.on("robot.heartbeat", handler)
    with FleetClient(transport=t) as fleet:
        fleet.wait_for_robots(["r1"], timeout_s=1.0)
        data = fleet["r1"].invoke("robot.heartbeat")
    assert data == {"deadline_ms": 1000}
    assert seen["env"]["verb"] == "robot.heartbeat"
    assert seen["env"]["target"] == "r1"


def test_invoke_ok_false_raises_robot_response_error():
    t = InMemoryTransport()
    t.push("capabilities", _advert("r1"))
    t.on("robot.heartbeat", lambda env: {"ok": False, "code": "BUSY", "msg": "nope"})
    with FleetClient(transport=t) as fleet:
        fleet.wait_for_robots(["r1"], timeout_s=1.0)
        with pytest.raises(RobotResponseError) as ei:
            fleet["r1"].invoke("robot.heartbeat")
    assert ei.value.code == "BUSY"


def test_invoke_timeout_raises_fleet_timeout():
    t = InMemoryTransport()
    t.push("capabilities", _advert("r1"))
    # no handler registered -> InMemoryTransport raises TransportTimeout
    with FleetClient(transport=t) as fleet:
        fleet.wait_for_robots(["r1"], timeout_s=1.0)
        with pytest.raises(FleetTimeoutError):
            fleet["r1"].invoke("robot.heartbeat", timeout_s=0.05)


def test_default_construction_builds_zenoh_transport(monkeypatch):
    # zenoh_endpoint= path must build a ZenohTransport without importing zenoh
    # until connect(); we don't connect here, just construct.
    fc = FleetClient(zenoh_endpoint="tcp/127.0.0.1:7447", key_prefix="robot")
    from arp_sdk.fleet._zenoh_transport import ZenohTransport
    assert isinstance(fc._transport, ZenohTransport)
