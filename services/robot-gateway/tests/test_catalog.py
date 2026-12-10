import pytest
from open_robot_sdk.errors import RobotNotFoundError
from robot_gateway.catalog import Catalog

def test_capabilities_and_verbs(fleet):
    cat = Catalog(fleet)
    caps = cat.capabilities("agibot-x2-001")
    assert caps.vendor == "agibot"
    assert cat.has_verb("agibot-x2-001", "robot.heartbeat")
    assert not cat.has_verb("agibot-x2-001", "vendor.nope")

def test_safety_fields(fleet):
    cat = Catalog(fleet)
    assert cat.heartbeat_timeout_ms("agibot-x2-001") == 1000
    assert cat.estop_verb("agibot-x2-001") == "robot.estop"

def test_unknown_robot_raises(fleet):
    cat = Catalog(fleet)
    with pytest.raises(RobotNotFoundError):
        cat.capabilities("ghost")

def test_missing_heartbeat_timeout_is_none():
    from tests.conftest import FakeFleet, FakeRobotHandle, SAMPLE_ADVERT
    advert = {**SAMPLE_ADVERT, "safety": {}}
    r = FakeRobotHandle(advert)
    cat = Catalog(FakeFleet({r.robot_id: r}))
    assert cat.heartbeat_timeout_ms(r.robot_id) is None

def test_robots_lists_fleet_robots(fleet, robot):
    cat = Catalog(fleet)
    assert cat.robots() == [robot.robot_id]
