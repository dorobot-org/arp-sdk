import pytest
from open_robot_sdk.errors import RobotResponseError, FleetTimeoutError
from robot_gateway.session import ControlSession, SessionState
from robot_gateway.controller import Controller
from robot_gateway.catalog import Catalog
from robot_gateway.schemas import SchemaResolver
from robot_gateway.authz import Principal, StaticTokenVerifier, Authorizer
from robot_gateway.policy import Grant, Policy
from robot_gateway.audit import AuditLog
from robot_gateway.errors import (
    AuthzDeniedError, ControllerBusyError, ControlTimeoutError,
)

def _session(fleet, robot, *, allow_motion=False):
    cat = Catalog(fleet)
    allow = ("robot.*", "vendor.*.state.*")
    if allow_motion:
        allow = allow + ("vendor.*.locomotion.*",)
    policy = Policy([Grant(principal="acme", robot_glob="*", verb_allow=allow)])
    authz = Authorizer(StaticTokenVerifier({"t": Principal("acme")}), policy,
                       rate_per_s=100, burst=100)
    ctrl = Controller(robot, cmd_token="cmd-xyz",
                      heartbeat_timeout_ms=cat.heartbeat_timeout_ms(robot.robot_id),
                      estop_verb="robot.estop")
    return ControlSession(
        principal=Principal("acme"), robot=robot, authorizer=authz,
        catalog=cat, schemas=SchemaResolver(cat), controller=ctrl,
        audit=AuditLog(sink=lambda r: None), cmd_token="cmd-xyz",
    )

def test_starts_observing(fleet, robot):
    assert _session(fleet, robot).state == SessionState.OBSERVING

def test_read_verb_stays_observing_no_slot(fleet, robot):
    s = _session(fleet, robot)
    robot.responses["vendor.agibot.x2.state.get_snapshot"] = {"mode": "STAND"}
    data = s.invoke("vendor.agibot.x2.state.get_snapshot", {})
    assert data == {"mode": "STAND"}
    assert s.state == SessionState.OBSERVING
    assert not robot.calls_for("robot.heartbeat")     # never acquired

def test_denied_verb_stays_observing(fleet, robot):
    s = _session(fleet, robot, allow_motion=False)
    with pytest.raises(AuthzDeniedError):
        s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})
    assert s.state == SessionState.OBSERVING

def test_motion_verb_acquires_and_drives(fleet, robot):
    s = _session(fleet, robot, allow_motion=True)
    s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})
    assert s.state == SessionState.DRIVING
    # cmd_token threaded onto the motion command
    call = robot.calls_for("vendor.agibot.x2.locomotion.set_velocity")[0]
    assert call[1] == "cmd-xyz"
    s.close()

def test_controller_busy_maps_and_stays_observing(fleet, robot):
    s = _session(fleet, robot, allow_motion=True)
    robot.raises["vendor.agibot.x2.locomotion.set_velocity"] = RobotResponseError(
        code="CONTROLLER_BUSY", msg="held by other", robot_id=robot.robot_id,
        verb="vendor.agibot.x2.locomotion.set_velocity")
    with pytest.raises(ControllerBusyError):
        s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})
    # A contended acquisition must NOT leave the session driving or start a
    # heartbeat keeper — the slot was never held (spec §4).
    assert s.state == SessionState.OBSERVING
    assert not robot.calls_for("robot.heartbeat")

def test_generic_downstream_error_while_driving_safe_stops(fleet, robot):
    s = _session(fleet, robot, allow_motion=True)
    s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})  # DRIVING
    robot.raises["vendor.agibot.x2.locomotion.set_velocity"] = RobotResponseError(
        code="VENDOR_ERROR", msg="fault", robot_id=robot.robot_id,
        verb="vendor.agibot.x2.locomotion.set_velocity")
    from robot_gateway.errors import GatewayError
    with pytest.raises(GatewayError):
        s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.2})
    # Any doubt while driving -> unconditional safe-stop (spec §4/§7).
    assert s.state == SessionState.CLOSED
    assert robot.calls_for("robot.estop")

def test_motion_refused_without_heartbeat_timeout():
    from tests.conftest import FakeFleet, FakeRobotHandle, SAMPLE_ADVERT
    from robot_gateway.errors import SafetyUnavailableError
    advert = {**SAMPLE_ADVERT, "safety": {}}   # no heartbeat_timeout_ms
    r = FakeRobotHandle(advert)
    f = FakeFleet({r.robot_id: r})
    s = _session(f, r, allow_motion=True)
    # Cannot keep the deadman alive without an advertised timeout: refuse to
    # command motion at all, before touching the robot (spec §9).
    with pytest.raises(SafetyUnavailableError):
        s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})
    assert s.state == SessionState.OBSERVING
    assert not r.calls_for("vendor.agibot.x2.locomotion.set_velocity")

def test_timeout_while_driving_safe_stops(fleet, robot):
    s = _session(fleet, robot, allow_motion=True)
    s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})  # DRIVING
    robot.raises["vendor.agibot.x2.locomotion.set_velocity"] = FleetTimeoutError("silent")
    with pytest.raises(ControlTimeoutError):
        s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.2})
    assert s.state == SessionState.CLOSED
    assert robot.calls_for("robot.estop")

def test_close_safe_stops_when_driving(fleet, robot):
    s = _session(fleet, robot, allow_motion=True)
    s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})
    s.close()
    assert s.state == SessionState.CLOSED
    assert robot.calls_for("robot.release_control")

from robot_gateway.session import SessionManager
from open_robot_sdk.errors import RobotNotFoundError

def _manager(fleet):
    cat = Catalog(fleet)
    policy = Policy([Grant(principal="acme", robot_glob="*",
                           verb_allow=("robot.*", "vendor.*"))])
    authz = Authorizer(StaticTokenVerifier({"t": Principal("acme")}), policy,
                       rate_per_s=100, burst=100)
    return SessionManager(fleet=fleet, catalog=cat, authorizer=authz,
                          schemas=SchemaResolver(cat),
                          audit=AuditLog(sink=lambda r: None),
                          token_gen=lambda: "cmd-fixed")

def test_open_returns_observing_session(fleet, robot):
    s = _manager(fleet).open("t", robot.robot_id)
    assert s.state == SessionState.OBSERVING
    assert s.robot_id == robot.robot_id

def test_open_bad_token_raises_authn(fleet, robot):
    from robot_gateway.errors import AuthnError
    with pytest.raises(AuthnError):
        _manager(fleet).open("bad", robot.robot_id)

def test_open_unknown_robot_raises(fleet):
    with pytest.raises(RobotNotFoundError):
        _manager(fleet).open("t", "ghost")

def test_close_all_safe_stops_driving_sessions(fleet, robot):
    mgr = _manager(fleet)
    s = mgr.open("t", robot.robot_id)
    s.invoke("vendor.agibot.x2.locomotion.set_velocity", {"vx": 0.1})
    assert s.state == SessionState.DRIVING
    mgr.close_all()
    assert s.state == SessionState.CLOSED
    assert robot.calls_for("robot.estop")

def test_manager_authenticate_returns_principal(fleet):
    from robot_gateway.errors import AuthnError
    mgr = _manager(fleet)
    assert mgr.authenticate("t").subject == "acme"
    with pytest.raises(AuthnError):
        mgr.authenticate("bad")
