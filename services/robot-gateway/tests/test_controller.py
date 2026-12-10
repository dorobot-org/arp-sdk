import pytest
from robot_gateway.controller import Controller, ControllerState
from robot_gateway.errors import SafetyUnavailableError

def _ctrl(robot, timeout_ms=1000):
    return Controller(robot, cmd_token="tok-1",
                      heartbeat_timeout_ms=timeout_ms, estop_verb="robot.estop")

def test_heartbeat_interval_is_half_timeout(robot):
    assert _ctrl(robot, 1000).heartbeat_interval_s() == pytest.approx(0.5)
    assert _ctrl(robot, 200).heartbeat_interval_s() == pytest.approx(0.1)

def test_beat_invokes_heartbeat_with_cmd_token(robot):
    _ctrl(robot).beat()
    calls = robot.calls_for("robot.heartbeat")
    assert len(calls) == 1
    assert calls[0][1] == "tok-1"          # cmd_token threaded through

def test_start_driving_requires_timeout(robot):
    c = Controller(robot, cmd_token="t", heartbeat_timeout_ms=None,
                   estop_verb="robot.estop")
    with pytest.raises(SafetyUnavailableError):
        c.start_driving()

def test_safe_stop_calls_estop_then_release(robot):
    c = _ctrl(robot)
    c.safe_stop()
    verbs = [call[0] for call in robot.calls]
    assert "robot.estop" in verbs
    assert "robot.release_control" in verbs
    assert verbs.index("robot.estop") < verbs.index("robot.release_control")
    assert c.state == ControllerState.CLOSED

def test_safe_stop_is_idempotent(robot):
    c = _ctrl(robot)
    c.safe_stop()
    n = len(robot.calls)
    c.safe_stop()                          # second call is a no-op
    assert len(robot.calls) == n

import time
from open_robot_sdk.errors import RobotResponseError

def test_loop_beats_repeatedly_then_stops(robot):
    c = Controller(robot, cmd_token="t", heartbeat_timeout_ms=20,  # interval 10ms
                   estop_verb="robot.estop")
    c.start_driving()
    time.sleep(0.08)                       # ~8 intervals
    c.safe_stop()
    beats = len(robot.calls_for("robot.heartbeat"))
    assert beats >= 3
    # no beats after safe_stop
    n = len(robot.calls_for("robot.heartbeat"))
    time.sleep(0.03)
    assert len(robot.calls_for("robot.heartbeat")) == n

def test_loop_safe_stops_when_heartbeat_errors(robot):
    robot.raises["robot.heartbeat"] = RobotResponseError(
        code="VENDOR_ERROR", msg="link down", robot_id=robot.robot_id,
        verb="robot.heartbeat")
    c = Controller(robot, cmd_token="t", heartbeat_timeout_ms=20,
                   estop_verb="robot.estop")
    c.start_driving()
    time.sleep(0.05)
    from robot_gateway.controller import ControllerState
    assert c.state == ControllerState.CLOSED
    assert robot.calls_for("robot.estop")   # safe-stop fired
