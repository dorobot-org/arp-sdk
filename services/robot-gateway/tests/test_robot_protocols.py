from robot_gateway._robot import RobotHandle, FleetHandle

def test_fakes_satisfy_protocols(fleet, robot):
    assert isinstance(robot, RobotHandle)
    assert isinstance(fleet, FleetHandle)

def test_real_fleet_types_satisfy_protocols():
    from open_robot_sdk.fleet import FleetClient, RobotProxy
    assert issubclass(RobotProxy, object)  # import smoke
    # Structural check: the Protocol members exist on the real classes.
    for name in ("robot_id", "capabilities", "invoke",
                 "subscribe_state", "subscribe_safety_events"):
        assert hasattr(RobotProxy, name)
    for name in ("robots", "wait_for_robots", "__getitem__"):
        assert hasattr(FleetClient, name)
