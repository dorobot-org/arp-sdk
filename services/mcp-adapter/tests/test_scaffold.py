import mcp_adapter

def test_version():
    assert mcp_adapter.__version__ == "0.2.0a2"

def test_gateway_fixture_usable(gateway, robot):
    assert gateway.catalog.robots() == [robot.robot_id]
