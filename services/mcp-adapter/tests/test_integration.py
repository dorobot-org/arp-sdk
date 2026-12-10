import pytest
from mcp.shared.memory import create_connected_server_and_client_session
from mcp_adapter.server import build_legacy_mcp_server as build_mcp_server

@pytest.mark.anyio
async def test_discover_bind_drive_disconnect(gateway, robot):
    robot.responses["vendor.agibot.x2.state.get_snapshot"] = {"mode": "STAND"}
    server = build_mcp_server(gateway, token_provider=lambda: "t")
    async with create_connected_server_and_client_session(server) as client:
        # discover
        listed = await client.call_tool("list_robots", {})
        assert robot.robot_id in listed.structuredContent["robots"]
        # bind
        await client.call_tool("select_robot", {"robot_id": robot.robot_id})
        # read (poll snapshot)
        snap = await client.call_tool("vendor_agibot_x2_state_get_snapshot", {})
        assert snap.structuredContent == {"mode": "STAND"}
        # drive
        drive = await client.call_tool(
            "vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.2})
        assert drive.isError is False
        assert robot.calls_for("vendor.agibot.x2.locomotion.set_velocity")
    # disconnect -> safe-stop
    assert robot.calls_for("robot.estop")

def test_public_exports():
    import mcp_adapter as m
    for name in ("build_app", "AdapterConfig", "build_mcp_server", "__version__"):
        assert hasattr(m, name), name
