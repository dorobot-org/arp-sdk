import pytest
from mcp.shared.memory import create_connected_server_and_client_session
from mcp_adapter.server import build_legacy_mcp_server as build_mcp_server

async def _client_for(gateway, token="t"):
    # token_provider overrides current_bearer() so tests need no HTTP layer
    server = build_mcp_server(gateway, token_provider=lambda: token)
    return server

@pytest.mark.anyio
async def test_unbound_lists_base_tools(gateway):
    server = build_mcp_server(gateway, token_provider=lambda: "t")
    async with create_connected_server_and_client_session(server) as client:
        tools = await client.list_tools()
        assert {t.name for t in tools.tools} == {"list_robots", "select_robot", "release_robot"}

@pytest.mark.anyio
async def test_select_robot_swaps_tool_list(gateway, robot):
    server = build_mcp_server(gateway, token_provider=lambda: "t")
    async with create_connected_server_and_client_session(server) as client:
        await client.call_tool("select_robot", {"robot_id": robot.robot_id})
        tools = await client.list_tools()
        names = {t.name for t in tools.tools}
        assert "vendor_agibot_x2_locomotion_set_velocity" in names

@pytest.mark.anyio
async def test_bound_tool_call_reaches_invoke(gateway, robot):
    robot.responses["vendor.agibot.x2.state.get_snapshot"] = {"mode": "STAND"}
    server = build_mcp_server(gateway, token_provider=lambda: "t")
    async with create_connected_server_and_client_session(server) as client:
        await client.call_tool("select_robot", {"robot_id": robot.robot_id})
        r = await client.call_tool("vendor_agibot_x2_state_get_snapshot", {})
        assert r.isError is False
        assert robot.calls_for("vendor.agibot.x2.state.get_snapshot")

@pytest.mark.anyio
async def test_unbound_robot_tool_is_error(gateway):
    server = build_mcp_server(gateway, token_provider=lambda: "t")
    async with create_connected_server_and_client_session(server) as client:
        r = await client.call_tool("robot_heartbeat", {})
        assert r.isError is True

@pytest.mark.anyio
async def test_disconnect_safe_stops_when_driving(gateway, robot):
    server = build_mcp_server(gateway, token_provider=lambda: "t")
    async with create_connected_server_and_client_session(server) as client:
        await client.call_tool("select_robot", {"robot_id": robot.robot_id})
        await client.call_tool("vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.1})
        assert robot.calls_for("vendor.agibot.x2.locomotion.set_velocity")
    # client context exited -> connection closed -> gateway safe-stop
    assert robot.calls_for("robot.estop")


@pytest.mark.anyio
async def test_watchdog_safe_stops_idle_driving_connection(gateway, robot):
    """C1 regression: a client that stays connected but goes silent while the
    robot is DRIVING must be safe-stopped by the dead-man watchdog, even
    though run() never returns (the production-transport failure mode)."""
    import anyio
    server = build_mcp_server(gateway, token_provider=lambda: "t",
                              driving_idle_timeout_s=0.05)
    async with create_connected_server_and_client_session(server) as client:
        await client.call_tool("select_robot", {"robot_id": robot.robot_id})
        await client.call_tool(
            "vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.1})
        assert robot.calls_for("vendor.agibot.x2.locomotion.set_velocity")
        # stay connected but issue no further calls -> watchdog fires
        with anyio.fail_after(2.0):
            while not robot.calls_for("robot.estop"):
                await anyio.sleep(0.02)
    assert robot.calls_for("robot.estop")


@pytest.mark.anyio
async def test_run_exception_propagates_unwrapped(gateway, monkeypatch):
    """If the underlying Server.run() raises, AdapterServer.run() must
    propagate the ORIGINAL exception (not an anyio TaskGroup ExceptionGroup),
    so the SDK session manager sees the real error. The watchdog is cancelled
    and the connection closed in the finally regardless."""
    from mcp.server.lowlevel import Server as LLServer
    server = build_mcp_server(gateway, token_provider=lambda: "t")

    async def boom(self, *a, **k):
        raise ValueError("simulated run failure")
    monkeypatch.setattr(LLServer, "run", boom)

    with pytest.raises(ValueError, match="simulated run failure"):
        await server.run(None, None, None)
