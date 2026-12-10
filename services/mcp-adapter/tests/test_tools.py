from robot_gateway import build_legacy_gateway as build_gateway  # noqa: F401  (gateway fixture built in conftest)
from mcp_adapter.tools import BASE_TOOLS, base_tool_names, build_robot_tools

def test_base_tools_present():
    assert base_tool_names() == {"list_robots", "select_robot", "release_robot"}

def test_robot_tools_projected_1to1(gateway, robot):
    tools = build_robot_tools(gateway.catalog, robot.robot_id)
    names = {t.name for t in tools}
    assert "robot_heartbeat" in names
    assert "vendor_agibot_x2_locomotion_set_velocity" in names
    assert len(tools) == 6  # every advertised verb, 1:1

def test_inline_schema_carried_open_schema_default(gateway, robot):
    tools = {t.name: t for t in build_robot_tools(gateway.catalog, robot.robot_id)}
    # inline Spec v2 schema carried through
    assert tools["vendor_agibot_x2_locomotion_set_velocity"].inputSchema["required"] == ["vx"]
    # null/opaque schema -> open object
    assert tools["robot_heartbeat"].inputSchema == {"type": "object"}
