import pytest
import mcp.types as types
from mcp_adapter.connection import Connection

async def _noop():
    return None

def _conn(gateway, token="t"):
    return Connection(gateway, token=token, on_tools_changed=_noop)

@pytest.mark.anyio
async def test_starts_unbound_with_base_tools(gateway):
    c = _conn(gateway)
    names = {t.name for t in c.list_tools()}
    assert names == {"list_robots", "select_robot", "release_robot"}

@pytest.mark.anyio
async def test_list_robots(gateway, robot):
    c = _conn(gateway)
    r = await c.call("list_robots", {})
    assert r.isError is False
    assert r.structuredContent == {"robots": [robot.robot_id]}

@pytest.mark.anyio
async def test_select_robot_binds_and_swaps_tools(gateway, robot):
    changed = []
    c = Connection(gateway, token="t", on_tools_changed=lambda: changed.append(1) or _noop())
    r = await c.call("select_robot", {"robot_id": robot.robot_id})
    assert r.isError is False
    names = {t.name for t in c.list_tools()}
    assert "vendor_agibot_x2_locomotion_set_velocity" in names   # robot verbs now visible
    assert "list_robots" in names                                 # base tools stay

@pytest.mark.anyio
async def test_robot_verb_before_bind_is_error(gateway):
    c = _conn(gateway)
    r = await c.call("robot_heartbeat", {})
    assert r.isError is True
    assert "select" in r.content[0].text.lower()

@pytest.mark.anyio
async def test_bound_verb_calls_invoke_with_real_verb(gateway, robot):
    c = _conn(gateway)
    robot.responses["vendor.agibot.x2.state.get_snapshot"] = {"mode": "STAND"}
    await c.call("select_robot", {"robot_id": robot.robot_id})
    r = await c.call("vendor_agibot_x2_state_get_snapshot", {})
    assert r.isError is False
    assert r.structuredContent == {"mode": "STAND"}
    assert robot.calls_for("vendor.agibot.x2.state.get_snapshot")

@pytest.mark.anyio
async def test_authz_denied_maps_to_error(fleet, robot):
    from tests.conftest import make_gateway
    gw = make_gateway(fleet, allow=("robot.*", "vendor.*.state.*"))  # no motion grant
    c = Connection(gw, token="t", on_tools_changed=_noop)
    await c.call("select_robot", {"robot_id": robot.robot_id})
    r = await c.call("vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.1})
    assert r.isError is True
    assert r.structuredContent["code"] == "AUTHZ_DENIED"

@pytest.mark.anyio
async def test_close_safe_stops_when_driving(gateway, robot):
    c = _conn(gateway)
    await c.call("select_robot", {"robot_id": robot.robot_id})
    await c.call("vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.1})  # DRIVING
    c.close()
    assert robot.calls_for("robot.estop")


# ---- dead-man watchdog (C1) ------------------------------------------------

def _clocked_conn(gateway, *, now, timeout=5.0):
    return Connection(gateway, token="t", on_tools_changed=_noop,
                      driving_idle_timeout_s=timeout, clock=lambda: now["t"])

@pytest.mark.anyio
async def test_deadman_safe_stops_idle_driving_session(gateway, robot):
    now = {"t": 0.0}
    c = _clocked_conn(gateway, now=now, timeout=5.0)
    await c.call("select_robot", {"robot_id": robot.robot_id})
    await c.call("vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.1})  # DRIVING
    now["t"] = 6.0                      # client silent past the idle timeout
    c.check_deadman()
    assert robot.calls_for("robot.estop")   # safe-stopped

@pytest.mark.anyio
async def test_deadman_leaves_active_driving_session_alone(gateway, robot):
    now = {"t": 0.0}
    c = _clocked_conn(gateway, now=now, timeout=5.0)
    await c.call("select_robot", {"robot_id": robot.robot_id})
    await c.call("vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.1})  # DRIVING
    now["t"] = 3.0                      # within the window
    c.check_deadman()
    assert not robot.calls_for("robot.estop")

@pytest.mark.anyio
async def test_deadman_noop_when_not_driving(gateway, robot):
    now = {"t": 0.0}
    c = _clocked_conn(gateway, now=now, timeout=1.0)
    await c.call("select_robot", {"robot_id": robot.robot_id})  # BOUND, not DRIVING
    now["t"] = 100.0
    c.check_deadman()
    assert not robot.calls_for("robot.estop")   # no motion -> no danger -> no stop

@pytest.mark.anyio
async def test_deadman_activity_resets_window(gateway, robot):
    now = {"t": 0.0}
    c = _clocked_conn(gateway, now=now, timeout=5.0)
    await c.call("select_robot", {"robot_id": robot.robot_id})
    await c.call("vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.1})  # DRIVING @0
    now["t"] = 4.0
    await c.call("vendor_agibot_x2_locomotion_set_velocity", {"vx": 0.2})  # activity @4
    now["t"] = 8.0                      # 4s since last activity, still < 5
    c.check_deadman()
    assert not robot.calls_for("robot.estop")

# ---- broadened error catch (I1) --------------------------------------------

@pytest.mark.anyio
async def test_unexpected_exception_maps_to_internal(gateway):
    c = _conn(gateway)
    # select_robot with no robot_id -> KeyError inside dispatch must not escape
    r = await c.call("select_robot", {})
    assert r.isError is True
    assert r.structuredContent["code"] == "INTERNAL"
