import pytest
from ws_adapter.connection import WsConnection

def _conn(gateway, token="t"):
    sent = []
    async def send(frame): sent.append(frame)
    return WsConnection(gateway, token=token, send=send), sent

@pytest.mark.anyio
async def test_req_invokes_and_replies_res(gateway, robot):
    robot.responses["robot.heartbeat"] = {"deadline_ms": 1000}
    conn, sent = _conn(gateway)
    await conn.handle({"t": "req", "verb": "robot.heartbeat",
                       "target": robot.robot_id, "request_id": "q1",
                       "params": {}})
    assert sent[-1]["t"] == "res"
    assert sent[-1]["request_id"] == "q1"
    assert sent[-1]["ok"] is True and sent[-1]["data"] == {"deadline_ms": 1000}
    assert robot.calls_for("robot.heartbeat")
    await conn.aclose()

@pytest.mark.anyio
async def test_req_reuses_session_per_target(gateway, robot):
    conn, _ = _conn(gateway)
    for i in range(2):
        await conn.handle({"t": "req", "verb": "robot.heartbeat",
                           "target": robot.robot_id, "request_id": f"q{i}", "params": {}})
    assert len(conn._sessions) == 1     # one session reused for the target
    await conn.aclose()

@pytest.mark.anyio
async def test_req_authz_denied_maps_to_res_ok_false(fleet, robot):
    from tests.conftest import make_gateway
    gw = make_gateway(fleet, allow=("robot.*", "vendor.*.state.*"))  # no motion grant
    conn, sent = _conn(gw)
    await conn.handle({"t": "req", "verb": "vendor.agibot.x2.locomotion.set_velocity",
                       "target": robot.robot_id, "request_id": "q1", "params": {"vx": 0.1}})
    assert sent[-1]["t"] == "res" and sent[-1]["ok"] is False
    assert sent[-1]["code"] == "AUTHZ_DENIED"
    await conn.aclose()

@pytest.mark.anyio
async def test_unknown_frame_type_errs(gateway):
    conn, sent = _conn(gateway)
    await conn.handle({"t": "bogus"})
    assert sent[-1]["t"] == "err"
    await conn.aclose()

@pytest.mark.anyio
async def test_aclose_safe_stops_all_driving(gateway, robot):
    conn, _ = _conn(gateway)
    await conn.handle({"t": "req", "verb": "vendor.agibot.x2.locomotion.set_velocity",
                       "target": robot.robot_id, "request_id": "q1", "params": {"vx": 0.1}})
    await conn.aclose()
    assert robot.calls_for("robot.estop")   # driving session safe-stopped
