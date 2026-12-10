import anyio
import pytest
from ws_adapter.connection import WsConnection

@pytest.mark.anyio
async def test_watchdog_safe_stops_idle_driving(gateway, robot):
    sent = []
    async def send(frame): sent.append(frame)
    conn = WsConnection(gateway, token="t", send=send, driving_idle_timeout_s=0.05)
    # drive
    await conn.handle({"t": "req", "verb": "vendor.agibot.x2.locomotion.set_velocity",
                       "target": robot.robot_id, "request_id": "q1", "params": {"vx": 0.1}})
    assert conn.any_driving()
    with anyio.fail_after(2.0):
        async with anyio.create_task_group() as tg:
            tg.start_soon(conn.run_watchdog)
            while not robot.calls_for("robot.estop"):
                await anyio.sleep(0.02)
            tg.cancel_scope.cancel()
    assert robot.calls_for("robot.estop")
    await conn.aclose()
