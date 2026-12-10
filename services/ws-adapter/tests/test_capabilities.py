import anyio
import pytest
from ws_adapter.connection import WsConnection

@pytest.mark.anyio
async def test_capabilities_sub_emits_adverts(gateway, robot):
    sent = []
    async def send(frame): sent.append(frame)
    conn = WsConnection(gateway, token="t", send=send)
    async with anyio.create_task_group() as tg:
        conn.attach_task_group(tg)
        await conn.handle({"t": "sub", "sub_id": "c1", "stream": "capabilities"})
        # allow the pump one tick
        await anyio.sleep(0.05)
        await conn.handle({"t": "unsub", "sub_id": "c1"})
        tg.cancel_scope.cancel()
    adverts = [f for f in sent if f["t"] == "msg" and f["sub_id"] == "c1"]
    assert adverts, "expected at least one capabilities advert"
    assert adverts[0]["envelope"]["robot_id"] == robot.robot_id
