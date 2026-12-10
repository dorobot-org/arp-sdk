# tests/test_streams.py
import anyio
import pytest
from ws_adapter.connection import WsConnection

@pytest.mark.anyio
async def test_state_stream_forwards_envelopes(gateway, robot):
    robot.set_state_items([{"source": robot.robot_id, "seq": i} for i in range(3)])
    sent = []
    async def send(frame): sent.append(frame)
    conn = WsConnection(gateway, token="t", send=send)
    async with anyio.create_task_group() as tg:
        conn.attach_task_group(tg)
        await conn.handle({"t": "sub", "sub_id": "s1",
                           "stream": f"{robot.robot_id}/state"})
        with anyio.fail_after(2.0):
            while len([f for f in sent if f["t"] == "msg"]) < 3:
                await anyio.sleep(0.02)
        tg.cancel_scope.cancel()
    seqs = [f["envelope"]["seq"] for f in sent if f["t"] == "msg" and f["sub_id"] == "s1"]
    assert seqs == [0, 1, 2]
    await conn.aclose()


def test_disconnect_with_idle_stream_safe_stops():
    """C1 regression: a client holding a stream subscription on an IDLE
    (never-yielding) stream must still be safe-stopped on disconnect. The
    blocking gateway subscribe() iterator must not deadlock teardown upstream
    of the shielded safe-stop. (Not async: uses Starlette's sync TestClient.)"""
    import json
    import threading
    import time
    from starlette.applications import Starlette
    from starlette.routing import WebSocketRoute
    from starlette.testclient import TestClient
    from tests.conftest import FakeRobotHandle, FakeFleet, SAMPLE_ADVERT, make_gateway
    from ws_adapter.server import make_ws_endpoint

    blocked = threading.Event()   # unset during the test -> stream stays idle

    class BlockingRobot(FakeRobotHandle):
        def subscribe_state(self, *, timeout_s=None, stop=None):
            while not blocked.wait(timeout=0.05):
                pass
            yield {}   # unreachable while the test runs

    robot = BlockingRobot(SAMPLE_ADVERT)
    fleet = FakeFleet({robot.robot_id: robot})
    gateway = make_gateway(fleet)
    app = Starlette(routes=[WebSocketRoute("/ws", make_ws_endpoint(gateway))])
    client = TestClient(app)
    try:
        with client.websocket_connect("/ws", headers={"authorization": "Bearer t"}) as ws:
            ws.send_text(json.dumps({"t": "req",
                                     "verb": "vendor.agibot.x2.locomotion.set_velocity",
                                     "target": robot.robot_id, "request_id": "q1",
                                     "params": {"vx": 0.1}}))
            json.loads(ws.receive_text())   # res -> DRIVING
            ws.send_text(json.dumps({"t": "sub", "sub_id": "s1",
                                     "stream": f"{robot.robot_id}/state"}))
            time.sleep(0.15)                # let the drain thread block in subscribe()
            assert robot.calls_for("vendor.agibot.x2.locomotion.set_velocity")
        # disconnect: teardown must NOT deadlock; safe-stop must fire
        deadline = time.monotonic() + 3.0
        while not robot.calls_for("robot.estop") and time.monotonic() < deadline:
            time.sleep(0.02)
        assert robot.calls_for("robot.estop"), "idle-stream disconnect did not safe-stop"
    finally:
        blocked.set()   # release the abandoned drain thread


def test_idle_stream_iterator_ends_on_unsub():
    """I1 regression: `unsub` on an IDLE (never-yielding) stream must make the
    blocking gateway subscribe() iterator RETURN promptly (per-subscription
    cancel) -- so the drain worker frees up instead of parking forever.

    We observe the iterator's exit directly (a per-robot Event set in the
    generator's finally), not OS thread count: anyio pools the drain worker, so
    a returned worker goes back to the idle pool rather than terminating -- the
    leak is fixed by the iterator returning, which this asserts."""
    import json
    import threading
    import time
    from starlette.applications import Starlette
    from starlette.routing import WebSocketRoute
    from starlette.testclient import TestClient
    from tests.conftest import FakeRobotHandle, FakeFleet, SAMPLE_ADVERT, make_gateway
    from ws_adapter.server import make_ws_endpoint

    class BlockingRobot(FakeRobotHandle):
        def __init__(self, advert):
            super().__init__(advert)
            self.stream_exited = threading.Event()

        def subscribe_state(self, *, timeout_s=None, stop=None):
            try:
                # idle: never yields; ends only when the per-subscription stop is set
                while not (stop is not None and stop.is_set()):
                    time.sleep(0.02)
                return
                yield  # pragma: no cover  (make this a generator)
            finally:
                self.stream_exited.set()

    robot = BlockingRobot(SAMPLE_ADVERT)
    fleet = FakeFleet({robot.robot_id: robot})
    app = Starlette(routes=[WebSocketRoute("/ws", make_ws_endpoint(make_gateway(fleet)))])
    client = TestClient(app)
    with client.websocket_connect("/ws", headers={"authorization": "Bearer t"}) as ws:
        ws.send_text(json.dumps({"t": "sub", "sub_id": "s1",
                                 "stream": f"{robot.robot_id}/state"}))
        time.sleep(0.15)                # let the drain thread block in subscribe()
        assert not robot.stream_exited.is_set()   # still blocked while subscribed
        ws.send_text(json.dumps({"t": "unsub", "sub_id": "s1"}))
        # per-subscription cancel -> the blocking iterator returns promptly
        assert robot.stream_exited.wait(timeout=2.0), \
            "idle subscribe() iterator did not end on unsub (per-subscription cancel failed)"
