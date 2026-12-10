import json
import anyio
import pytest
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.testclient import TestClient
from ws_adapter.server import make_ws_endpoint

def _app(gateway):
    return Starlette(routes=[WebSocketRoute("/ws", make_ws_endpoint(gateway))])

def test_bad_bearer_rejected(gateway):
    client = TestClient(_app(gateway))
    with pytest.raises(Exception):
        with client.websocket_connect("/ws", headers={"authorization": "Bearer nope"}):
            pass

def test_req_res_over_ws(gateway, robot):
    robot.responses["robot.heartbeat"] = {"deadline_ms": 1000}
    client = TestClient(_app(gateway))
    with client.websocket_connect("/ws", headers={"authorization": "Bearer t"}) as ws:
        ws.send_text(json.dumps({"t": "req", "verb": "robot.heartbeat",
                                 "target": robot.robot_id, "request_id": "q1", "params": {}}))
        res = json.loads(ws.receive_text())
    assert res["t"] == "res" and res["ok"] is True and res["request_id"] == "q1"

def test_disconnect_safe_stops_driving(gateway, robot):
    client = TestClient(_app(gateway))
    with client.websocket_connect("/ws", headers={"authorization": "Bearer t"}) as ws:
        ws.send_text(json.dumps({"t": "req", "verb": "vendor.agibot.x2.locomotion.set_velocity",
                                 "target": robot.robot_id, "request_id": "q1", "params": {"vx": 0.1}}))
        json.loads(ws.receive_text())   # res
        assert robot.calls_for("vendor.agibot.x2.locomotion.set_velocity")
    # context exit closes the ws -> disconnect -> safe-stop
    # give the server a beat to run teardown
    import time; time.sleep(0.2)
    assert robot.calls_for("robot.estop")
