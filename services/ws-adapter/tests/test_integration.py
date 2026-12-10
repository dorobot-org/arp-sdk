# tests/test_integration.py
import json
import pytest
from starlette.testclient import TestClient
from ws_adapter.config import WsAdapterConfig
from ws_adapter.app import build_legacy_app as build_app

def _config():
    from robot_gateway import Grant
    return WsAdapterConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*", verb_allow=("robot.*", "vendor.*"))],
        rate_per_s=1000, burst=1000)

def test_discover_and_invoke_over_ws(fleet, robot):
    robot.responses["robot.heartbeat"] = {"deadline_ms": 1000}
    app = build_app(_config(), fleet=fleet)
    client = TestClient(app)
    with client.websocket_connect("/ws", headers={"authorization": "Bearer t"}) as ws:
        # discover
        ws.send_text(json.dumps({"t": "sub", "sub_id": "c1", "stream": "capabilities"}))
        advert = None
        for _ in range(10):
            f = json.loads(ws.receive_text())
            if f["t"] == "msg" and f["sub_id"] == "c1":
                advert = f["envelope"]; break
        assert advert and advert["robot_id"] == robot.robot_id
        # invoke
        ws.send_text(json.dumps({"t": "req", "verb": "robot.heartbeat",
                                 "target": robot.robot_id, "request_id": "q1", "params": {}}))
        # drain until the res arrives (capabilities msgs may interleave)
        res = None
        for _ in range(20):
            f = json.loads(ws.receive_text())
            if f["t"] == "res" and f.get("request_id") == "q1":
                res = f; break
        assert res and res["ok"] is True and res["data"] == {"deadline_ms": 1000}

def test_public_exports():
    import ws_adapter as w
    for name in ("build_app", "WsAdapterConfig", "make_ws_endpoint", "__version__"):
        assert hasattr(w, name), name
