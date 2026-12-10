# tests/fleet/test_inmemory_transport.py
import threading
import pytest
from arp_sdk.transport import TransportTimeout
from arp_sdk.fleet._inmemory_transport import InMemoryTransport

def test_send_dispatches_to_handler_by_verb():
    t = InMemoryTransport()
    t.on("robot.heartbeat", lambda env: {"ok": True, "data": {"deadline_ms": 1000}})
    t.connect()
    resp = t.send({"verb": "robot.heartbeat", "target": "r1", "request_id": "1"},
                  timeout_s=1.0)
    assert resp == {"ok": True, "data": {"deadline_ms": 1000}}

def test_send_without_handler_times_out():
    t = InMemoryTransport()
    t.connect()
    with pytest.raises(TransportTimeout):
        t.send({"verb": "nope", "target": "r1", "request_id": "1"}, timeout_s=0.05)

def test_subscribe_yields_pushed_then_blocks_until_close():
    t = InMemoryTransport()
    t.connect()
    t.push("capabilities", {"robot_id": "r1"})
    out = []
    def drain():
        for env in t.subscribe("capabilities"):
            out.append(env)
    th = threading.Thread(target=drain, daemon=True)
    th.start()
    t.push("capabilities", {"robot_id": "r2"})
    import time; time.sleep(0.05)
    t.close()                     # ends the iterator
    th.join(timeout=1.0)
    assert {e["robot_id"] for e in out} == {"r1", "r2"}

def test_subscribe_timeout_stops_when_idle():
    t = InMemoryTransport()
    t.connect()
    got = list(t.subscribe("r1/state", timeout_s=0.05))   # nothing pushed
    assert got == []

def test_subscribe_returns_promptly_on_stop():
    import threading
    import time
    t = InMemoryTransport()
    t.connect()
    stop = threading.Event()
    result = {}
    def consume():
        result["items"] = list(t.subscribe("r1/state", stop=stop))  # idle: nothing pushed
    th = threading.Thread(target=consume)
    th.start()
    time.sleep(0.1)
    stop.set()                       # cancel the idle subscription
    th.join(timeout=2.0)
    assert not th.is_alive()         # returned within ~1s, did not hang
    assert result["items"] == []
