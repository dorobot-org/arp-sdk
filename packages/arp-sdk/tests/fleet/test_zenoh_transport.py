# tests/fleet/test_zenoh_transport.py
import json
import threading
import time
from unittest.mock import MagicMock, patch
import pytest

from arp_sdk.transport import TransportTimeout
from arp_sdk.fleet._zenoh_transport import ZenohTransport


def _sample(payload: dict) -> MagicMock:
    s = MagicMock()
    s.payload.to_bytes.return_value = json.dumps(payload).encode("utf-8")
    return s


def _mock_session():
    """A mock zenoh Session capturing declared subscriber callbacks by key."""
    session = MagicMock()
    callbacks = {}
    def declare_subscriber(key, cb):
        callbacks[key.split("/")[-1]] = cb
        return MagicMock()
    session.declare_subscriber.side_effect = declare_subscriber
    session.declare_publisher.return_value = MagicMock()
    return session, callbacks


def test_connect_subscribes_to_both_key_shapes_and_declares_publisher():
    """Four streams x two key shapes.

    A deployment may publish on `robot/<suffix>` or, as the conformance zenoh
    bridge does, on `robot/<robot_id>/<suffix>`. Subscribing to only the first
    is why a client pointed at a live robot saw nothing -- and saw it silently,
    since a subscription matching no key looks exactly like a robot that is not
    publishing.
    """
    session, _ = _mock_session()
    with patch("zenoh.open", return_value=session):
        t = ZenohTransport.from_endpoint(zenoh_endpoint="tcp/127.0.0.1:7447",
                                         key_prefix="robot")
        t.connect()
    assert session.declare_subscriber.call_count == 8
    patterns = {c.args[0] for c in session.declare_subscriber.call_args_list}
    for suffix in ("capabilities", "cmd/response", "state", "safety_event"):
        assert f"robot/{suffix}" in patterns
        assert f"robot/*/{suffix}" in patterns
    session.declare_publisher.assert_called_once()

def test_send_matches_response_by_request_id():
    session, callbacks = _mock_session()
    pub = session.declare_publisher.return_value
    with patch("zenoh.open", return_value=session):
        t = ZenohTransport.from_endpoint(zenoh_endpoint="tcp/127.0.0.1:7447",
                                         key_prefix="robot")
        t.connect()
        # when a request is published, fire the matching cmd/response callback
        def on_put(payload):
            env = json.loads(payload.decode("utf-8"))
            callbacks["response"](_sample(
                {"request_id": env["request_id"], "ok": True, "data": {"x": 1}}))
        pub.put.side_effect = on_put
        resp = t.send({"verb": "robot.heartbeat", "target": "r1",
                       "request_id": "req-1"}, timeout_s=1.0)
    assert resp["ok"] is True and resp["request_id"] == "req-1"

def test_send_times_out_without_response():
    session, _ = _mock_session()
    with patch("zenoh.open", return_value=session):
        t = ZenohTransport.from_endpoint(zenoh_endpoint="tcp/127.0.0.1:7447",
                                         key_prefix="robot")
        t.connect()
        with pytest.raises(TransportTimeout):
            t.send({"verb": "v", "target": "r1", "request_id": "req-2"},
                   timeout_s=0.05)

def test_capabilities_and_state_streams_demux_by_source():
    session, callbacks = _mock_session()
    with patch("zenoh.open", return_value=session):
        t = ZenohTransport.from_endpoint(zenoh_endpoint="tcp/127.0.0.1:7447",
                                         key_prefix="robot")
        t.connect()
        callbacks["capabilities"](_sample({"robot_id": "r1", "vendor": "x"}))
        callbacks["state"](_sample({"source": "r1", "seq": 7}))
        caps = list(t.subscribe("capabilities", timeout_s=0.05))
        st = list(t.subscribe("r1/state", timeout_s=0.05))
    assert caps == [{"robot_id": "r1", "vendor": "x"}]
    assert st == [{"source": "r1", "seq": 7}]

def test_close_ends_subscribe_iterator():
    session, _ = _mock_session()
    with patch("zenoh.open", return_value=session):
        t = ZenohTransport.from_endpoint(zenoh_endpoint="tcp/127.0.0.1:7447",
                                         key_prefix="robot")
        t.connect()
        out = []
        th = threading.Thread(
            target=lambda: out.extend(t.subscribe("capabilities")), daemon=True)
        th.start()
        time.sleep(0.05)
        t.close()
        th.join(timeout=1.0)
    assert not th.is_alive()
