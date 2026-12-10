import contextlib
import json
import socket
import threading

import pytest

from arp_sdk.transport import TransportTimeout, TransportError
from arp_sdk.fleet._ws_transport import WsTransport


@contextlib.contextmanager
def scripted_server(handler):
    """Run a websockets.sync server on an ephemeral port; `handler(conn)` is
    called per connection (conn.recv()/send())."""
    from websockets.sync.server import serve
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    server = serve(handler, "127.0.0.1", port)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        yield f"ws://127.0.0.1:{port}"
    finally:
        server.shutdown()


def _echo_heartbeat(conn):
    for message in conn:
        frame = json.loads(message)
        if frame["t"] == "req":
            conn.send(json.dumps({"t": "res", "ok": True,
                                  "data": {"deadline_ms": 1000},
                                  "request_id": frame["request_id"]}))


def test_send_correlates_and_returns_response():
    with scripted_server(_echo_heartbeat) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        try:
            resp = t.send({"t_unused": 0, "verb": "robot.heartbeat", "target": "r1",
                           "request_id": "q1"}, timeout_s=2.0)
            assert resp["ok"] is True and resp["request_id"] == "q1"
            assert resp["data"] == {"deadline_ms": 1000}
        finally:
            t.close()


def test_send_times_out_without_reply():
    def silent(conn):
        for _ in conn:
            pass  # never replies
    with scripted_server(silent) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        try:
            with pytest.raises(TransportTimeout):
                t.send({"verb": "v", "target": "r1", "request_id": "q2"}, timeout_s=0.1)
        finally:
            t.close()


def test_err_frame_becomes_ok_false_response():
    def err_server(conn):
        for message in conn:
            f = json.loads(message)
            conn.send(json.dumps({"t": "err", "code": "AUTHZ_DENIED", "msg": "nope",
                                  "request_id": f["request_id"]}))
    with scripted_server(err_server) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        try:
            resp = t.send({"verb": "v", "target": "r1", "request_id": "q3"}, timeout_s=2.0)
            assert resp["ok"] is False and resp["code"] == "AUTHZ_DENIED"
        finally:
            t.close()


def test_connect_refused_raises_transport_error():
    # nothing listening on this port
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    t = WsTransport(f"ws://127.0.0.1:{port}", token="tok")
    with pytest.raises(TransportError):
        t.connect()


def test_close_unblocks_pending_send():
    def silent(conn):
        for _ in conn:
            pass
    with scripted_server(silent) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        result = {}
        def do_send():
            try:
                t.send({"verb": "v", "target": "r1", "request_id": "q4"}, timeout_s=5.0)
                result["ok"] = True
            except TransportError as e:
                result["err"] = type(e).__name__
        th = threading.Thread(target=do_send); th.start()
        import time; time.sleep(0.1)
        t.close()                       # must wake the blocked send
        th.join(timeout=2.0)
        assert not th.is_alive()
        assert "err" in result          # send raised TransportError, didn't hang


def _stream_server(conn):
    for message in conn:
        f = json.loads(message)
        if f["t"] == "sub":
            for i in range(3):
                conn.send(json.dumps({"t": "msg", "sub_id": f["sub_id"],
                                      "envelope": {"seq": i}}))
            conn.send(json.dumps({"t": "end", "sub_id": f["sub_id"]}))


def test_subscribe_yields_then_ends():
    with scripted_server(_stream_server) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        try:
            got = [env["seq"] for env in t.subscribe("r1/state")]
            assert got == [0, 1, 2]     # stops on the end frame
        finally:
            t.close()


def test_subscribe_idle_timeout_stops():
    def quiet(conn):
        for _ in conn:
            pass  # never sends stream data
    with scripted_server(quiet) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        try:
            got = list(t.subscribe("r1/state", timeout_s=0.1))
            assert got == []            # idle timeout ends the iterator
        finally:
            t.close()


def test_subscribe_accepts_stop_kwarg():
    # Regression: FleetClient._subscribe_stream always passes stop=; the Transport
    # Protocol declares subscribe(stream, *, timeout_s=None, stop=None). WsTransport
    # previously omitted `stop`, so ALL streaming over WebSocket raised TypeError.
    with scripted_server(_stream_server) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        try:
            stop = threading.Event()
            got = [env["seq"] for env in t.subscribe("r1/state", stop=stop)]
            assert got == [0, 1, 2]
        finally:
            t.close()


def test_subscribe_stop_ends_continuous_stream_promptly():
    # A never-ending stream (no `end` frame) with no idle timeout must still
    # terminate promptly when the per-subscription stop event is set.
    def continuous(conn):
        for message in conn:
            f = json.loads(message)
            if f["t"] == "sub":
                i = 0
                with contextlib.suppress(Exception):
                    while True:
                        conn.send(json.dumps({"t": "msg", "sub_id": f["sub_id"],
                                              "envelope": {"seq": i}}))
                        i += 1
                        import time; time.sleep(0.05)
    with scripted_server(continuous) as url:
        t = WsTransport(url, token="tok")
        t.connect()
        try:
            stop = threading.Event()
            out = []
            def drain():
                for env in t.subscribe("r1/state", stop=stop):   # timeout_s=None: would block forever
                    out.append(env)
            th = threading.Thread(target=drain); th.start()
            import time; time.sleep(0.3)
            stop.set()                       # cancel this subscription
            th.join(timeout=2.0)
            assert not th.is_alive()         # returned promptly, did not hang
            assert len(out) >= 1
        finally:
            t.close()


def test_ws_transport_exported():
    from arp_sdk.fleet import WsTransport as Exported
    assert Exported is WsTransport
