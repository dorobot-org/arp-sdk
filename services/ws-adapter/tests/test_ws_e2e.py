"""End-to-end: a remote FleetClient(WsTransport) drives the real 4c WS adapter
(ws_adapter.build_app over a fake fleet) across a real WebSocket via uvicorn."""

import socket
import threading
import time

import pytest
import uvicorn

from robot_gateway import Grant
from open_robot_sdk.fleet import FleetClient, WsTransport
from ws_adapter.config import WsAdapterConfig
from ws_adapter.app import build_legacy_app as build_app


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class _ServerThread:
    def __init__(self, app, port):
        self._server = uvicorn.Server(
            uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def __enter__(self):
        self._thread.start()
        deadline = time.monotonic() + 5.0
        while not self._server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert self._server.started, "uvicorn did not start"
        return self

    def __exit__(self, *exc):
        self._server.should_exit = True
        self._thread.join(timeout=5.0)


def test_remote_fleetclient_discovers_and_invokes_over_ws(fleet, robot):
    robot.responses["robot.heartbeat"] = {"deadline_ms": 1000}
    cfg = WsAdapterConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*", verb_allow=("robot.*", "vendor.*"))],
        rate_per_s=1000, burst=1000)
    app = build_app(cfg, fleet=fleet)
    port = _free_port()
    with _ServerThread(app, port):
        transport = WsTransport(f"ws://127.0.0.1:{port}/ws", token="t")
        with FleetClient(transport=transport) as remote:
            assert remote.wait_for_robots([robot.robot_id], timeout_s=3.0)   # capabilities stream
            data = remote[robot.robot_id].invoke("robot.heartbeat")           # req/res
            assert data == {"deadline_ms": 1000}
    # both robot.heartbeat calls landed on the fake robot through the gateway
    assert robot.calls_for("robot.heartbeat")


def test_remote_fleetclient_streams_state_over_ws(fleet, robot):
    # Regression: subscribe_state over a real WsTransport. FleetClient passes
    # stop= into Transport.subscribe; a WsTransport missing that kwarg broke ALL
    # WS streaming (the invoke-only e2e above never caught it).
    robot.set_state_items([{"source": robot.robot_id, "seq": i} for i in range(3)])
    cfg = WsAdapterConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*", verb_allow=("robot.*", "vendor.*"))],
        rate_per_s=1000, burst=1000)
    app = build_app(cfg, fleet=fleet)
    port = _free_port()
    with _ServerThread(app, port):
        transport = WsTransport(f"ws://127.0.0.1:{port}/ws", token="t")
        with FleetClient(transport=transport) as remote:
            assert remote.wait_for_robots([robot.robot_id], timeout_s=3.0)
            seqs = [s["seq"] for s in remote[robot.robot_id].subscribe_state(timeout_s=2.0)]
    assert seqs == [0, 1, 2]


def test_bad_bearer_connect_fails(fleet):
    from open_robot_sdk.transport import TransportError
    cfg = WsAdapterConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*", verb_allow=("robot.*",))],
        rate_per_s=1000, burst=1000)
    app = build_app(cfg, fleet=fleet)
    port = _free_port()
    with _ServerThread(app, port):
        with pytest.raises(TransportError):
            WsTransport(f"ws://127.0.0.1:{port}/ws", token="WRONG").connect()
