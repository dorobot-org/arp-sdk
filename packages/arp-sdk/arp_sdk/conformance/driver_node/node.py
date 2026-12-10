"""open-robot-conformance-driver — bridges a Unix domain socket to a dora dataflow.

Used by arp_sdk.conformance.transports.dora_transport.DoraTransport to
inject cmd_request envelopes and capture cmd_response + stream events from
a vendor node running in a real dora dataflow.

Protocol: line-delimited JSON over a Unix domain socket; one client at a
time. See module docstring in transports/dora_transport.py for the full
spec. Summary:

  Transport -> driver:
    {"kind": "send", "request_id": <id>, "envelope": {...}}
    {"kind": "shutdown"}

  driver -> Transport:
    {"kind": "ready"}
    {"kind": "response",  "request_id": <id>, "envelope": {...}}
    {"kind": "stream",    "stream": <name>,   "envelope": {...}}

Dora input ports translate to stream names as follows:
    capabilities  -> robot.capabilities
    state         -> robot.state
    safety_event  -> robot.safety_event

cmd_response inputs are matched back to the originating send by the
envelope's request_id and emitted as {"kind": "response"} messages.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import threading
from typing import Any, Optional

import pyarrow as pa

logger = logging.getLogger(__name__)


# Dora input port -> stream name surfaced to the conformance Transport.
# Kept module-level so unit tests can assert the mapping without touching
# instance state.
_PORT_TO_STREAM: dict[str, str] = {
    "capabilities": "robot.capabilities",
    "state": "robot.state",
    "safety_event": "robot.safety_event",
}


class ConformanceDriverNode:
    """Holds socket lifecycle + pending-request tracking.

    The class is mostly state; ``main`` drives the dora event loop. Tests
    instantiate the class directly and exercise ``handle_dora_event`` /
    ``handle_control_message`` against a recording stub for the dora node
    + an in-memory file-like socket.
    """

    DEFAULT_SOCKET_PATH = "/tmp/open-robot-conformance-control.sock"
    SOCKET_ENV_VAR = "CONFORMANCE_CONTROL_SOCKET"

    def __init__(self) -> None:
        self._sock_path: str = os.environ.get(
            self.SOCKET_ENV_VAR, self.DEFAULT_SOCKET_PATH
        )
        self._sock_server: Optional[socket.socket] = None
        self._client_conn: Optional[socket.socket] = None
        # Serialize writes to the client. Reads happen on a single thread,
        # but send_to_client can be called from both the dora event loop and
        # the socket reader thread (e.g. for the initial "ready" message).
        self._client_lock = threading.Lock()
        # In-flight sends keyed by request_id. Used purely for diagnostics
        # (orphaned cmd_responses are still forwarded; this lets us log).
        self._pending: dict[str, dict] = {}
        self._pending_lock = threading.Lock()
        self._stop_event = threading.Event()

    # ---- public introspection (used by tests) ----

    @property
    def socket_path(self) -> str:
        return self._sock_path

    @property
    def stop_event(self) -> threading.Event:
        return self._stop_event

    # ---- socket lifecycle ----

    def open_socket(self) -> None:
        """Create the Unix domain socket server. Idempotent.

        Stale socket files from prior crashed runs are unlinked first.
        """
        if self._sock_server is not None:
            return
        try:
            os.unlink(self._sock_path)
        except FileNotFoundError:
            pass
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(self._sock_path)
        sock.listen(1)
        self._sock_server = sock
        logger.info("ConformanceDriverNode listening on %s", self._sock_path)

    def accept_client(self) -> None:
        """Block until a single client connects, then send the ready signal."""
        if self._sock_server is None:
            raise RuntimeError("open_socket() must be called before accept_client()")
        conn, _ = self._sock_server.accept()
        self._client_conn = conn
        logger.info("ConformanceDriverNode accepted control client")
        self.send_to_client({"kind": "ready"})

    def attach_client(self, client_conn: Any) -> None:
        """Test seam: bypass accept() and attach a pre-made socket-like object.

        ``client_conn`` need only implement ``sendall(bytes)`` (and, for the
        reader thread, ``makefile('r')``). Used by unit tests to avoid
        opening real Unix domain sockets.
        """
        self._client_conn = client_conn

    def close(self) -> None:
        """Tear down the client connection and server socket. Idempotent."""
        if self._client_conn is not None:
            try:
                self._client_conn.close()
            except Exception:
                logger.exception("failed to close control client")
            self._client_conn = None
        if self._sock_server is not None:
            try:
                self._sock_server.close()
            except Exception:
                logger.exception("failed to close socket server")
            self._sock_server = None
        try:
            os.unlink(self._sock_path)
        except (FileNotFoundError, OSError):
            pass

    # ---- protocol — driver -> client ----

    def send_to_client(self, msg: dict) -> None:
        """Write a single JSON line to the connected client. Thread-safe.

        If the client has disconnected (BrokenPipeError), the connection is
        cleared so subsequent sends silently drop rather than crashing the
        dora event loop.
        """
        if self._client_conn is None:
            return
        line = (json.dumps(msg) + "\n").encode("utf-8")
        with self._client_lock:
            try:
                self._client_conn.sendall(line)
            except (BrokenPipeError, OSError):
                logger.warning("client disconnected during send")
                self._client_conn = None

    # ---- protocol — client -> driver ----

    def handle_control_message(self, msg: dict, dora_node: Any) -> None:
        """Dispatch one parsed JSON message from the control socket."""
        kind = msg.get("kind")
        if kind == "send":
            envelope = msg.get("envelope") or {}
            req_id = msg.get("request_id") or envelope.get("request_id", "")
            if req_id:
                with self._pending_lock:
                    self._pending[req_id] = msg
            # Forward to dora cmd_request output. dora_node.send_output is
            # documented thread-safe.
            dora_node.send_output(
                "cmd_request",
                pa.array([json.dumps(envelope)]),
            )
        elif kind == "shutdown":
            self._stop_event.set()
        else:
            logger.warning("unknown control message kind: %r", kind)

    def reader_thread(self, dora_node: Any) -> None:
        """Background reader: parse socket lines and dispatch to dora.

        Reads from ``self._client_conn`` using a buffered text-mode file
        wrapper. Exits when the client closes the socket OR ``handle_control_
        message`` sets ``_stop_event`` (shutdown command).
        """
        if self._client_conn is None:
            return
        # makefile('r') gives us readline() that respects \n delimiters.
        # For sockets that doesn't natively support makefile (e.g. test
        # doubles), the test may attach its own file-like.
        f = self._client_conn.makefile("r")
        for line in f:
            if self._stop_event.is_set():
                break
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                logger.exception("invalid JSON on control socket: %r", line)
                continue
            try:
                self.handle_control_message(msg, dora_node)
            except Exception:
                logger.exception("driver_node failed to handle control message")

    # ---- protocol — dora -> client ----

    def handle_dora_event(self, event: dict, dora_node: Any) -> None:
        """Dispatch one dora input event to the connected client.

        cmd_response events are matched by request_id and forwarded as
        ``{"kind": "response"}``. capabilities/state/safety_event events
        are forwarded as ``{"kind": "stream"}`` messages keyed by the
        port-to-stream mapping above. Non-INPUT events are ignored.
        """
        if event.get("type") != "INPUT":
            return
        eid = event.get("id")
        if eid is None:
            return
        envelope = _decode_dora_value(event.get("value"))
        if envelope is None:
            return

        if eid == "cmd_response":
            req_id = envelope.get("request_id", "")
            self.send_to_client({
                "kind": "response",
                "request_id": req_id,
                "envelope": envelope,
            })
            if req_id:
                with self._pending_lock:
                    self._pending.pop(req_id, None)
            return

        stream_name = _PORT_TO_STREAM.get(eid)
        if stream_name is None:
            logger.debug("ignoring dora event on unmapped port %r", eid)
            return
        self.send_to_client({
            "kind": "stream",
            "stream": stream_name,
            "envelope": envelope,
        })


def _decode_dora_value(value: Any) -> Optional[dict]:
    """Decode a dora INPUT event's pyarrow value to a JSON object.

    Returns None on any failure — the caller decides whether to log/drop.
    The vendor reference nodes wrap envelopes as ``pa.array([json.dumps(env)])``,
    so we expect a single-element string array, but we tolerate dict items
    too (some testbeds round-trip differently).
    """
    if value is None:
        return None
    try:
        decoded = value.to_pylist() if hasattr(value, "to_pylist") else list(value)
    except Exception:  # noqa: BLE001 — defensive
        return None
    if not decoded:
        return None
    raw = decoded[0]
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None
    return None


def main() -> None:
    """Dora-rs entry point.

    Sequence:
      1. open Unix domain socket server
      2. construct dora.Node (lazy import — keeps the module Mode-C safe)
      3. accept the single control client + send "ready"
      4. start the socket reader thread
      5. drive the dora event loop, forwarding each INPUT to the client

    Cleanup on exit closes both the client connection and the socket
    server, and unlinks the socket file.
    """
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    driver = ConformanceDriverNode()
    driver.open_socket()
    # Import dora lazily so import-time consumers (e.g. unit tests that
    # only need handle_* methods) do not require dora-rs installed.
    from dora import Node  # noqa: PLC0415
    dora_node = Node()
    driver.accept_client()
    reader = threading.Thread(
        target=driver.reader_thread,
        args=(dora_node,),
        name="conformance-driver-socket-reader",
        daemon=True,
    )
    reader.start()
    try:
        for event in dora_node:
            if driver.stop_event.is_set():
                break
            try:
                driver.handle_dora_event(event, dora_node)
            except Exception:
                logger.exception("driver_node failed on event")
    finally:
        driver.close()


if __name__ == "__main__":
    main()
