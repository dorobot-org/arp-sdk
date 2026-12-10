"""ZenohTransport — runs the conformance suite against a vendor node
over a real Zenoh peer-mode network transport.

Spawns ``dora run <generated-yaml>`` containing the vendor node +
zenoh_bridge_node, and talks to the bridge over Zenoh keyexpressions
scoped per-robot (``robot/<robot_id>/*``). See
``arp_sdk.conformance.zenoh_bridge_node.node.ZenohBridgeNode`` for
the keyexpression layout.

Loopback-only config (no multicast, no gossip) so conformance runs do
not see traffic from other Zenoh sessions on the LAN. The harness
LISTENS on a free loopback port; the bridge CONNECTS to that port
(via ``ZENOH_CONNECT_ENDPOINTS``).

Subscribe-before-publish: the harness subscribes to all four output
streams (cmd/response, capabilities, state, safety_event) BEFORE
spawning the dora subprocess, so the vendor's first capabilities
advert (published on vendor start()) is not lost.

Synthesizes a spec §6.1/§9 TARGET_MISMATCH response when ``send()``
times out and the envelope's ``target`` does not match this node —
matches DoraTransport's behaviour, since vendor nodes silently drop
foreign-target requests.

ZenohTransport conforms to ``arp_sdk.conformance.transport.Transport``
structurally (send + subscribe). It is a context manager: ``__enter__``
opens the zenoh session, sets up subscribers, spawns dora; ``__exit__``
tears all of those down.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
import subprocess
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Optional

import zenoh

logger = logging.getLogger(__name__)


class TransportTimeoutError(Exception):
    """Raised when ``send()`` times out without a synthesizable response.

    Per the Transport Protocol docstring (transport.py), implementations
    MUST raise a transport-specific TimeoutError subclass when no
    response arrives within the configured timeout. ZenohTransport
    synthesizes a spec §9 TARGET_MISMATCH response for foreign-target
    sends (vendor nodes silently drop foreign-target requests); all
    other timeouts surface here.
    """


def _now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _free_loopback_port() -> int:
    """Allocate a free loopback port via the ephemeral-range trick.

    There is a tiny race between ``close()`` and the next bind, but it
    is acceptable for local conformance — the conformance run owns the
    only zenoh listener on its loopback at the time.
    """
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    finally:
        s.close()


def _build_zenoh_config(
    *,
    listen_endpoint: str = "",
    connect_endpoints: Optional[list[str]] = None,
) -> zenoh.Config:
    """Loopback-only zenoh config — no multicast, no gossip.

    Mirrors ``zenoh_bridge_node._build_zenoh_config`` but configured
    via call args (the bridge reads env vars; the harness sets them
    in code).
    """
    conf_json = json.dumps({
        "scouting": {
            "multicast": {"enabled": False},
            "gossip": {"enabled": False},
        },
        "listen": {
            "endpoints": [listen_endpoint] if listen_endpoint else [],
        },
        "connect": {"endpoints": connect_endpoints or []},
    })
    return zenoh.Config.from_json5(conf_json)


def _list_child_pids(parent_pid: int) -> list[int]:
    """Return all PIDs whose ppid is ``parent_pid``.

    Used by the dora subprocess shutdown path to find driver_node /
    vendor_node processes that the dora daemon forked in their own
    sessions. Returns an empty list on any error. Matches the
    DoraTransport helper.
    """
    try:
        result = subprocess.run(
            ["ps", "-o", "pid=,ppid=", "-A"],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
    except Exception:
        return []
    pids: list[int] = []
    for line in result.stdout.splitlines():
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
        except ValueError:
            continue
        if ppid == parent_pid:
            pids.append(pid)
    return pids


def _wait_pids_gone(pids: list[int], *, deadline_s: float) -> None:
    """Poll until none of ``pids`` exist or ``deadline_s`` elapses."""
    deadline = time.monotonic() + deadline_s
    while time.monotonic() < deadline:
        alive = False
        for pid in pids:
            try:
                os.kill(pid, 0)
                alive = True
                break
            except (ProcessLookupError, PermissionError, OSError):
                continue
        if not alive:
            return
        time.sleep(0.05)


# Per-zenoh-suffix -> conformance stream name surfaced to ``subscribe()``.
_SUFFIX_TO_STREAM: dict[str, str] = {
    "capabilities": "robot.capabilities",
    "state": "robot.state",
    "safety_event": "robot.safety_event",
}


class ZenohTransport:
    """Conformance Transport that runs the suite against a real
    Zenoh-peered dora dataflow."""

    SETTLE_DELAY_S: float = 2.0
    """Seconds to wait after spawning the dora subprocess so the bridge
    can complete its zenoh init + connect back to us before we start
    sending. Empirically sufficient on the bring-up hardware; tune in
    Task 4.3 if necessary."""

    def __init__(
        self,
        *,
        dataflow_yaml_path: str,
        target: str,
        heartbeat_timeout_ms: int = 1000,
        send_timeout_s: float = 10.0,
        invalid_params_probe: Optional[Callable[[], tuple[str, dict]]] = None,
        harness_listen_port: Optional[int] = None,
        dora_executable: str = "dora",
        settle_delay_s: Optional[float] = None,
    ) -> None:
        self._dataflow_yaml_path = dataflow_yaml_path
        self._target = target
        self._heartbeat_timeout_ms = int(heartbeat_timeout_ms)
        self._send_timeout_s = float(send_timeout_s)
        self._dora_executable = dora_executable
        self._settle_delay_s = (
            float(settle_delay_s) if settle_delay_s is not None
            else self.SETTLE_DELAY_S
        )

        # Allocate the listen port at construction time so callers can
        # read it (e.g. to write the dataflow YAML that needs the same
        # endpoint as ZENOH_CONNECT_ENDPOINTS).
        self._listen_port = (
            int(harness_listen_port) if harness_listen_port is not None
            else _free_loopback_port()
        )
        self._key_prefix = f"robot/{self._target}"

        # Zenoh + subprocess handles.
        self._session: Optional[zenoh.Session] = None
        self._subs: list[Any] = []
        self._cmd_request_pub: Optional[Any] = None
        self._proc: Optional[subprocess.Popen] = None

        # send() bookkeeping.
        self._responses: dict[str, dict] = {}
        self._response_events: dict[str, threading.Event] = {}
        self._lock = threading.Lock()
        # subscribe() buffers — populated by the zenoh subscriber callbacks.
        self._streams: dict[str, list[dict]] = defaultdict(list)

        # Lifecycle / EnvelopeSuite plugin extension points (matches
        # DoraTransport's shape — build_zenoh_transport factories in
        # the next dispatch set vendor-specific hooks).
        self.lifecycle_state: dict[str, Any] = {"shutdown_applied": False}
        if invalid_params_probe is not None:
            self.invalid_params_probe = invalid_params_probe

        # Default lifecycle hooks bound to self so LifecycleSuite's
        # getattr(transport, "simulate_*", None) finds callables.
        self.simulate_pre_heartbeat_tick = self._default_simulate_pre_heartbeat_tick
        self.simulate_deadman_timeout = self._default_simulate_deadman_timeout
        self.simulate_shutdown = self._default_simulate_shutdown

    # ---- public introspection ----

    @property
    def harness_listen_endpoint(self) -> str:
        """The Zenoh endpoint string the harness listens on.

        Use this to populate the bridge's ZENOH_CONNECT_ENDPOINTS env
        when generating the dataflow YAML.
        """
        return f"tcp/127.0.0.1:{self._listen_port}"

    @property
    def key_prefix(self) -> str:
        return self._key_prefix

    # ---- context manager ----

    def __enter__(self) -> "ZenohTransport":
        self._open_session_and_subscribers()
        self._spawn_dora_subprocess()
        # Brief settling time so the bridge can boot, open its zenoh
        # session, and connect back to us. Without this, early sends can
        # land before the bridge's cmd_request subscriber is wired.
        time.sleep(self._settle_delay_s)
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._shutdown()

    # ---- Transport Protocol ----

    def send(self, envelope: dict[str, Any]) -> dict[str, Any]:
        """Publish ``envelope`` on cmd/request; block until matching response.

        Per spec §6.1 + §9: vendor nodes silently drop foreign-target
        requests (no cmd_response is emitted). When the configured
        target does not match the envelope's target AND we time out
        waiting for a response, this transport synthesizes a
        TARGET_MISMATCH response so the suite sees the spec-canonical
        shape.

        Raises ``TransportTimeoutError`` on timeout when target matches.
        """
        req_id = envelope.get("request_id") or ""
        if not req_id:
            req_id = f"zenoh-transport-{uuid.uuid4()}"
            envelope = {**envelope, "request_id": req_id}

        event = threading.Event()
        with self._lock:
            self._response_events[req_id] = event

        self._publish_cmd_request(envelope)
        signaled = event.wait(self._send_timeout_s)
        with self._lock:
            self._response_events.pop(req_id, None)
            response = self._responses.pop(req_id, None)

        if signaled and response is not None:
            return response

        # Timed out. Per §6.1, foreign-target sends silently drop —
        # synthesize the spec response.
        if envelope.get("target") != self._target:
            return {
                "envelope_version": "1.0",
                "spec_version": envelope.get("spec_version", "1.0.0"),
                "request_id": req_id,
                "ok": False,
                "code": "TARGET_MISMATCH",
                "msg": (
                    f"envelope target {envelope.get('target')!r} does not "
                    f"match node {self._target!r}"
                ),
                "ts": _now_iso(),
                "data": {},
            }
        raise TransportTimeoutError(
            f"no cmd_response for request_id={req_id!r} "
            f"within {self._send_timeout_s}s"
        )

    def subscribe(self, stream: str) -> Iterator[dict[str, Any]]:
        """Yield a stable snapshot of buffered messages for ``stream``.

        The snapshot is taken at call time so the iterator is stable
        even if the zenoh callback thread appends more messages
        during iteration.
        """
        with self._lock:
            snapshot = list(self._streams.get(stream, []))
        for msg in snapshot:
            yield msg

    # ---- lifecycle hooks (LifecycleSuite plugin extension) ----

    def _default_simulate_pre_heartbeat_tick(self) -> None:
        """Wait long enough for the vendor watchdog worker to tick.

        Same shape as DoraTransport: vendor watchdog is typically 10 Hz;
        one full ``heartbeat_timeout_ms`` period is enough for at least
        one tick to fire (the suite then asserts no deadman_timeout was
        published).
        """
        time.sleep(self._heartbeat_timeout_ms / 1000.0)

    def _default_simulate_deadman_timeout(self) -> None:
        """No-op default; build_zenoh_transport factories override.

        The generic default cannot send a motion verb (vendor-specific).
        Next dispatch supplies real hooks per vendor; the default just
        waits in case the suite's preceding heartbeat is enough.
        """
        time.sleep(self._heartbeat_timeout_ms / 1000.0 * 2.0)

    def _default_simulate_shutdown(self) -> None:
        """Mark lifecycle_state. No control-message channel here —
        shutdown is enacted by tearing down the dora subprocess in
        __exit__; tests typically check ``lifecycle_state`` only.
        """
        self.lifecycle_state["shutdown_applied"] = True

    # ---- zenoh session + subscribers ----

    def _open_session_and_subscribers(self) -> None:
        """Open the zenoh session and subscribe BEFORE spawning dora.

        Subscribe-before-publish: the vendor publishes its capabilities
        advert on start(), which runs as soon as dora boots the vendor
        node. If our subscriber isn't ready when that publish happens
        the advert is lost and LifecycleSuite fails.

        Also declares the cmd/request publisher so ``send()`` does not
        need to lazily declare it on first call.
        """
        endpoint = self.harness_listen_endpoint
        conf = _build_zenoh_config(listen_endpoint=endpoint)
        self._session = zenoh.open(conf)
        logger.info("ZenohTransport listening on %s", endpoint)

        # Stream subscribers: route into per-stream buffers.
        def _make_stream_handler(stream_name: str) -> Callable[[Any], None]:
            def _on(sample: Any) -> None:
                try:
                    envelope = json.loads(
                        sample.payload.to_bytes().decode("utf-8")
                    )
                except Exception:
                    logger.exception(
                        "ZenohTransport: decode failed on %s", stream_name
                    )
                    return
                with self._lock:
                    self._streams[stream_name].append(envelope)
            return _on

        for suffix, stream_name in _SUFFIX_TO_STREAM.items():
            key = f"{self._key_prefix}/{suffix}"
            sub = self._session.declare_subscriber(
                key, _make_stream_handler(stream_name)
            )
            self._subs.append(sub)

        # cmd_response subscriber: route to per-request-id slots.
        def _on_response(sample: Any) -> None:
            try:
                envelope = json.loads(
                    sample.payload.to_bytes().decode("utf-8")
                )
            except Exception:
                logger.exception(
                    "ZenohTransport: cmd_response decode failed"
                )
                return
            req_id = envelope.get("request_id", "")
            with self._lock:
                self._responses[req_id] = envelope
                event = self._response_events.get(req_id)
            if event is not None:
                event.set()

        sub = self._session.declare_subscriber(
            f"{self._key_prefix}/cmd/response", _on_response
        )
        self._subs.append(sub)

        # Publisher for cmd/request.
        self._cmd_request_pub = self._session.declare_publisher(
            f"{self._key_prefix}/cmd/request"
        )

    def _publish_cmd_request(self, envelope: dict[str, Any]) -> None:
        """Serialize envelope as JSON bytes; PUT on cmd/request."""
        if self._cmd_request_pub is None:
            raise RuntimeError("zenoh session not opened")
        self._cmd_request_pub.put(
            json.dumps(envelope).encode("utf-8")
        )

    # ---- dora subprocess lifecycle ----

    def _spawn_dora_subprocess(self) -> None:
        """Launch ``dora run <yaml>``; the dataflow YAML wires the
        bridge with ZENOH_CONNECT_ENDPOINTS=our listen endpoint.

        Spawns in its own process group (start_new_session=True) so
        _shutdown() can deliver signals to the whole group via
        process-group teardown logic (mirrors DoraTransport).
        """
        env = dict(os.environ)
        # Defensive: also expose ZENOH_CONNECT_ENDPOINTS through env in
        # case the YAML omits it. The YAML is authoritative; this is
        # belt-and-braces.
        env["ZENOH_CONNECT_ENDPOINTS"] = self.harness_listen_endpoint
        self._proc = subprocess.Popen(
            [self._dora_executable, "run", self._dataflow_yaml_path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            start_new_session=True,
        )
        logger.info(
            "spawned dora subprocess pid=%s yaml=%s",
            self._proc.pid,
            self._dataflow_yaml_path,
        )

    def _shutdown(self) -> None:
        """Tear down zenoh subscribers/publishers/session + dora
        subprocess. Idempotent."""
        # Close zenoh first so the bridge gets a clean session drop
        # (its publishers' PUTs become no-ops once peering is severed).
        for sub in self._subs:
            try:
                sub.undeclare()
            except Exception:
                logger.debug("zenoh subscriber undeclare failed", exc_info=True)
        self._subs.clear()
        if self._cmd_request_pub is not None:
            try:
                self._cmd_request_pub.undeclare()
            except Exception:
                logger.debug(
                    "zenoh cmd_request publisher undeclare failed",
                    exc_info=True,
                )
            self._cmd_request_pub = None
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                logger.exception("zenoh session close failed")
            self._session = None

        # Reap dora subprocess + grandchildren. Observed on dora 0.2.1:
        # the embedded daemon spawns each node in its own session (setsid),
        # so process-group signalling on the wrapper does NOT cascade; we
        # find daemon-forked children by ppid lookup. Not re-verified on
        # 1.0.1, and harmless if it no longer applies. Mirrors
        # DoraTransport._shutdown.
        if self._proc is not None:
            try:
                child_pids = _list_child_pids(self._proc.pid)
                for pid in child_pids:
                    try:
                        os.kill(pid, signal.SIGTERM)
                    except (ProcessLookupError, PermissionError, OSError):
                        pass
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    for pid in child_pids + _list_child_pids(self._proc.pid):
                        try:
                            os.kill(pid, signal.SIGKILL)
                        except (ProcessLookupError, PermissionError, OSError):
                            pass
                    self._proc.kill()
                    self._proc.wait(timeout=2.0)
                _wait_pids_gone(child_pids, deadline_s=2.0)
                for pid in _list_child_pids(self._proc.pid) + child_pids:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError, OSError):
                        pass
            except Exception:
                logger.exception("failed to terminate dora subprocess")
            self._proc = None
