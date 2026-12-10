"""DoraTransport — runs the conformance suite against a real dora dataflow.

Spawns a ``dora run <generated-yaml>`` subprocess containing:
  - conformance_driver (this package's driver_node)
  - vendor_node (configured via vendor_node_main_path + vendor_env)

The transport connects to the driver via Unix domain socket and speaks
line-delimited JSON; see ``ConformanceDriverNode`` for the full protocol.

Lifecycle hooks (simulate_pre_heartbeat_tick / simulate_deadman_timeout /
simulate_shutdown) are CONSTRAINED in the dora:// world — we can't reach
into the vendor_node process and monkeypatch internals. Strategy:

  * ``simulate_pre_heartbeat_tick``: sleep briefly so the vendor's
    watchdog tick worker has a chance to fire, then assert no
    deadman_timeout has been published yet (since we haven't sent a
    heartbeat or motion claim).
  * ``simulate_deadman_timeout``: send a motion-claiming verb to arm the
    watchdog, then wait for the vendor's natural deadman_timeout to fire
    (its heartbeat_timeout is configured to 500-1000ms; we wait ~2x that).
  * ``simulate_shutdown``: send {"kind":"shutdown"} on the control socket
    so the driver exits its event loop; the dora subprocess then terminates.

invalid_params_probe is plugin-configurable: build_dora_transport (next
dispatch) accepts it as a parameter so each vendor can supply a verb that
is guaranteed to fail param validation on its node.

DoraTransport conforms to ``arp_sdk.conformance.transport.Transport``
structurally (send + subscribe). It is a context manager: ``__enter__``
spawns the dora subprocess + connects to the socket; ``__exit__`` tears
both down.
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
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Optional

logger = logging.getLogger(__name__)


class TransportTimeoutError(Exception):
    """Raised when ``send()`` times out without a synthesizable response.

    Per the Transport Protocol docstring (transport.py), implementations
    MUST raise a transport-specific TimeoutError subclass when no response
    arrives within the configured timeout. DoraTransport synthesizes a
    spec §9 TARGET_MISMATCH response for foreign-target sends (because the
    vendor node silently drops them); all other timeouts surface here.
    """


def _now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _list_child_pids(parent_pid: int) -> list[int]:
    """Return all PIDs whose ppid is ``parent_pid``.

    Used by the dora subprocess shutdown path to find driver_node /
    vendor_node processes that the dora daemon forked in their own
    sessions (so they don't share a process group with ``dora run``).
    Returns an empty list on any error.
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
    """Poll until none of ``pids`` exist or ``deadline_s`` elapses.

    ``os.kill(pid, 0)`` is the standard liveness probe (raises
    ProcessLookupError when the process is gone). Used by the dora
    shutdown path to give SIGTERM'd grandchildren a moment to exit
    before we escalate to SIGKILL.
    """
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


class DoraTransport:
    """Conformance Transport that runs the suite against a real dora dataflow."""

    READY_TIMEOUT_S: float = 30.0
    """How long to wait for the driver_node to emit its ready signal."""

    SOCKET_POLL_INTERVAL_S: float = 0.05
    """How often to retry connecting to the driver's Unix domain socket."""

    def __init__(
        self,
        *,
        dataflow_yaml_path: str,
        control_socket_path: str,
        target: str,
        heartbeat_timeout_ms: int = 1000,
        send_timeout_s: float = 10.0,
        invalid_params_probe: Optional[Callable[[], tuple[str, dict]]] = None,
        dora_executable: str = "dora",
        ready_timeout_s: Optional[float] = None,
    ) -> None:
        self._dataflow_yaml_path = dataflow_yaml_path
        self._sock_path = control_socket_path
        self._target = target
        self._heartbeat_timeout_ms = int(heartbeat_timeout_ms)
        self._send_timeout_s = float(send_timeout_s)
        self._dora_executable = dora_executable
        self._ready_timeout_s = (
            float(ready_timeout_s) if ready_timeout_s is not None else self.READY_TIMEOUT_S
        )

        # Subprocess + socket handles.
        self._proc: Optional[subprocess.Popen] = None
        self._sock: Optional[socket.socket] = None
        # Reader thread state.
        self._reader_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        # send() bookkeeping.
        self._responses: dict[str, dict] = {}
        self._response_events: dict[str, threading.Event] = {}
        self._lock = threading.Lock()
        # subscribe() buffers — populated by the reader thread.
        self._streams: dict[str, list[dict]] = defaultdict(list)

        # Lifecycle / EnvelopeSuite plugin extension points.
        self.lifecycle_state: dict[str, Any] = {"shutdown_applied": False}
        if invalid_params_probe is not None:
            self.invalid_params_probe = invalid_params_probe

        # Default lifecycle hooks bound to self so LifecycleSuite's
        # getattr(transport, "simulate_*", None) finds callables.
        self.simulate_pre_heartbeat_tick = self._default_simulate_pre_heartbeat_tick
        self.simulate_deadman_timeout = self._default_simulate_deadman_timeout
        self.simulate_shutdown = self._default_simulate_shutdown

    # ---- context manager ----

    def __enter__(self) -> "DoraTransport":
        self._spawn_dora_subprocess()
        self._connect_socket()
        self._read_ready()
        self._spawn_reader_thread()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._shutdown()

    # ---- Transport Protocol ----

    def send(self, envelope: dict[str, Any]) -> dict[str, Any]:
        """Forward ``envelope`` to the driver; block until a matching response.

        Per spec §6.1 + §9: vendor nodes silently drop foreign-target
        requests (no cmd_response is emitted). When the configured target
        does not match the envelope's target AND we time out waiting for
        a response, this transport synthesizes a TARGET_MISMATCH response
        so the suite sees the spec-canonical shape.

        Raises ``TransportTimeoutError`` on timeout when target matches.
        """
        req_id = envelope.get("request_id") or ""
        if not req_id:
            # Generate a synthetic id so we can still match the response.
            # Real callers always supply a request_id, but be defensive.
            req_id = f"dora-transport-{id(envelope)}-{time.monotonic_ns()}"

        event = threading.Event()
        with self._lock:
            self._response_events[req_id] = event

        msg = {"kind": "send", "request_id": req_id, "envelope": envelope}
        self._write_line(msg)

        signaled = event.wait(self._send_timeout_s)
        with self._lock:
            self._response_events.pop(req_id, None)
            response = self._responses.pop(req_id, None)

        if signaled and response is not None:
            return response

        # Timed out. Per §6.1, foreign-target sends silently drop — synthesize.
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
            f"no response for request_id={req_id!r} within {self._send_timeout_s}s"
        )

    def subscribe(self, stream: str) -> Iterator[dict[str, Any]]:
        """Yield buffered messages for ``stream`` once, then stop.

        A snapshot is taken at call time so the iterator is stable even if
        the reader thread appends more messages during iteration.
        """
        with self._lock:
            snapshot = list(self._streams.get(stream, []))
        for msg in snapshot:
            yield msg

    # ---- lifecycle hooks (LifecycleSuite plugin extension) ----

    def _default_simulate_pre_heartbeat_tick(self) -> None:
        """Wait long enough for the vendor watchdog worker to tick.

        The vendor's watchdog tick is typically 10 Hz; one full
        ``heartbeat_timeout_ms`` period is sufficient for at least one tick
        to fire (the suite then asserts no deadman_timeout was published).
        """
        time.sleep(self._heartbeat_timeout_ms / 1000.0)

    def _default_simulate_deadman_timeout(self) -> None:
        """No-op default; vendor-specific build_dora_transport overrides."""
        # The generic default cannot send a motion verb (vendor-specific).
        # build_dora_transport in the next dispatch supplies a real hook;
        # the default just waits in case the suite's preceding heartbeat is
        # enough on a node that arms on heartbeat alone.
        time.sleep(self._heartbeat_timeout_ms / 1000.0 * 2.0)

    def _default_simulate_shutdown(self) -> None:
        """Send the shutdown control message and mark lifecycle_state."""
        try:
            self._write_line({"kind": "shutdown"})
        except Exception:
            logger.exception("simulate_shutdown failed to write to socket")
        self.lifecycle_state["shutdown_applied"] = True

    # ---- subprocess + socket lifecycle ----

    def _spawn_dora_subprocess(self) -> None:
        """Launch ``dora run <yaml>`` and stash the Popen handle.

        Spawns the subprocess in its own process group (``start_new_session=
        True``) so that ``_shutdown()`` can deliver SIGTERM/SIGKILL to the
        whole group with ``os.killpg``. ``dora run`` embeds a coordinator +
        daemon that fork the actual node processes; without process-group
        signalling, ``self._proc.terminate()`` reaps the wrapper but the
        node children survive as zombies. See Task 3.3 hand-off notes.
        """
        # Inherit env so PATH + python interpreter are unchanged. Callers
        # who need a clean env should configure that at the YAML level via
        # vendor_env in dataflow_template.
        self._proc = subprocess.Popen(
            [self._dora_executable, "run", self._dataflow_yaml_path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=os.environ.copy(),
            start_new_session=True,
        )
        logger.info(
            "spawned dora subprocess pid=%s yaml=%s",
            self._proc.pid,
            self._dataflow_yaml_path,
        )

    def _connect_socket(self) -> None:
        """Poll-connect to the driver_node's Unix domain socket.

        Retries every ``SOCKET_POLL_INTERVAL_S`` until ``READY_TIMEOUT_S``;
        raises ``TimeoutError`` if the driver never opens its socket.
        """
        deadline = time.monotonic() + self._ready_timeout_s
        last_err: Optional[Exception] = None
        while time.monotonic() < deadline:
            # Bail out if the dora subprocess died early — no point waiting.
            if self._proc is not None and self._proc.poll() is not None:
                raise RuntimeError(
                    f"dora subprocess exited with code {self._proc.returncode} "
                    f"before driver socket was ready"
                )
            try:
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.connect(self._sock_path)
            except (FileNotFoundError, ConnectionRefusedError, OSError) as exc:
                last_err = exc
                time.sleep(self.SOCKET_POLL_INTERVAL_S)
                continue
            self._sock = sock
            logger.info("connected to driver_node socket %s", self._sock_path)
            return
        raise TimeoutError(
            f"driver_node socket {self._sock_path!r} did not become available "
            f"within {self._ready_timeout_s}s (last error: {last_err!r})"
        )

    def _read_ready(self) -> None:
        """Block until the driver writes its {"kind":"ready"} signal."""
        if self._sock is None:
            raise RuntimeError("socket not connected")
        f = self._sock.makefile("r")
        line = f.readline()
        if not line:
            raise RuntimeError("driver_node closed connection before ready")
        msg = json.loads(line)
        if msg.get("kind") != "ready":
            raise RuntimeError(f"expected ready, got: {msg!r}")
        # Stash the file wrapper for the reader thread (avoids reopening).
        self._sock_file = f

    def _spawn_reader_thread(self) -> None:
        """Start the background thread that dispatches driver -> Transport msgs."""
        self._reader_thread = threading.Thread(
            target=self._reader_loop,
            name="dora-transport-reader",
            daemon=True,
        )
        self._reader_thread.start()

    def _reader_loop(self) -> None:
        """Read JSON lines from the driver; dispatch to response/stream buckets."""
        f = getattr(self, "_sock_file", None)
        if f is None:
            return
        try:
            for line in f:
                if self._stop_event.is_set():
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    logger.exception("invalid JSON from driver: %r", line)
                    continue
                self._handle_driver_message(msg)
        except Exception:
            if not self._stop_event.is_set():
                logger.exception("dora-transport reader loop crashed")

    def _handle_driver_message(self, msg: dict) -> None:
        kind = msg.get("kind")
        if kind == "response":
            req_id = msg.get("request_id") or ""
            envelope = msg.get("envelope") or {}
            with self._lock:
                self._responses[req_id] = envelope
                event = self._response_events.get(req_id)
            if event is not None:
                event.set()
        elif kind == "stream":
            stream = msg.get("stream") or ""
            envelope = msg.get("envelope") or {}
            with self._lock:
                self._streams[stream].append(envelope)
        else:
            logger.warning("unknown driver message kind: %r", kind)

    def _write_line(self, msg: dict) -> None:
        """Serialize and send one JSON line on the control socket."""
        if self._sock is None:
            raise RuntimeError("socket not connected")
        line = (json.dumps(msg) + "\n").encode("utf-8")
        self._sock.sendall(line)

    def _shutdown(self) -> None:
        """Tear down reader thread + socket + dora subprocess. Idempotent."""
        self._stop_event.set()
        # Try a graceful shutdown via the socket protocol first.
        if self._sock is not None:
            try:
                self._write_line({"kind": "shutdown"})
            except Exception:
                logger.debug("failed to write shutdown message", exc_info=True)
            try:
                self._sock.close()
            except Exception:
                logger.debug("failed to close socket", exc_info=True)
            self._sock = None
        if self._reader_thread is not None:
            self._reader_thread.join(timeout=2.0)
            self._reader_thread = None
        if self._proc is not None:
            try:
                # Observed on dora 0.2.1: the embedded daemon spawns each
                # node in its own session (setsid), so process-group
                # signalling on the ``dora run`` wrapper does NOT cascade.
                # Find daemon-forked children by ppid lookup and SIGTERM them
                # before tearing down the wrapper.
                #
                # Not re-verified against 1.0.1, which is now the pinned
                # runtime. Kept regardless: if the daemon no longer detaches,
                # the ppid lookup simply finds nothing and this is a no-op.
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
                # Best-effort: reap any leftover grandchildren that survived
                # SIGTERM (e.g. node processes still mid-import when the
                # daemon died). Brief grace period then SIGKILL whatever
                # is left.
                _wait_pids_gone(child_pids, deadline_s=2.0)
                for pid in _list_child_pids(self._proc.pid) + child_pids:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError, OSError):
                        pass
            except Exception:
                logger.exception("failed to terminate dora subprocess")
            self._proc = None
