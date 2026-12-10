"""A simulated Core-conformant vendor node.

Tier 2 of the conformance gate. Unlike `fixtures.build_fake_conformant_transport`,
which returns canned answers and fakes the passage of time, this node holds real
state and runs a real watchdog on a real clock: the deadman fires because a
deadline actually elapsed, and the safety event is published by the same code
path a timeout in the field would take.

That distinction is the point. V2 §2.6 says observed behaviour determines
conformance and "a manifest alone is not proof" -- a fixture written to satisfy
the suites proves only that it agrees with itself.

The three `simulate_*` attributes the LifecycleSuite drives are implemented here
by *waiting* for the real watchdog rather than by publishing a canned event, so
the suite needs no knowledge of which tier it is running against.

Not wired to dora. The dora binding pins to a runtime that must match the CLI
minor version, so the dataflow binding lands with sub-project 5's Robot Pack.
This node is transport-agnostic and is what that pack will wrap.
"""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone
from typing import Any

from arp_sdk.conformance.transport_inproc import (
    InProcessTransport,
    InvalidParamsError,
    VerbError,
)

_SAFE_DEFAULT = "safe_stop"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class SimulatedVendorNode:
    """Core profile: four common verbs, one motion verb, watchdog, safe default."""

    SPEC_VERSION = "1.0.0"
    ENVELOPE_VERSION = "1.0"

    def __init__(self, robot_id: str = "sim-001", heartbeat_timeout_ms: int = 150,
                 stream_sink=None, vendor: str = "openrobot",
                 model: str = "sim") -> None:
        """`stream_sink(stream, message)` mirrors every published stream message.

        In-process the suites read streams back off the transport buffer. Under
        dora those same messages have to leave the process as node outputs, and
        the watchdog publishes from its own thread, so the sink hands them to
        the entrypoint to forward rather than having this class know about dora.
        """
        self.robot_id = robot_id
        self._sink = stream_sink
        # Vendor and model are parameters, not constants, so one node class can
        # present two different verb namespaces. That is what makes a
        # portability test honest: the resolver has to bridge vocabularies that
        # genuinely differ, not two spellings of the same one.
        self.vendor = vendor
        self.model = model
        self._vp = f"vendor.{vendor}.{model}"
        self.heartbeat_timeout_ms = heartbeat_timeout_ms
        self._lock = threading.Lock()
        self._armed = False           # §19.1: armed only after control activity
        self._last_heartbeat = 0.0
        self._controller: str | None = None
        self._estopped = False
        # Shared with the LifecycleSuite as transport.lifecycle_state, so it
        # must be mutated in place: binding a property here would hand the
        # suite a snapshot taken at construction and never updated.
        self._state = {"shutdown_applied": False, "controller": None}
        self._seq = 0
        self._stop = threading.Event()
        self.transport = InProcessTransport()
        self._build_transport()
        self._watchdog = threading.Thread(target=self._watchdog_loop,
                                          name=f"watchdog-{robot_id}", daemon=True)
        self._watchdog.start()

    # ---- capability advert ----
    def _advert(self) -> dict[str, Any]:
        return {
            "spec_version": self.SPEC_VERSION,
            "robot_id": self.robot_id,
            "vendor": self.vendor,
            "model": self.model,
            "node_version": "0.1.0",
            "commands": [
                {"verb": "robot.get_capabilities", "safety_tier": "observe"},
                {"verb": "robot.heartbeat", "safety_tier": "observe"},
                {"verb": "robot.estop", "safety_tier": "emergency_override"},
                {"verb": "robot.release_control", "safety_tier": "observe"},
                {"verb": f"{self._vp}.echo", "safety_tier": "observe"},
                {"verb": f"{self._vp}.move", "safety_tier": "safe_motion"},
                {"verb": f"{self._vp}.nav.goto_pose", "safety_tier": "safe_motion"},
                {"verb": f"{self._vp}.nav.cancel", "safety_tier": "safe_motion"},
            ],
            "safety": {"heartbeat_timeout_ms": self.heartbeat_timeout_ms},
        }

    def _publish(self, stream: str, message: dict) -> None:
        self.transport.publish(stream, message)
        if self._sink is not None:
            self._sink(stream, message)

    def _publish_safety_event(self, event: str, **details: Any) -> None:
        with self._lock:
            self._seq += 1
            seq = self._seq
        self._publish("robot.safety_event", {
            "envelope_version": self.ENVELOPE_VERSION,
            "spec_version": self.SPEC_VERSION,
            "source": self.robot_id,
            "stream": "robot.safety_event",
            "schema": "robot.safety_event.v1",
            "seq": seq,
            "ts": _now_iso(),
            "payload": {"event": event, **details},
        })

    # ---- the real watchdog ----
    def _watchdog_loop(self) -> None:
        """§15.3: heartbeat timeout initiates the declared safe default.

        Armed only after the first control-bearing request, per §19.1 -- a node
        that arms at startup would safe-stop an idle robot nobody is driving.
        """
        timeout_s = self.heartbeat_timeout_ms / 1000.0
        while not self._stop.wait(timeout_s / 10.0):
            with self._lock:
                if not self._armed or self._state["shutdown_applied"]:
                    continue
                expired = (time.monotonic() - self._last_heartbeat) > timeout_s
                if not expired:
                    continue
                self._state["shutdown_applied"] = True
                self._controller = None
            self._publish_safety_event("deadman_timeout", action=_SAFE_DEFAULT)

    def _touch(self) -> None:
        with self._lock:
            self._armed = True
            self._last_heartbeat = time.monotonic()

    # ---- verbs ----
    def _build_transport(self) -> None:
        t = self.transport
        t.register_robot_id(self.robot_id)
        t.enable_request_id_dedup(window_s=300.0)
        self._publish("robot.capabilities", self._advert())

        t.register_verb("robot.get_capabilities", lambda p, e: self._advert())
        t.register_verb("robot.heartbeat", self._heartbeat)
        t.register_verb("robot.estop", self._estop)
        t.register_verb("robot.release_control", self._release_control)
        t.register_verb(f"{self._vp}.echo", self._echo)
        t.register_verb(f"{self._vp}.move", self._move)
        t.register_verb(f"{self._vp}.nav.goto_pose", self._goto_pose)
        t.register_verb(f"{self._vp}.nav.cancel", self._nav_cancel)

        # Hooks the LifecycleSuite drives. Real behaviour, not canned events.
        t.simulate_pre_heartbeat_tick = self._await_watchdog_tick
        t.simulate_deadman_timeout = self._await_deadman
        t.simulate_shutdown = self.shutdown
        t.lifecycle_state = self._state
        t.invalid_params_probe = lambda: (f"{self._vp}.echo", {})

    def _heartbeat(self, params, envelope) -> dict:
        self._touch()
        return {"deadline_ms": self.heartbeat_timeout_ms}

    def _estop(self, params, envelope) -> dict:
        """§10.3: idempotent, and never gated on ownership."""
        with self._lock:
            first = not self._estopped
            self._estopped = True
            self._controller = None
        if first:
            self._publish_safety_event("estop", source="command")
        return {"applied": True}

    def _release_control(self, params, envelope) -> dict:
        with self._lock:
            if self._controller == envelope.get("principal"):
                self._controller = None
        return {"applied": True}

    def _goto_pose(self, params, envelope) -> dict:
        """A navigation task, claiming the motion slot like any motion verb."""
        self._move(params, envelope)
        return {"task_id": f"nav-{self._seq}", "state": "running",
                "x": params.get("x"), "y": params.get("y"),
                "frame": params.get("frame", "map")}

    def _nav_cancel(self, params, envelope) -> dict:
        with self._lock:
            self._controller = None
        return {"cancelled": True}

    def _echo(self, params, envelope) -> dict:
        if "field" not in params:
            raise InvalidParamsError("'field' is required")
        return {"echo": params["field"]}

    def _move(self, params, envelope) -> dict:
        principal = envelope.get("principal")
        with self._lock:
            if self._estopped:
                raise VerbError("NOT_READY", "robot is e-stopped; re-arm before motion")
            if self._controller is not None and self._controller != principal:
                raise VerbError("CONTROLLER_BUSY",
                                f"robot is controlled by {self._controller!r}")
            self._controller = principal
            self._armed = True
            self._last_heartbeat = time.monotonic()
        return {"moved": True}

    # ---- lifecycle driving, by waiting rather than faking ----
    def _await_watchdog_tick(self) -> None:
        """Let the watchdog run a few cycles with no heartbeat ever sent."""
        time.sleep((self.heartbeat_timeout_ms / 1000.0) * 1.5)

    def _await_deadman(self, timeout_s: float = 2.0) -> None:
        """Stop feeding the watchdog and wait for it to actually fire."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            with self._lock:
                if self._state["shutdown_applied"]:
                    return
            time.sleep(0.01)

    def shutdown(self) -> None:
        """§19.1 `released`: apply the safe default, then stop the watchdog."""
        with self._lock:
            already = self._state["shutdown_applied"]
            self._state["shutdown_applied"] = True
            self._controller = None
            self._state["controller"] = None
        if not already:
            self._publish_safety_event("safe_stop", reason="shutdown")
        self._stop.set()

    def __enter__(self) -> "SimulatedVendorNode":
        return self

    def __exit__(self, *exc) -> None:
        self.shutdown()
