"""Built-in conformant transport fixture for end-to-end conformance demo.

Used by `open-robot-conformance --node inproc --target <robot_id>` to verify the
conformance pipeline works without booting any real vendor node.

NOT intended for production use — this is a self-test fixture.
"""

from __future__ import annotations

from datetime import datetime, timezone

from arp_sdk.conformance.transport_inproc import (
    InProcessTransport,
    InvalidParamsError,
    VerbError,
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def build_fake_conformant_transport(target: str = "fake-001",
                                     heartbeat_timeout_ms: int = 1000) -> InProcessTransport:
    """Build an InProcessTransport that satisfies all three Phase 1A suites.

    Implements:
      - 4 common verbs (get_capabilities, heartbeat, estop, release_control)
      - 1 vendor verb (vendor.test.echo) for the EnvelopeSuite invalid_params assertion
      - target filtering + spec_version major check + request_id dedup
      - capabilities advert published on construction (lifecycle §12.1)
      - simulate_pre_heartbeat_tick, simulate_deadman_timeout, simulate_shutdown
        hooks for LifecycleSuite
    """
    t = InProcessTransport()
    t.register_robot_id(target)
    t.enable_request_id_dedup(window_s=300.0)

    # ---- lifecycle: publish capabilities exactly once on init ----
    t.publish("robot.capabilities", {
        "spec_version": "1.0.0",
        "robot_id": target,
        "vendor": "demo",
        "model": "fake",
        "node_version": "0.1.0",
        "commands": [
            {"verb": "robot.get_capabilities"},
            {"verb": "robot.heartbeat"},
            {"verb": "robot.estop"},
            {"verb": "robot.release_control"},
            {"verb": "vendor.test.echo"},
            {"verb": "vendor.test.move", "safety_tier": "safe_motion"},
        ],
        "safety": {"heartbeat_timeout_ms": heartbeat_timeout_ms},
    })

    # ---- common verbs ----
    state = {"heartbeat_received": False, "deadman_fired": False,
             "shutdown_applied": False, "controller": None}

    # ---- controller slot (V2 §15.1-15.2) ----
    def move_handler(params, envelope):
        """A motion verb: the first accepted one claims the slot.

        §15.1 -- the first accepted motion command claims the controller slot
        for the authenticated principal. §15.2 -- a conflicting principal
        receives CONTROLLER_BUSY.
        """
        principal = envelope.get("principal")
        holder = state["controller"]
        if holder is not None and principal != holder:
            raise VerbError("CONTROLLER_BUSY", f"robot is controlled by {holder!r}")
        state["controller"] = principal
        return {"moved": True}

    def release_control_handler(params, envelope):
        """Idempotent, and a no-op when the caller is not the holder (§10.4)."""
        if state["controller"] == envelope.get("principal"):
            state["controller"] = None
        return {"applied": True}

    def heartbeat_handler(params, envelope):
        state["heartbeat_received"] = True
        return {"ok": True, "deadline_ms": heartbeat_timeout_ms}

    t.register_verb("robot.get_capabilities", lambda p, e: {
        "spec_version": "1.0.0",
        "robot_id": target,
        "vendor": "demo",
        "model": "fake",
        "node_version": "0.1.0",
        "commands": [
            {"verb": "robot.get_capabilities"},
            {"verb": "robot.heartbeat"},
            {"verb": "robot.estop"},
            {"verb": "robot.release_control"},
            {"verb": "vendor.test.echo"},
            {"verb": "vendor.test.move", "safety_tier": "safe_motion"},
        ],
    })
    t.register_verb("robot.heartbeat", heartbeat_handler)
    t.register_verb("robot.estop", lambda p, e: {"applied": True})
    t.register_verb("robot.release_control", release_control_handler)

    # ---- vendor verb for EnvelopeSuite invalid_params test ----
    def echo_handler(params, envelope):
        if "field" not in params:
            raise InvalidParamsError("missing 'field'")
        return {"echoed": params["field"]}

    t.register_verb("vendor.test.echo", echo_handler)
    t.register_verb("vendor.test.move", move_handler)

    # ---- lifecycle hooks ----
    def simulate_pre_heartbeat_tick():
        # Conformant: do nothing if no heartbeat yet (watchdog isn't armed).
        if not state["heartbeat_received"]:
            pass

    def simulate_deadman_timeout():
        if state["heartbeat_received"] and not state["deadman_fired"]:
            # Spec §11: safety events are published as §7.3 stream envelopes;
            # the actual event name lives in `payload.event`.
            t.publish("robot.safety_event", {
                "envelope_version": "1.0",
                "spec_version": "1.0.0",
                "source": target,
                "stream": "robot.safety_event",
                "schema": "robot.safety_event.v1",
                "seq": 1,
                "ts": _now_iso(),
                "payload": {
                    "event": "deadman_timeout",
                    "controller": "open-robot-conformance-self-test",
                },
            })
            state["deadman_fired"] = True

    def simulate_shutdown():
        state["shutdown_applied"] = True

    t.simulate_pre_heartbeat_tick = simulate_pre_heartbeat_tick
    t.simulate_deadman_timeout = simulate_deadman_timeout
    t.simulate_shutdown = simulate_shutdown
    t.lifecycle_state = state

    # EnvelopeSuite reads transport.invalid_params_probe (when present) for a
    # verb+params pair that MUST yield INVALID_PARAMS. The fixture registers
    # vendor.test.echo with `field` required.
    t.invalid_params_probe = lambda: ("vendor.test.echo", {})

    return t
