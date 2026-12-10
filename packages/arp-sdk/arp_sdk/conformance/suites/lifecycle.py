"""LifecycleSuite — verifies node-lifecycle behavior (SPEC-VENDOR-NODE-V1 §11 + §12).

Five assertions:
  - capabilities_published_on_init
  - watchdog_arms_on_first_heartbeat
  - deadman_timeout_triggers_safe_stop
  - safe_stop_event_published_on_deadman
  - shutdown_applies_safe_action

Lifecycle testing requires more than the Transport Protocol's send/subscribe.
The transport MUST expose three test hooks (set as attributes on the transport
object):
  - simulate_deadman_timeout(): callable that triggers the watchdog timeout path
  - simulate_shutdown(): callable that simulates graceful shutdown
  - lifecycle_state: dict tracking observable side effects (e.g., shutdown_applied)

A spec-conformant fixture publishes a capabilities advert on construction and
implements the simulate_* hooks faithfully.

NOTE: simulate_deadman_timeout, simulate_shutdown, and lifecycle_state are NOT
part of the Transport Protocol — they are fixture-only conveniences that let
the suite drive time-based lifecycle transitions deterministically, without
real-time waits. Real deployment transports do not need these attributes.
"""

from __future__ import annotations

import time
import uuid
from datetime import datetime, timezone
from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion


class LifecycleSuite:
    name = "lifecycle"

    def run(self, transport: Any, target: str) -> list[SuiteAssertion]:
        return [
            self._check_capabilities_published(transport, target),
            self._check_watchdog_arms_on_first_heartbeat(transport, target),
            self._check_deadman_timeout_triggers_safe_stop(transport, target),
            self._check_safe_stop_event_published(transport, target),
            self._check_shutdown_applies_safe_action(transport, target),
        ]

    # ----- assertions -----

    def _check_capabilities_published(self, transport, target) -> SuiteAssertion:
        matching = _await_stream(
            transport, "robot.capabilities",
            lambda a: a.get("robot_id") == target,
        )
        adverts = list(transport.subscribe("robot.capabilities"))
        if len(matching) == 0:
            return SuiteAssertion(
                "lifecycle.capabilities_published_on_init",
                False,
                f"no advert had robot_id={target!r}; saw {[a.get('robot_id') for a in adverts]}",
            )
        if len(matching) > 1:
            return SuiteAssertion(
                "lifecycle.capabilities_published_on_init",
                False,
                f"spec §12.1 requires exactly one advert on init; got {len(matching)} with robot_id={target!r}",
            )
        return SuiteAssertion("lifecycle.capabilities_published_on_init", True)

    def _check_watchdog_arms_on_first_heartbeat(self, transport, target) -> SuiteAssertion:
        """Spec §12.2: watchdog arms only on first heartbeat.

        Verifies by invoking the fixture's simulate_pre_heartbeat_tick (which
        represents a watchdog tick that happens BEFORE any heartbeat). A
        conformant node MUST NOT publish a deadman_timeout safety event under
        this condition.
        """
        simulate = getattr(transport, "simulate_pre_heartbeat_tick", None)
        if not callable(simulate):
            return SuiteAssertion(
                "lifecycle.watchdog_arms_on_first_heartbeat",
                False,
                "transport fixture missing simulate_pre_heartbeat_tick hook",
            )
        simulate()
        # After the pre-heartbeat tick, no deadman_timeout should be published.
        # Spec §11 wraps safety events in a §7.3 stream envelope, so the event
        # name lives at `payload.event` — not the top-level `event` key.
        events = list(transport.subscribe("robot.safety_event"))
        for event in events:
            if (event.get("payload") or {}).get("event") == "deadman_timeout":
                return SuiteAssertion(
                    "lifecycle.watchdog_arms_on_first_heartbeat",
                    False,
                    "deadman_timeout fired before any heartbeat was sent",
                )
        return SuiteAssertion("lifecycle.watchdog_arms_on_first_heartbeat", True)

    def _check_deadman_timeout_triggers_safe_stop(self, transport, target) -> SuiteAssertion:
        # 1. Send a heartbeat (arms the watchdog)
        transport.send(_request(target, "robot.heartbeat"))
        # 2. Trigger the simulated timeout
        simulate = getattr(transport, "simulate_deadman_timeout", None)
        if not callable(simulate):
            return SuiteAssertion(
                "lifecycle.deadman_timeout_triggers_safe_stop",
                False,
                "transport fixture missing simulate_deadman_timeout hook",
            )
        simulate()
        # 3. Verify safety_event stream now contains deadman_timeout. Spec §11
        # wraps safety events as a §7.3 stream envelope; the event name lives
        # at payload.event, not the top level.
        events = list(transport.subscribe("robot.safety_event"))
        for event in events:
            if (event.get("payload") or {}).get("event") == "deadman_timeout":
                return SuiteAssertion("lifecycle.deadman_timeout_triggers_safe_stop", True)
        return SuiteAssertion(
            "lifecycle.deadman_timeout_triggers_safe_stop",
            False,
            "no deadman_timeout event published after heartbeat+timeout",
        )

    def _check_safe_stop_event_published(self, transport, target) -> SuiteAssertion:
        # This assertion runs AFTER _check_deadman_timeout_triggers_safe_stop, which
        # already triggered the simulate hook. Just verify the event payload shape.
        # Spec §11 wraps safety events in a §7.3 stream envelope; the event
        # name lives at payload.event.
        events = list(transport.subscribe("robot.safety_event"))
        for event in events:
            if (event.get("payload") or {}).get("event") == "deadman_timeout":
                # Spec §11 says payload includes `event` and optionally `controller`/`details`.
                # We just verify event name; payload shape variations are vendor-allowed.
                return SuiteAssertion("lifecycle.safe_stop_event_published_on_deadman", True)
        return SuiteAssertion(
            "lifecycle.safe_stop_event_published_on_deadman",
            False,
            "no deadman_timeout event found on safety_event stream",
        )

    def _check_shutdown_applies_safe_action(self, transport, target) -> SuiteAssertion:
        simulate = getattr(transport, "simulate_shutdown", None)
        if not callable(simulate):
            return SuiteAssertion(
                "lifecycle.shutdown_applies_safe_action",
                False,
                "transport fixture missing simulate_shutdown hook",
            )
        simulate()
        state = getattr(transport, "lifecycle_state", {})
        if not state.get("shutdown_applied"):
            return SuiteAssertion(
                "lifecycle.shutdown_applies_safe_action",
                False,
                "simulate_shutdown did not set lifecycle_state.shutdown_applied",
            )
        return SuiteAssertion("lifecycle.shutdown_applies_safe_action", True)


def _await_stream(transport, stream: str, predicate, timeout_s: float = 8.0) -> list:
    """Collect stream messages matching `predicate`, waiting for the first.

    Publication is an event, not a value: over a real transport the message
    travels while the assertion is already running, so reading the buffer once
    tests the harness's luck. In-process the buffer is already populated and
    this returns on the first pass; over a dataflow it gives propagation a
    bounded chance before concluding nothing was published.

    Returns as soon as at least one match exists, so an assertion that requires
    *exactly* one still sees a second if the node wrongly republishes -- the
    wait ends on the first match, and the caller re-reads the full buffer.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        matching = [m for m in transport.subscribe(stream) if predicate(m)]
        if matching or time.monotonic() >= deadline:
            return matching
        time.sleep(0.05)


def _request(target: str, verb: str) -> dict[str, Any]:
    return {
        "envelope_version": "1.0",
        "spec_version": "1.0.0",
        "verb": verb,
        "target": target,
        "request_id": str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "auth": {},
        "params": {},
    }
