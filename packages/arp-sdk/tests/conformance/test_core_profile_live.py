"""Tier 2 of the Core conformance gate: suites against a live simulated node.

SPEC-VENDOR-NODE-V2 §2.6 -- "observed behaviour determines conformance... a
manifest alone is not proof". Tier 1 runs against a fixture written to satisfy
the suites, which proves only that it agrees with itself. This tier runs the
same suites against SimulatedVendorNode, which holds real state and runs a real
watchdog on a real clock.

It is slower than tier 1 because the deadman assertions wait for an actual
timeout rather than calling a hook that publishes a canned event.

Each suite gets a FRESH node. E-stop and the deadman are terminal until an
explicit re-arm (§10.3), so a shared node would make one suite's outcome
depend on which suite ran before it -- which is how the two defects this tier
first caught were hiding.
"""

from __future__ import annotations

from contextlib import contextmanager

import pytest

from arp_sdk.conformance.runner import ConformanceRunner
from arp_sdk.conformance.sim_node import SimulatedVendorNode
from arp_sdk.conformance.suites.client import ClientSuite
from arp_sdk.conformance.suites.common_verbs import CommonVerbsSuite
from arp_sdk.conformance.suites.envelope import EnvelopeSuite
from arp_sdk.conformance.suites.lifecycle import LifecycleSuite

TARGET = "sim-001"
SUITES = (CommonVerbsSuite, EnvelopeSuite, LifecycleSuite, ClientSuite)


@pytest.mark.parametrize("suite_cls", SUITES, ids=lambda c: c.name)
def test_suite_passes_against_live_node(suite_cls):
    with SimulatedVendorNode(TARGET) as node:
        runner = ConformanceRunner(TARGET, transport=node.transport)
        runner.register_suite(suite_cls())
        report = runner.run_all()
    assert report.total > 0, "suite ran no assertions"
    assert report.failed == 0, "\n".join(report.failures)


@pytest.mark.parametrize("order", [(CommonVerbsSuite, LifecycleSuite), (LifecycleSuite, CommonVerbsSuite)])
def test_should_isolate_terminal_actions_when_running_suites_together(order):
    # Given: both suites leave the node in a terminal state.
    events = []

    @contextmanager
    def fresh_transport():
        with SimulatedVendorNode(TARGET) as node:
            events.append("start")
            yield node.transport
        events.append("close")

    runner = ConformanceRunner(TARGET, transport_factory=fresh_transport)
    for suite in order:
        runner.register_suite(suite())

    # When: one report combines the suites, in either order.
    report = runner.run_all()

    # Then: the first node was shut down before starting the next one.
    assert events == ["start", "close", "start", "close"]
    assert report.failed == 0, "\n".join(report.failures)
    assert report.verified == 12, report.skips


def test_watchdog_is_real_not_simulated():
    """The deadman must fire from an elapsed deadline, not from a hook call.

    Without this, a node could satisfy the LifecycleSuite by publishing the
    event inside simulate_deadman_timeout(), which is precisely the fixture
    behaviour tier 2 exists to distinguish from.
    """
    with SimulatedVendorNode(TARGET, heartbeat_timeout_ms=100) as node:
        node.transport.send({
            "envelope_version": "1.0", "spec_version": "1.0.0",
            "verb": "robot.heartbeat", "target": TARGET,
            "request_id": "hb-1", "ts": "2026-09-06T00:00:00.000Z",
            "auth": {}, "params": {},
        })
        assert not node.transport.lifecycle_state["shutdown_applied"]
        node._await_deadman(timeout_s=2.0)      # waits; publishes nothing itself
        assert node.transport.lifecycle_state["shutdown_applied"], \
            "watchdog did not fire after the deadline elapsed"
    events = [e for e in node.transport.subscribe("robot.safety_event")
              if (e.get("payload") or {}).get("event") == "deadman_timeout"]
    assert events, "no deadman_timeout published by the watchdog thread"


def test_estop_is_terminal_until_rearm():
    """§10.3: re-arming requires an explicit operation, so motion stays refused.

    This is the behaviour that exposed the ordering defect in CommonVerbsSuite.
    """
    with SimulatedVendorNode(TARGET) as node:
        def req(verb, rid, principal=None):
            env = {"envelope_version": "1.0", "spec_version": "1.0.0", "verb": verb,
                   "target": TARGET, "request_id": rid,
                   "ts": "2026-09-06T00:00:00.000Z", "auth": {}, "params": {}}
            if principal:
                env["principal"] = principal
            return node.transport.send(env)

        assert req("vendor.openrobot.sim.move", "m-1", "a")["ok"]
        assert req("robot.estop", "e-1")["ok"]
        after = req("vendor.openrobot.sim.move", "m-2", "a")
        assert not after["ok"] and after["code"] == "NOT_READY"
