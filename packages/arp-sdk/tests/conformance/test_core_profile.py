"""Tier 1 of the Core conformance gate: suites against the in-memory fixture.

SPEC-VENDOR-NODE-V2 §23.2. This tier runs on every commit. It cannot by itself
support a conformance claim -- V2 §2.6 requires checks to exercise a live
system, and the fixture is written to pass -- but it is what keeps the suites
from rotting between the slower dora runs (tier 2).
"""

from __future__ import annotations

import pytest

from arp_sdk.conformance.fixtures import build_fake_conformant_transport
from arp_sdk.conformance.runner import ConformanceRunner
from arp_sdk.conformance.suites.client import ClientSuite
from arp_sdk.conformance.suites.common_verbs import CommonVerbsSuite
from arp_sdk.conformance.suites.envelope import EnvelopeSuite
from arp_sdk.conformance.suites.lifecycle import LifecycleSuite

TARGET = "fake-001"


def _runner(transport, target=TARGET):
    runner = ConformanceRunner(target, transport=transport)
    for suite in (CommonVerbsSuite(), EnvelopeSuite(), LifecycleSuite(), ClientSuite()):
        runner.register_suite(suite)
    return runner


@pytest.fixture
def transport():
    return build_fake_conformant_transport(TARGET)


def test_core_profile_passes_against_fixture(transport):
    report = _runner(transport).run_all()
    assert report.failed == 0, "\n".join(report.failures)


def test_should_fail_explicit_lease_check_when_no_motion_is_advertised(transport):
    # Given: a lease-capable fixture with a missing motion capability.
    transport.control_session = lambda principal: pytest.fail("no motion was advertised")
    transport.register_verb("robot.get_capabilities", lambda params, envelope: {"commands": []})
    # When: the suite looks for a command to exercise with competing leases.
    results = CommonVerbsSuite().run(transport, TARGET)
    # Then: an absent motion check must not count as proof of exclusion.
    exclusion, = [a for a in results if a.name == "controller_exclusion.conflicting_principal_rejected"]
    assert not exclusion.passed
    assert not exclusion.skipped


def test_gate_actually_ran_assertions(transport):
    """A report of zero assertions must never read as success.

    ConformanceRunner.run_all() returns an empty report when no transport is
    configured, so `failed == 0` alone is satisfied by a runner that did
    nothing. Pin the count so a wiring mistake fails loudly instead of
    silently passing the gate.
    """
    report = _runner(transport).run_all()
    assert report.total >= 21, f"expected the full suite set, ran {report.total}"
    assert report.passed == report.total


def test_empty_runner_reports_nothing_rather_than_passing():
    """Guard the hazard directly: no transport means no evidence, not success."""
    report = ConformanceRunner(TARGET, transport=None).run_all()
    assert report.total == 0 and report.passed == 0


@pytest.mark.parametrize(
    "suite",
    [CommonVerbsSuite(), EnvelopeSuite(), LifecycleSuite(), ClientSuite()],
    ids=lambda s: s.name,
)
def test_each_suite_passes_independently(transport, suite):
    """Per-suite runs localise a failure to one suite rather than the whole set."""
    failures = [a for a in suite.run(transport, TARGET) if not a.passed]
    assert not failures, "; ".join(f"{a.name}: {a.detail}" for a in failures)


@pytest.mark.parametrize("suite", [CommonVerbsSuite, LifecycleSuite])
@pytest.mark.parametrize("drop_token", [False, True])
def test_should_claim_and_authenticate_heartbeats_when_the_fixture_requires_control(transport, suite, drop_token):
    from contextlib import contextmanager
    from types import SimpleNamespace

    # Given: an explicit controller whose watchdog ignores unauthenticated beats.
    active = set()
    beats = []
    send = transport.send

    @contextmanager
    def control_session(principal):
        def claim():
            if active:
                return {"status": "error", "error": {"code": "CONTROLLER_BUSY"}}
            active.add(principal)
            return {"status": "ok", "value": {"claimed": True}}

        try:
            yield SimpleNamespace(claim=claim, session_id=principal, motion_params={})
        finally:
            active.discard(principal)

    def require_token(request):
        if request["verb"] == "robot.heartbeat":
            beats.append(request["request_id"])
            if drop_token or request["auth"].get("cmd_token") not in active:
                return {"ok": False, "code": "CONTROLLER_BUSY"}
        return send(request)

    from arp_sdk.conformance.transport_inproc import VerbError

    def move(params, request):
        if request["auth"]["cmd_token"] not in active:
            raise VerbError("CONTROLLER_BUSY", "a lease is required")
        return {"applied": True}

    transport.register_verb("vendor.test.move", move)
    transport.control_session = control_session
    transport.send = require_token
    simulate = transport.simulate_deadman_timeout

    def timeout():
        assert active
        simulate()

    transport.simulate_deadman_timeout = timeout
    # When: the suite exercises repeated beats or a simulated watchdog timeout.
    results = suite().run(transport, TARGET)
    # Then: the actual heartbeat messages have distinct IDs and the lease is returned.
    assert not active
    assert len(set(beats)) == (3 if suite is CommonVerbsSuite else 1)
    failed = [r.name for r in results if not r.passed or r.skipped]
    if not drop_token:
        assert not failed
    elif suite is CommonVerbsSuite:
        assert failed == ["heartbeat.returns_deadline_ms", "heartbeat.idempotent"]
    else:
        assert "lifecycle.deadman_timeout_triggers_safe_stop" in failed
