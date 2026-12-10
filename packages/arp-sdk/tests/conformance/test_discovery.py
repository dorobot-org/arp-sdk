"""Tier 1 of the discovery gate: real Zenoh sessions, one process.

open-robot-stack v1.3 §15, and the evidence base for V2 change-register F3.

Every session here is a genuine `zenoh.open()`, so scouting, queryables and
liveliness are the real protocol rather than a simulation of it. What this tier
cannot prove is late join across a process boundary, where the announcer is
genuinely unaware of the client; that is tier 2.
"""

from __future__ import annotations

import time

import pytest

from .._zenoh import real_zenoh_available

#: `pytestmark`, not a module-level `pytest.skip`/`importorskip`: `tests/` is a
#: package here, and a Skipped raised during collection propagates to the
#: Package node and takes the whole suite with it.
pytestmark = pytest.mark.skipif(
    not real_zenoh_available(),
    reason="discovery needs the real eclipse-zenoh (pip install 'open-robot-sdk[zenoh]')")

#: Bound only when real: every test that touches it is skipped otherwise, and a
#: bare module-level `import zenoh` would turn a missing optional extra into a
#: collection error -- worse than the skip it replaces.
if real_zenoh_available():  # pragma: no cover - environment dependent
    import zenoh

from arp_sdk.conformance.suites.discovery import DiscoverySuite
from arp_sdk.discovery.announcer import Announcer
from arp_sdk.discovery.browser import (
    DiscoveryBrowser,
    DuplicateRobotsError,
    NoRobotsFoundError,
)
from arp_sdk.discovery.descriptors import PresenceDescriptor, ProviderDescriptor



SETTLE_S = 0.6


def _free_port() -> int:
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _isolated_config(*, listen: int | None = None, connect: int | None = None):
    """A session that talks only to its designated peer.

    Scouting disabled on purpose: see the note in ZenohHarness.__init__.
    """
    import json
    settings: dict = {"scouting": {"multicast": {"enabled": False},
                                   "gossip": {"enabled": False}}}
    if listen is not None:
        settings["listen"] = {"endpoints": [f"tcp/127.0.0.1:{listen}"]}
    if connect is not None:
        settings["connect"] = {"endpoints": [f"tcp/127.0.0.1:{connect}"]}
    return zenoh.Config.from_json5(json.dumps(settings))


class ZenohHarness:
    """Drives the suite with real Zenoh sessions."""

    select_timeout_s = 0.4

    def __init__(self):
        self._open: list = []
        # Two shared sessions, not one per component. zenoh's close times out
        # under churn, and a suite that opens a dozen sessions spends longer in
        # teardown than in the protocol it is testing. Announcers and browsers
        # stay on separate sessions so a browser genuinely discovers rather
        # than reading its own process state.
        #
        # Multicast is OFF and the pair is peered over a private loopback port.
        # Discovery keys are a LAN-wide namespace: with scouting enabled, one
        # test's announcers are visible to the next, and to any other robot on
        # the network. That made "no robots found" depend on execution order.
        # Scouting itself is covered by the multiprocess tier; what this tier
        # tests is the protocol -- presence, queryables, liveliness, eviction --
        # which deserves a deterministic transport.
        port = _free_port()
        self._announce_session = zenoh.open(_isolated_config(listen=port))
        self._browse_session = zenoh.open(_isolated_config(connect=port))
        time.sleep(0.3)      # let the pair peer before the first announcement

    def announce(self, robot_id, host_id="orin", boot_id=None):
        presence = PresenceDescriptor(robot_id=robot_id, host_id=host_id)
        if boot_id is not None:
            presence.boot_id = boot_id
        announcer = Announcer(presence, session=self._announce_session)
        announcer.start()
        self._open.append(announcer)
        return announcer

    def stop(self, handle):
        if handle in self._open:
            self._open.remove(handle)
        handle.close()

    def browse(self):
        browser = DiscoveryBrowser(session=self._browse_session)
        browser.start()
        return browser

    def add_provider(self, handle, provider_id, capability_id):
        handle.add_provider(ProviderDescriptor(
            robot_id=handle.presence.robot_id,
            host_id=handle.presence.host_id,
            provider_id=provider_id,
            instance_id=f"{provider_id}-0",
            capabilities=[{"id": capability_id, "version": "1.0.0"}],
        ))

    def bump_epoch(self, handle, provider_id):
        return handle.bump_epoch(provider_id)

    def construct_without_endpoint(self) -> bool:
        """§15: application source must carry no address.

        Constructed but never entered: this asserts the API shape, not
        connectivity, and opening a scouting session here would reintroduce
        exactly the LAN-wide visibility this harness isolates itself from.
        """
        from arp_sdk.fleet import FleetClient
        client = FleetClient.discover()      # note: no endpoint argument exists
        return client is not None

    def settle(self):
        time.sleep(SETTLE_S)

    def close_all(self):
        for announcer in list(self._open):
            self.stop(announcer)
        for session in (self._announce_session, self._browse_session):
            try:
                session.close()
            except Exception:
                pass


@pytest.fixture
def harness():
    h = ZenohHarness()
    yield h
    h.close_all()


def test_discovery_suite_over_real_zenoh(harness):
    results = DiscoverySuite().run(harness, "d1-001")
    failures = [a for a in results if not a.passed]
    assert results, "suite ran no assertions"
    assert not failures, "; ".join(f"{a.name}: {a.detail}" for a in failures)


def test_suite_is_not_mostly_skips(harness, capsys):
    results = DiscoverySuite().run(harness, "d1-001")
    skipped = [a for a in results if a.detail.startswith("skipped")]
    with capsys.disabled():
        for a in results:
            print(f"    {'PASS' if a.passed else 'FAIL'}  {a.name}"
                  f"{'  -- ' + a.detail if a.detail else ''}")
    assert len(results) >= 9, f"only {len(results)} assertions"
    assert not skipped, f"skipped at this tier: {[a.name for a in skipped]}"


def test_duplicate_robots_raise_a_named_error(harness):
    """Fail closed, and say why -- an operator has to act on this."""
    harness.announce("d1-001")
    harness.announce("d1-002")
    harness.settle()
    browser = harness.browse()
    try:
        with pytest.raises(DuplicateRobotsError) as exc:
            browser.wait_for_single_robot(timeout_s=0.4)
        assert exc.value.robot_ids == ["d1-001", "d1-002"]
        assert "explicit robot_id" in str(exc.value)
    finally:
        browser.close()


def test_no_robots_reports_actionable_diagnostics(harness):
    """§15.9: a timeout must say what to check, not merely that it timed out."""
    browser = harness.browse()
    try:
        with pytest.raises(NoRobotsFoundError) as exc:
            browser.wait_for_single_robot(timeout_s=0.3)
        assert exc.value.diagnostics["robots_found"] == []
        assert "multicast" in exc.value.diagnostics["hint"].lower()
    finally:
        browser.close()


def test_restart_evicts_rather_than_duplicates(harness):
    """A new boot_id for a known robot replaces the cached instance.

    The first announcer is deliberately *not* stopped first. Stopping it drops
    its liveliness token, the browser removes the robot, and the re-announce is
    then an ordinary arrival -- which exercises nothing. Eviction exists for
    the race where a restarted runtime's presence arrives before its old
    liveliness has propagated, and a client that merely added the new entry
    would hold two instances of one robot and route calls to a dead one.
    """
    harness.announce("d1-001", boot_id="boot-one")
    harness.settle()
    browser = harness.browse()
    try:
        harness.settle()
        assert browser.presence("d1-001").boot_id == "boot-one"

        harness.announce("d1-001", boot_id="boot-two")   # old one still alive
        harness.settle()

        assert browser.robots() == ["d1-001"], "restart duplicated the robot"
        assert browser.presence("d1-001").boot_id == "boot-two"
        assert any(e[1] == "boot-one" and e[2] == "boot-two"
                   for e in browser.evictions()), browser.evictions()
    finally:
        browser.close()


def test_departure_is_not_recorded_as_eviction(harness):
    """A robot that leaves and returns is not the same as one that restarted.

    Conflating them would make the eviction log useless for diagnosing a
    flapping runtime, which is what §15.9 asks it to distinguish.
    """
    first = harness.announce("d1-001", boot_id="boot-one")
    harness.settle()
    browser = harness.browse()
    try:
        harness.settle()
        harness.stop(first)
        harness.settle()
        assert "d1-001" in browser.departed()
        assert browser.robots() == []
        assert browser.evictions() == []
    finally:
        browser.close()
