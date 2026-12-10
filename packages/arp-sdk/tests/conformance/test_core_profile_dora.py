"""Tier 2, through a real dora dataflow — the strongest form of the Core gate.

SPEC-VENDOR-NODE-V2 §2.6: "observed behaviour determines conformance... a
manifest alone is not proof; executable checks MUST exercise the live system."

`test_core_profile_live.py` runs the same suites against SimulatedVendorNode
in-process: real state, real watchdog, real clock. This module goes one further
and runs them through `dora run`, so the envelopes cross a process boundary as
pyarrow payloads over dora inputs and outputs, exactly as they would from a
vendor node on a robot.

Skipped when dora is not installed, so the fast tiers stay runnable anywhere.
Each suite gets its own dataflow: e-stop and the deadman are terminal until an
explicit re-arm (§10.3), and a shared dataflow would let one suite's outcome
depend on which ran before it.
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile

import pytest

from arp_sdk.conformance.suites.common_verbs import CommonVerbsSuite
from arp_sdk.conformance.suites.envelope import EnvelopeSuite
from arp_sdk.conformance.suites.lifecycle import LifecycleSuite
from arp_sdk.conformance.transports.dataflow_template import (
    generate_dataflow_yaml,
    sim_vendor_main_path,
)

TARGET = "sim-001"
HEARTBEAT_TIMEOUT_MS = 800


def _dora_executable() -> str | None:
    """Prefer the CLI beside the running interpreter.

    dora's Python binding and its CLI share a wire protocol that is not stable
    across releases, so a CLI found earlier on PATH than the venv's own is a
    mismatch waiting to happen -- it fails the node handshake rather than
    reporting a version problem.
    """
    beside = os.path.join(os.path.dirname(sys.executable), "dora")
    if os.path.exists(beside):
        return beside
    return shutil.which("dora")


pytestmark = pytest.mark.skipif(
    _dora_executable() is None or __import__("importlib").util.find_spec("dora") is None,
    reason="dora runtime not installed; tiers 1 and 2 in-process still cover the gate",
)


def _transport():
    from arp_sdk.conformance.transports.dora_transport import DoraTransport

    sock = os.path.join(tempfile.mkdtemp(prefix="conformance-"), "ctl.sock")
    yaml_path = generate_dataflow_yaml(
        vendor_node_main_path=sim_vendor_main_path(),
        vendor_env={"ROBOT_ID": TARGET,
                    "HEARTBEAT_TIMEOUT_MS": str(HEARTBEAT_TIMEOUT_MS)},
        control_socket_path=sock,
        # The watchdog runs on its own thread but dora outputs may only be sent
        # from the event loop, so without a tick a deadman firing while idle
        # could never leave the process.
        vendor_tick_ms=100,
        python_executable=sys.executable,
    )
    return DoraTransport(
        dataflow_yaml_path=yaml_path,
        control_socket_path=sock,
        target=TARGET,
        heartbeat_timeout_ms=HEARTBEAT_TIMEOUT_MS,
        send_timeout_s=5.0,
        ready_timeout_s=60.0,
        dora_executable=_dora_executable(),
        invalid_params_probe=lambda: ("vendor.openrobot.sim.echo", {}),
    )


@pytest.mark.slow
@pytest.mark.parametrize(
    "suite_cls", [CommonVerbsSuite, EnvelopeSuite, LifecycleSuite],
    ids=lambda c: c.name,
)
def test_suite_passes_over_dora(suite_cls):
    with _transport() as transport:
        results = list(suite_cls().run(transport, TARGET))
    failures = [a for a in results if not a.passed]
    assert results, "suite ran no assertions"
    assert not failures, "; ".join(f"{a.name}: {a.detail}" for a in failures)


@pytest.mark.slow
def test_envelopes_actually_cross_the_dora_boundary():
    """Guard against the dataflow silently degrading to an in-process path.

    If the suites ever passed here without dora really carrying the traffic,
    this tier would be tier 2 wearing a costume. A capabilities advert arriving
    on the stream proves the vendor node emitted a dora output and the driver
    forwarded it over the control socket.
    """
    with _transport() as transport:
        adverts = [a for a in transport.subscribe("robot.capabilities")
                   if a.get("robot_id") == TARGET]
        if not adverts:      # publication is async; give it the same grace the suite does
            import time
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline and not adverts:
                time.sleep(0.05)
                adverts = [a for a in transport.subscribe("robot.capabilities")
                           if a.get("robot_id") == TARGET]
        assert adverts, "no capabilities advert crossed the dora boundary"
        assert adverts[0].get("commands"), "advert crossed but carried no commands"
