"""Tier 1 of the Gateway MCP gate: GatewayMcpSuite against the in-process adapter.

SPEC-VENDOR-NODE-V2 §23.3. This tier drives `Connection` directly, so a failure
localises to adapter logic rather than to the transport. It cannot by itself
support a claim -- §16.1 names Streamable HTTP as the transport, and that is
tier 2 in test_conformance_gateway_mcp_http.py.
"""

from __future__ import annotations

import contextlib

import pytest

from open_robot_sdk.conformance.suites.gateway_mcp import GatewayMcpSuite
from mcp_adapter.connection import Connection


class InProcessHarness:
    """Drives Connection directly and can see gateway internals."""

    def __init__(self, gateway, robot, token="t"):
        self._gateway = gateway
        self._robot = robot
        self._notifications: list[int] = []
        self._conn = Connection(gateway, token=token,
                                on_tools_changed=self._on_changed)

    async def _on_changed(self):
        self._notifications.append(1)

    # ---- harness protocol ----
    def list_tools(self):
        return [{"name": t.name, "inputSchema": getattr(t, "inputSchema", None)}
                for t in self._conn.list_tools()]

    def call_tool(self, name, arguments):      # overridden in _AsyncHarness
        raise NotImplementedError

    def notifications(self):
        return list(self._notifications)

    def unauthenticated_status(self):
        return None          # no HTTP layer at this depth

    def session_open(self):
        return self._conn._session is not None

    @contextlib.contextmanager
    def collide(self):
        """Make the robot advertise two verbs that sanitise to one tool name."""
        caps = self._gateway.catalog.capabilities(self._robot.robot_id)
        original = list(caps.commands)
        caps.commands.extend([{"verb": "vendor.x.a_b"}, {"verb": "vendor.x.a.b"}])
        try:
            yield
        finally:
            caps.commands[:] = original


def _normalise(result) -> dict:
    structured = getattr(result, "structuredContent", None) or {}
    is_error = bool(getattr(result, "isError", False))
    return {
        "ok": not is_error,
        "code": structured.get("code", "" if not is_error else "INTERNAL"),
        "msg": structured.get("msg", ""),
        "data": structured,
    }


@pytest.mark.anyio
async def test_gateway_mcp_suite_in_process(gateway, robot):
    harness = _AsyncHarness(gateway, robot)
    results = GatewayMcpSuite().run(harness, robot.robot_id)
    failures = [a for a in results if not a.passed]
    assert results, "suite ran no assertions"
    assert not failures, "; ".join(f"{a.name}: {a.detail}" for a in failures)


class _AsyncHarness(InProcessHarness):
    """Same harness, but `call_tool` is driven from the running event loop.

    The suite is synchronous by design -- conformance assertions read better as
    straight-line code -- so the async call is bridged here rather than making
    every suite in the framework async.
    """

    def call_tool(self, name, arguments):
        import anyio
        from anyio.from_thread import start_blocking_portal
        with start_blocking_portal() as portal:
            result = portal.call(self._conn.call, name, arguments)
        return _normalise(result)


@pytest.mark.anyio
async def test_report_assertion_inventory(gateway, robot, capsys):
    """Fail if the suite is mostly skips: a gate that skips proves nothing."""
    results = GatewayMcpSuite().run(_AsyncHarness(gateway, robot), robot.robot_id)
    skipped = [a for a in results if a.detail.startswith("skipped")]
    with capsys.disabled():
        for a in results:
            print(f"    {'PASS' if a.passed else 'FAIL'}  {a.name}"
                  f"{'  -- ' + a.detail if a.detail else ''}")
    assert len(results) >= 10, f"only {len(results)} assertions"
    assert len(skipped) <= 2, f"{len(skipped)} skipped at this tier: {[a.name for a in skipped]}"
