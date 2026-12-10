"""Gateway MCP profile — SPEC-VENDOR-NODE-V2 §23.3.

The subject speaks MCP rather than the Core wire, so this suite drives a small
harness instead of a Transport. That keeps one set of assertions usable at both
depths: against the adapter in-process, and over the real Streamable HTTP
transport §16.1 names.

A harness provides:

    list_tools()               -> [{"name": str, "inputSchema": dict}, ...]
    call_tool(name, arguments) -> {"ok": bool, "code": str, "msg": str,
                                   "data": dict}
    notifications()            -> list of tool-list-changed events observed
    unauthenticated_status()   -> int | None; HTTP status for a bad bearer
                                  token, or None where the tier has no HTTP
                                  layer to reject at
    session_open()             -> bool | None; whether a gateway control
                                  session is currently held, or None if the
                                  tier cannot see gateway internals
    collide()                  -> context manager making the bound robot's
                                  advert contain two verbs that sanitise to
                                  one tool name, or None if unsupported

Checks that cannot be observed at a given depth are reported as skipped rather
than failed: a tier that cannot see gateway internals is not a tier that proves
the gateway wrong.

Nothing here imports `mcp`. The harness owns the protocol; this module owns
what conformance means.
"""

from __future__ import annotations

import time
from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion

BASE_TOOLS = {"list_robots", "select_robot", "release_robot"}


def _await_count(getter, minimum: int, timeout_s: float = 3.0):
    """Poll `getter` until it reports at least `minimum` items, or time out.

    A notification is in flight while the assertion that looks for it is
    already running, so reading once tests delivery timing rather than
    delivery. Returns whatever the final read gave, so a genuine absence still
    fails -- just after waiting rather than instead of waiting.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        current = getter()
        if current is None or len(current) >= minimum or time.monotonic() >= deadline:
            return current
        time.sleep(0.02)


def _skip(name: str, why: str) -> SuiteAssertion:
    return SuiteAssertion(name, True, f"skipped: {why}", skipped=True)


class GatewayMcpSuite:
    name = "gateway_mcp"

    def run(self, harness: Any, target: str) -> list[SuiteAssertion]:
        return [
            self._unauthenticated_rejected(harness),
            self._base_tools_present(harness),
            self._unbound_rejects_robot_tools(harness, target),
            *self._select_publishes_tools(harness, target),
            self._list_changed_on_select(harness, target),
            self._release_unpublishes(harness, target),
            self._list_changed_on_release(harness, target),
            self._errors_are_structured(harness, target),
            *self._collision_rejected(harness, target),
        ]

    # ---- §16.1 transport and authentication ----

    def _unauthenticated_rejected(self, h) -> SuiteAssertion:
        name = "gateway_mcp.unauthenticated_rejected"
        status = h.unauthenticated_status()
        if status is None:
            return _skip(name, "tier has no HTTP layer")
        if status != 401:
            return SuiteAssertion(name, False,
                                  f"expected HTTP 401 before tool dispatch, got {status}")
        return SuiteAssertion(name, True)

    # ---- §16.3 base tools, §16.2 state machine ----

    def _base_tools_present(self, h) -> SuiteAssertion:
        name = "gateway_mcp.base_tools_present"
        names = {t["name"] for t in h.list_tools()}
        missing = BASE_TOOLS - names
        if missing:
            return SuiteAssertion(name, False, f"missing base tools: {sorted(missing)}")
        return SuiteAssertion(name, True)

    def _unbound_rejects_robot_tools(self, h, target) -> SuiteAssertion:
        name = "gateway_mcp.unbound_rejects_robot_tools"
        names = {t["name"] for t in h.list_tools()}
        extra = names - BASE_TOOLS
        if extra:
            return SuiteAssertion(
                name, False,
                f"robot tools published while UNBOUND: {sorted(extra)}")
        return SuiteAssertion(name, True)

    # ---- §16.4 verb projection ----

    def _select_publishes_tools(self, h, target) -> list[SuiteAssertion]:
        published = "gateway_mcp.select_publishes_robot_tools"
        reverse = "gateway_mcp.tool_names_reverse_map"
        schema = "gateway_mcp.open_schema_when_advert_opaque"

        result = h.call_tool("select_robot", {"robot_id": target})
        if not result["ok"]:
            detail = f"select_robot failed: {result['code']}: {result['msg']}"
            return [SuiteAssertion(published, False, detail),
                    SuiteAssertion(reverse, False, detail),
                    SuiteAssertion(schema, False, detail)]

        tools = h.list_tools()
        names = {t["name"] for t in tools}
        robot_tools = names - BASE_TOOLS
        out = []
        out.append(
            SuiteAssertion(published, True) if robot_tools
            else SuiteAssertion(published, False,
                                "no robot tools published after select_robot"))

        # §16.4: names are restricted to [A-Za-z0-9_-]; anything else must have
        # been replaced, and the mapping back to the verb must be unambiguous.
        illegal = [n for n in robot_tools
                   if not all(c.isalnum() or c in "_-" for c in n)]
        out.append(
            SuiteAssertion(reverse, False,
                           f"tool names outside [A-Za-z0-9_-]: {illegal}")
            if illegal else
            SuiteAssertion(reverse, True) if len(robot_tools) == len(
                {n for n in robot_tools}) else
            SuiteAssertion(reverse, False, "duplicate tool names published"))

        # §16.4: an opaque or absent params_schema becomes an open object
        # schema. A tool with no inputSchema at all would leave a caller
        # guessing, which is what the fallback exists to prevent.
        schemaless = [t["name"] for t in tools
                      if t["name"] in robot_tools and not t.get("inputSchema")]
        out.append(
            SuiteAssertion(schema, False, f"tools with no inputSchema: {schemaless}")
            if schemaless else SuiteAssertion(schema, True))
        return out

    # ---- §16.5 tool-list change notifications ----

    def _list_changed_on_select(self, h, target) -> SuiteAssertion:
        name = "gateway_mcp.list_changed_on_select"
        if h.notifications() is None:
            return _skip(name, "tier does not observe notifications")
        if not _await_count(h.notifications, 1):
            return SuiteAssertion(
                name, False,
                "no tools/listChanged after selection; a client would keep "
                "calling tools that no longer exist")
        return SuiteAssertion(name, True)

    def _release_unpublishes(self, h, target) -> SuiteAssertion:
        name = "gateway_mcp.release_unpublishes_robot_tools"
        result = h.call_tool("release_robot", {})
        if not result["ok"]:
            return SuiteAssertion(name, False,
                                  f"release_robot failed: {result['code']}")
        extra = {t["name"] for t in h.list_tools()} - BASE_TOOLS
        if extra:
            return SuiteAssertion(name, False,
                                  f"robot tools still published after release: {sorted(extra)}")
        return SuiteAssertion(name, True)

    def _list_changed_on_release(self, h, target) -> SuiteAssertion:
        name = "gateway_mcp.list_changed_on_release"
        notes = _await_count(h.notifications, 2)
        if notes is None:
            return _skip(name, "tier does not observe notifications")
        if len(notes) < 2:
            return SuiteAssertion(
                name, False,
                f"expected a listChanged for both select and release, saw {len(notes)}")
        return SuiteAssertion(name, True)

    # ---- §16.5 structured errors ----

    def _errors_are_structured(self, h, target) -> SuiteAssertion:
        name = "gateway_mcp.errors_are_structured"
        result = h.call_tool("select_robot", {"robot_id": "no-such-robot"})
        if result["ok"]:
            return SuiteAssertion(name, False, "selecting an unknown robot succeeded")
        if not result.get("code"):
            return SuiteAssertion(
                name, False,
                "error carried no code; §16.5 requires structured content, and "
                "no exception may escape as an unstructured server error")
        return SuiteAssertion(name, True)

    # ---- §16.4 collision, §16.2 atomicity ----

    def _collision_rejected(self, h, target) -> list[SuiteAssertion]:
        rejected = "gateway_mcp.collision_rejected"
        unbound = "gateway_mcp.failed_select_leaves_unbound"
        collide = getattr(h, "collide", None)
        if collide is None:
            return [_skip(rejected, "tier cannot forge a colliding advert"),
                    _skip(unbound, "tier cannot forge a colliding advert")]

        out = []
        with collide():
            result = h.call_tool("select_robot", {"robot_id": target})
            if result["ok"]:
                out.append(SuiteAssertion(rejected, False,
                                          "selection succeeded despite a tool-name collision"))
            elif result["code"] != "TOOL_NAME_COLLISION":
                out.append(SuiteAssertion(
                    rejected, False,
                    f"expected TOOL_NAME_COLLISION, got {result['code']!r}. §18 "
                    f"reserves INTERNAL for implementation defects, so reporting "
                    f"a bad advert under it blames the wrong component"))
            else:
                out.append(SuiteAssertion(rejected, True))

            held = h.session_open()
            if held is None:
                out.append(_skip(unbound, "tier cannot see gateway sessions"))
            elif held:
                out.append(SuiteAssertion(
                    unbound, False,
                    "a control session is still open after a failed selection; "
                    "§16.2 has no half-bound state and nothing will release it"))
            else:
                out.append(SuiteAssertion(unbound, True))
        return out
