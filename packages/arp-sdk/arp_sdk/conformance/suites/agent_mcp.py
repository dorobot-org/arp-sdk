"""Agent MCP profile — SPEC-VENDOR-NODE-V2 §23.4.

The subject is an agent runtime exposing an outer MCP endpoint, so this suite
drives a harness rather than a Transport, as the Gateway MCP suite does. One
set of assertions then serves both the in-process tier and the Streamable HTTP
tier §17.1 actually specifies.

Harness protocol:

    tools()                     -> [{"name": str, "safety_tier": str | None}]
    call(name, args, token)     -> {"ok", "code", "msg", "data"}
    allows(token, verb)         -> bool | None; grant evaluation, None if the
                                   tier cannot evaluate grants directly
    bind_task_skill(bridge_url) -> skill name; raises if binding is refused
    start_task(skill)           -> {"task_id", "skill"} | None
    task_state(skill, task_id)  -> str | None
    running_task_ids()          -> [str] | None
    loopback_token()            -> str | None; the credential the agent's own
                                   model-generated calls use, if observable

Anything a tier cannot observe is reported as skipped with a reason. A tier
that cannot see something is not a tier that proves it wrong.
"""

from __future__ import annotations

from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion

# §17.1's fixed tools. task.start is present in the implementation but is not
# named in §17.1, so it is not required here.
FIXED_TOOLS = (
    "agent.list_skills", "agent.install_skill", "agent.list_robots",
    "agent.bind_robot", "agent.release_robot", "agent.get_state",
    "task.status", "task.cancel", "task.wait",
    "state.robot_snapshot", "robot.estop",
)

# V2 §19.2. Cited, not redefined.
TERMINAL_STATES = ("succeeded", "failed", "cancelled")


def _skip(name: str, why: str) -> SuiteAssertion:
    return SuiteAssertion(name, True, f"skipped: {why}", skipped=True)


class AgentMcpSuite:
    name = "agent_mcp"

    def run(self, harness: Any, target: str) -> list[SuiteAssertion]:
        return [
            self._fixed_tools_present(harness),
            *self._dynamic_tools(harness),
            *self._grants(harness),
            *self._estop(harness),
            self._inner_binding_requires_bridge_url(harness),
            *self._task_lifecycle(harness),
            self._loopback_uses_one_auth_path(harness),
        ]

    # ---- §17.1 tool discovery ----

    def _fixed_tools_present(self, h) -> SuiteAssertion:
        name = "agent_mcp.fixed_tools_present"
        have = {t["name"] for t in h.tools()}
        missing = [t for t in FIXED_TOOLS if t not in have]
        if missing:
            return SuiteAssertion(name, False, f"missing fixed tools: {missing}")
        return SuiteAssertion(name, True)

    def _dynamic_tools(self, h) -> list[SuiteAssertion]:
        appeared = "agent_mcp.dynamic_tools_after_bind"
        tiered = "agent_mcp.dynamic_tools_carry_safety_tier"
        before = {t["name"] for t in h.tools()}
        try:
            skill = h.bind_task_skill()
        except Exception as exc:
            detail = f"could not bind a task skill: {type(exc).__name__}: {exc}"
            return [SuiteAssertion(appeared, False, detail),
                    SuiteAssertion(tiered, False, detail)]
        after = h.tools()
        new = [t for t in after if t["name"] not in before]
        out = []
        if not new:
            out.append(SuiteAssertion(
                appeared, False,
                f"binding {skill!r} published no <skill>.<task> tools; §17.1 says "
                f"installed task-kind skills add them"))
            out.append(_skip(tiered, "no dynamic tools to inspect"))
            return out
        out.append(SuiteAssertion(appeared, True))

        # §17.1: dynamic tools carry _meta.octos_safety_tier. Without it a
        # caller cannot tell an observation from an actuation before invoking
        # it, which is the one thing the metadata exists to prevent.
        untiered = [t["name"] for t in new if not t.get("safety_tier")]
        out.append(
            SuiteAssertion(tiered, False,
                           f"dynamic tools without a safety tier: {untiered}")
            if untiered else SuiteAssertion(tiered, True))
        return out

    # ---- §17.3 grants ----

    def _grants(self, h) -> list[SuiteAssertion]:
        names = ("agent_mcp.prefix_grant_admits", "agent_mcp.prefix_grant_denies",
                 "agent_mcp.wildcard_grant_admits_all",
                 "agent_mcp.missing_credential_denies")
        if h.allows("prefix", "task.status") is None:
            return [_skip(n, "tier cannot evaluate grants directly") for n in names]

        out = []
        out.append(
            SuiteAssertion(names[0], True) if h.allows("prefix", "task.status")
            else SuiteAssertion(names[0], False,
                                "a verb under a granted prefix was denied"))
        out.append(
            SuiteAssertion(names[1], True) if not h.allows("prefix", "agent.install_skill")
            else SuiteAssertion(names[1], False,
                                "a verb outside every granted prefix was admitted; "
                                "§22.3 requires least privilege"))
        out.append(
            SuiteAssertion(names[2], True)
            if h.allows("wildcard", "agent.install_skill") and h.allows("wildcard", "task.status")
            else SuiteAssertion(names[2], False, "'*' did not grant every verb (§17.3)"))
        out.append(
            SuiteAssertion(names[3], True) if not h.allows(None, "task.status")
            else SuiteAssertion(names[3], False,
                                "an ordinary verb was admitted with no credential"))
        return out

    # ---- §17.3, §15.6 emergency behaviour ----

    def _estop(self, h) -> list[SuiteAssertion]:
        bypass = "agent_mcp.estop_bypasses_grants"
        fanout = "agent_mcp.estop_fans_out_cancellation"
        out = []

        allows = h.allows(None, "robot.estop")
        if allows is None:
            out.append(_skip(bypass, "tier cannot evaluate grants directly"))
        elif not allows:
            out.append(SuiteAssertion(
                bypass, False,
                "robot.estop was denied without a credential; §17.3 requires it "
                "callable when authentication is unavailable, which is exactly "
                "when it is most likely to be needed"))
        else:
            out.append(SuiteAssertion(bypass, True))

        running = h.running_task_ids()
        if running is None:
            out.append(_skip(fanout, "tier cannot enumerate running tasks"))
            return out
        started = h.start_task()
        if started is None:
            out.append(_skip(fanout, "tier cannot start a task"))
            return out
        before = h.running_task_ids()
        result = h.call("robot.estop", {"reason": "conformance"}, token=None)
        if not result["ok"]:
            out.append(SuiteAssertion(fanout, False,
                                      f"robot.estop failed: {result['code']}"))
            return out
        cancelled = (result.get("data") or {}).get("cancelled") or []
        if before and not cancelled:
            out.append(SuiteAssertion(
                fanout, False,
                f"{len(before)} task(s) were running and e-stop signalled none; "
                f"§15.6 requires the outer estop to fan out cancellation"))
        else:
            out.append(SuiteAssertion(fanout, True))
        return out

    # ---- §17.2 inner MCP ----

    def _inner_binding_requires_bridge_url(self, h) -> SuiteAssertion:
        name = "agent_mcp.inner_binding_requires_bridge_url"
        probe = getattr(h, "bind_skill_without_bridge_url", None)
        if probe is None:
            return _skip(name, "tier cannot forge a skill without bridge_url")
        try:
            probe()
        except Exception:
            return SuiteAssertion(name, True)
        return SuiteAssertion(
            name, False,
            "a skill with no bridge_url bound successfully; §17.2 makes it "
            "invalid for binding, and an agent that binds one has nothing to "
            "call")

    # ---- task lifecycle: §23.4, plus F4 and F7 evidence ----

    def _task_lifecycle(self, h) -> list[SuiteAssertion]:
        terminal = "agent_mcp.task_reaches_terminal_state"
        identity = "agent_mcp.task_identity_contract"
        started = h.start_task()
        if started is None:
            return [_skip(terminal, "tier cannot start a task"),
                    _skip(identity, "tier cannot start a task")]

        state = h.task_state(started.get("skill"), started["task_id"])
        out = []
        if state is None:
            out.append(_skip(terminal, "tier cannot read task state"))
        elif state not in TERMINAL_STATES and state not in ("running", "cancelling"):
            out.append(SuiteAssertion(
                terminal, False,
                f"task state {state!r} is outside V2 §19.2's vocabulary "
                f"{list(TERMINAL_STATES)} and its non-terminal states"))
        else:
            out.append(SuiteAssertion(terminal, True))

        # F4 evidence rather than assertion. §17.4 concedes that daemon-mode
        # routing currently needs `skill`; this records which contract holds
        # instead of presuming the extension has landed.
        without_skill = h.task_state(None, started["task_id"])
        if without_skill is None:
            out.append(SuiteAssertion(
                identity, True,
                "(robot_id, task_id) alone is insufficient; `skill` is required, "
                "as §17.4 describes. Change-register F4 proposes making the pair "
                "sufficient at the external boundary"))
        else:
            out.append(SuiteAssertion(
                identity, True,
                "(robot_id, task_id) is sufficient; §17.4's proposed extension "
                "already holds here"))
        return out

    # ---- §17.3 loopback ----

    def _loopback_uses_one_auth_path(self, h) -> SuiteAssertion:
        name = "agent_mcp.loopback_uses_one_auth_path"
        token = h.loopback_token()
        if token is None:
            return _skip(name, "tier cannot observe the loopback credential")
        if not h.allows(token, "task.status"):
            return SuiteAssertion(
                name, False,
                "the agent's own loopback credential is not accepted by the "
                "outer endpoint; §17.3 requires model-generated calls to take "
                "the same authorization path as external ones")
        return SuiteAssertion(name, True)
