"""TaskSuite — verifies task dispatch against SPEC-VENDOR-NODE-V2 §11, §19.2, §20.

Eight assertions:
  - acceptance_is_prompt_and_identified   §11
  - progress_is_observable                §19.2
  - progress_is_monotonic                 §19.2
  - terminal_state_in_vocabulary          §19.2
  - rejection_is_reported_not_silent      §19.2
  - cancel_is_idempotent                  §19.2
  - stale_run_id_rejected                 §20
  - terminal_survives_offset_clock        §23, proposed by F12

The last one is the reason this suite exists. Every other check here would
pass against a node that reports a finished mission as `running` forever,
because on a single clock nothing is wrong. V2 requires timestamps (§9.3, §21)
but never says what they are measured against, so a node comparing its status
source's stamps to its own clock is conformant today and silently wrong the
moment the two disagree. That is F12 in the change register, and it was
observed on real hardware before it was written down.

Unlike the lifecycle suite this one drives the node directly rather than
through Transport.send: task dispatch is an asynchronous, multi-message
exchange, and the property under test is *which messages appear over time*,
not a request/response pair. `node` is a SimulatedTaskNode or anything with
the same four methods.
"""

from __future__ import annotations

from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion
from arp_sdk.conformance.task_sim import TERMINAL_STATES

#: Numbers measured on a reference ARM64 robot host 2026-09-07: Gazebo's /clock against the host's
#: wall clock, a factor of about 6,700. Used verbatim so the check exercises
#: the offset that actually occurred rather than a tidy round number.
SIM_CLOCK_MS = 267_381_053
WALL_CLOCK_MS = 1_788_800_078_638


class TaskSuite:
    name = "task"

    def __init__(self, node_factory: Any) -> None:
        """`node_factory(**kwargs) -> node` builds a fresh node per check.

        A factory rather than one shared node: several checks need a node in a
        specific starting condition (rejecting, on a shifted clock), and a
        suite that mutated one node would make its own checks order-dependent.
        """
        self._factory = node_factory

    def run(self, transport: Any, target: str) -> list[SuiteAssertion]:
        return [
            self._acceptance_is_prompt(),
            self._progress_is_observable(),
            self._progress_is_monotonic(),
            self._terminal_in_vocabulary(),
            self._rejection_is_reported(),
            self._cancel_is_idempotent(),
            self._stale_run_id_rejected(),
            self._terminal_survives_offset_clock(),
        ]

    # ----- helpers -----

    def _running_task(self, node, task_id="t-1", n=3, run_id="run-1"):
        return node.on_task_assignment(
            {"task_id": task_id, "run_id": run_id,
             "waypoints": [{"x": float(i), "y": 0.0} for i in range(n)]})

    @staticmethod
    def _states(node, task_id):
        return [p.get("state") for p in node.messages("task_progress", task_id)]

    # ----- assertions -----

    def _acceptance_is_prompt(self) -> SuiteAssertion:
        """§11: a task command returns {task_id, state:"running"} on acceptance."""
        node = self._factory(clock_ms=lambda: 1_000)
        ack = self._running_task(node)
        missing = [k for k in ("task_id", "state") if k not in ack]
        if missing:
            return SuiteAssertion("task.acceptance_is_prompt_and_identified", False,
                                  f"acceptance omitted {missing}; got {ack}")
        if ack["state"] != "running":
            return SuiteAssertion("task.acceptance_is_prompt_and_identified", False,
                                  f"§11 requires state 'running' on acceptance; got {ack['state']!r}")
        return SuiteAssertion("task.acceptance_is_prompt_and_identified", True)

    def _progress_is_observable(self) -> SuiteAssertion:
        """§19.2: transitions MUST be observable; success is never inferred."""
        node = self._factory(clock_ms=lambda: 1_000)
        self._running_task(node)
        node.on_backend_status("t-1", stamp_ms=1_500, completed=1)
        node.on_backend_status("t-1", stamp_ms=2_000, completed=3)
        node.on_backend_status("t-1", stamp_ms=2_500, terminal="succeeded")
        states = self._states(node, "t-1")
        # "at least one intermediate frame" is the point: a node that emits
        # only acceptance and a terminal leaves a client with nothing to
        # distinguish a working mission from a hung one.
        intermediate = [s for s in states if s == "running"]
        if len(intermediate) < 2:
            return SuiteAssertion("task.progress_is_observable", False,
                                  f"only {len(intermediate)} running frame(s); a client "
                                  f"cannot distinguish progress from a hang. states={states}")
        if states[-1] not in TERMINAL_STATES:
            return SuiteAssertion("task.progress_is_observable", False,
                                  f"no terminal state reported; states={states}")
        return SuiteAssertion("task.progress_is_observable", True)

    def _progress_is_monotonic(self) -> SuiteAssertion:
        """Completed count never decreases, even when the backend regresses."""
        node = self._factory(clock_ms=lambda: 1_000)
        self._running_task(node)
        node.on_backend_status("t-1", stamp_ms=1_500, completed=2)
        node.on_backend_status("t-1", stamp_ms=1_600, completed=1)   # backend regresses
        counts = [p.get("completed_waypoints") for p in node.messages("task_progress", "t-1")
                  if p.get("completed_waypoints") is not None]
        if counts != sorted(counts):
            return SuiteAssertion("task.progress_is_monotonic", False,
                                  f"completed_waypoints went backwards: {counts}")
        return SuiteAssertion("task.progress_is_monotonic", True)

    def _terminal_in_vocabulary(self) -> SuiteAssertion:
        """§19.2: terminal states are exactly succeeded | failed | cancelled."""
        seen = {}
        for terminal in ("succeeded", "failed"):
            node = self._factory(clock_ms=lambda: 1_000)
            self._running_task(node, task_id=terminal)
            node.on_backend_status(terminal, stamp_ms=1_500, terminal=terminal)
            seen[terminal] = self._states(node, terminal)[-1]
        node = self._factory(clock_ms=lambda: 1_000)
        self._running_task(node, task_id="c")
        node.on_task_control({"task_id": "c", "kind": "cancel"})
        seen["cancelled"] = self._states(node, "c")[-1]
        bad = {k: v for k, v in seen.items() if v not in TERMINAL_STATES}
        if bad:
            return SuiteAssertion("task.terminal_state_in_vocabulary", False,
                                  f"states outside §19.2 vocabulary: {bad}")
        return SuiteAssertion("task.terminal_state_in_vocabulary", True)

    def _rejection_is_reported(self) -> SuiteAssertion:
        """A refused goal ends as `failed`, promptly, not as silence.

        Observed live: with Nav2's waypoint_follower inactive the vendor node
        reported `nav2 goal REJECTED` -> `state=failed` within seconds. That is
        correct and was untested until now.
        """
        node = self._factory(clock_ms=lambda: 1_000, accept=False)
        ack = self._running_task(node, task_id="r-1")
        states = self._states(node, "r-1")
        if not states or states[-1] != "failed":
            return SuiteAssertion("task.rejection_is_reported_not_silent", False,
                                  f"rejected goal did not report 'failed'; states={states}")
        acks = node.messages("task_ack", "r-1")
        if not acks or acks[-1].get("accepted") is not False:
            return SuiteAssertion("task.rejection_is_reported_not_silent", False,
                                  f"rejection not reported on task_ack; got {acks}")
        if ack.get("state") != "failed":
            return SuiteAssertion("task.rejection_is_reported_not_silent", False,
                                  f"acceptance return did not say failed; got {ack}")
        return SuiteAssertion("task.rejection_is_reported_not_silent", True)

    def _cancel_is_idempotent(self) -> SuiteAssertion:
        """§19.2: cancel is idempotent -- twice accepted, one terminal frame."""
        node = self._factory(clock_ms=lambda: 1_000)
        self._running_task(node, task_id="k-1")
        first = node.on_task_control({"task_id": "k-1", "kind": "cancel"})
        second = node.on_task_control({"task_id": "k-1", "kind": "cancel"})
        if not (first.get("accepted") and second.get("accepted")):
            return SuiteAssertion("task.cancel_is_idempotent", False,
                                  f"second cancel not accepted: first={first} second={second}")
        cancels = [s for s in self._states(node, "k-1") if s == "cancelled"]
        if len(cancels) != 1:
            return SuiteAssertion("task.cancel_is_idempotent", False,
                                  f"expected exactly one terminal frame; got {len(cancels)}")
        return SuiteAssertion("task.cancel_is_idempotent", True)

    def _stale_run_id_rejected(self) -> SuiteAssertion:
        """§20: control targeting a stale run id MUST be rejected."""
        node = self._factory(clock_ms=lambda: 1_000)
        self._running_task(node, task_id="s-1", run_id="run-current")
        res = node.on_task_control({"task_id": "s-1", "kind": "cancel",
                                    "run_id": "run-previous"})
        if res.get("accepted"):
            return SuiteAssertion("task.stale_run_id_rejected", False,
                                  "cancel with a stale run_id was accepted; §20 requires rejection")
        if "cancelled" in self._states(node, "s-1"):
            return SuiteAssertion("task.stale_run_id_rejected", False,
                                  "stale-run cancel was rejected but still cancelled the task")
        return SuiteAssertion("task.stale_run_id_rejected", True)

    def _terminal_survives_offset_clock(self) -> SuiteAssertion:
        """F12: the terminal state MUST survive a status source on another clock.

        The node's status arrives stamped on the backend's time base. Here that
        base is offset from host wall time by the factor measured on a reference ARM64 robot host. A
        node that compares those stamps against its own wall clock discards
        every status, and the mission it just finished reports `running`
        forever -- an inverted failure, which is what makes it expensive: the
        operator investigates the one part of the system that worked.
        """
        node = self._factory(clock_ms=lambda: SIM_CLOCK_MS)
        self._running_task(node, task_id="f12")
        node.on_backend_status("f12", stamp_ms=SIM_CLOCK_MS + 1_000, completed=3)
        node.on_backend_status("f12", stamp_ms=SIM_CLOCK_MS + 2_000, terminal="succeeded")
        states = self._states(node, "f12")
        if not states or states[-1] != "succeeded":
            return SuiteAssertion(
                "task.terminal_survives_offset_clock", False,
                f"terminal state lost: the node's clock and its status source "
                f"disagree, so the staleness filter discarded every status. "
                f"states={states} (F12)")
        return SuiteAssertion("task.terminal_survives_offset_clock", True)
