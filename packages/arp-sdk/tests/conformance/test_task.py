"""Task-dispatch conformance: the happy path, and proof each check can fail.

The second half is the point. E1 in the V2 change register exists because this
framework once reported skipped checks as passing; a suite that goes green
against a conformant node proves nothing unless it goes red against a broken
one. Every assertion below is paired with a node mutated to violate exactly
the property it names.
"""

from __future__ import annotations

import pytest

from arp_sdk.conformance.suites.task import (SIM_CLOCK_MS, WALL_CLOCK_MS,
                                                    TaskSuite)
from arp_sdk.conformance.task_sim import SimulatedTaskNode


def _run(factory) -> dict[str, tuple[bool, str]]:
    return {a.name: (a.passed, a.detail)
            for a in TaskSuite(factory).run(None, "sim-task-001")}


def test_conformant_node_passes_every_check():
    results = _run(SimulatedTaskNode)
    failed = {k: v[1] for k, v in results.items() if not v[0]}
    assert not failed, f"conformant fixture failed: {failed}"
    assert len(results) == 8


# --- each check, against a node that violates exactly its property ----------

def test_acceptance_without_state_is_caught():
    class NoState(SimulatedTaskNode):
        def on_task_assignment(self, a):
            super().on_task_assignment(a)
            return {"task_id": a["task_id"]}          # §11 requires state too
    passed, detail = _run(NoState)["task.acceptance_is_prompt_and_identified"]
    assert not passed and "state" in detail


def test_silent_node_is_caught():
    """Emits acceptance and a terminal, nothing between. §19.2."""
    class Silent(SimulatedTaskNode):
        def on_backend_status(self, task_id, *, stamp_ms, completed=None, terminal=None):
            if terminal is not None:
                super().on_backend_status(task_id, stamp_ms=stamp_ms, terminal=terminal)
    passed, detail = _run(Silent)["task.progress_is_observable"]
    assert not passed and "hang" in detail


def test_regressing_progress_is_caught():
    class Regressing(SimulatedTaskNode):
        def on_backend_status(self, task_id, *, stamp_ms, completed=None, terminal=None):
            with self._lock:
                task = self._tasks.get(task_id)
                if task is not None and completed is not None:
                    task["completed"] = completed      # no max(): accepts a regression
                    self._emit("task_progress", {
                        "task_id": task_id, "state": "running",
                        "completed_waypoints": completed,
                        "total_waypoints": task["total"]})
                    return
            super().on_backend_status(task_id, stamp_ms=stamp_ms,
                                      completed=completed, terminal=terminal)
    passed, detail = _run(Regressing)["task.progress_is_monotonic"]
    assert not passed and "backwards" in detail


def test_terminal_state_outside_vocabulary_is_caught():
    class Vendorish(SimulatedTaskNode):
        def on_backend_status(self, task_id, *, stamp_ms, completed=None, terminal=None):
            # "complete" is not one of V2 §19.2's three terminal states.
            terminal = "complete" if terminal == "succeeded" else terminal
            super().on_backend_status(task_id, stamp_ms=stamp_ms,
                                      completed=completed, terminal=terminal)
    passed, detail = _run(Vendorish)["task.terminal_state_in_vocabulary"]
    assert not passed and "vocabulary" in detail


def test_silent_rejection_is_caught():
    """The failure mode that hangs a dispatcher: refuse, and say nothing."""
    class SilentReject(SimulatedTaskNode):
        def on_task_assignment(self, a):
            if not self._accept:
                return {"task_id": a["task_id"], "state": "running"}   # a lie
            return super().on_task_assignment(a)
    passed, detail = _run(SilentReject)["task.rejection_is_reported_not_silent"]
    assert not passed


def test_non_idempotent_cancel_is_caught():
    class DoubleCancel(SimulatedTaskNode):
        def on_task_control(self, control):
            with self._lock:
                task = self._tasks.get(control.get("task_id"))
                if task is not None:
                    task["state"] = "running"          # forget it already cancelled
            return super().on_task_control(control)
    passed, detail = _run(DoubleCancel)["task.cancel_is_idempotent"]
    assert not passed and "terminal frame" in detail


def test_stale_run_id_accepted_is_caught():
    class IgnoresRunId(SimulatedTaskNode):
        def on_task_control(self, control):
            return super().on_task_control({k: v for k, v in control.items()
                                            if k != "run_id"})
    passed, detail = _run(IgnoresRunId)["task.stale_run_id_rejected"]
    assert not passed and "stale run_id" in detail


def test_wall_clock_node_loses_terminal_state():
    """F12, reproduced: the defect the shipped node actually had.

    `aegis-ultra-task-dora-node` 0.3.0 builds its clock as
    `int(time.time() * 1000)` and cannot be told otherwise. Here that is a node
    which ignores the clock it is given and reads wall time, while its status
    source stamps on another base.

    It fails the offset-clock check by name. It also fails two others, and that
    is worth stating rather than hiding: an earlier version of this test
    asserted the offset check would be the *only* one to catch it, and that was
    simply wrong -- every check that feeds the node stamps on the injected
    clock's base trips the same staleness filter. The suite catches this defect
    in three places, which is a better outcome than the one it was written to
    expect.

    What stays true is the reason F12 belongs in the specification: on a single
    consistent clock the node is faultless (see the happy-path test), so no
    amount of testing a node against itself reveals it.
    """
    def wall_clock_node(**kwargs):
        kwargs["clock_ms"] = lambda: WALL_CLOCK_MS      # ignores what it is given
        return SimulatedTaskNode(**kwargs)

    results = _run(wall_clock_node)
    passed, detail = results["task.terminal_survives_offset_clock"]
    assert not passed, "a wall-clock node must fail the offset-clock check"
    assert "F12" in detail and "staleness filter" in detail

    caught = sorted(k for k, (p, _) in results.items() if not p)
    assert caught == [
        "task.progress_is_observable",
        "task.terminal_state_in_vocabulary",
        "task.terminal_survives_offset_clock",
    ], f"unexpected set of checks caught the wall-clock node: {caught}"


def test_sim_and_wall_clocks_really_do_differ():
    """Guards the constants: if these ever converge the check is vacuous."""
    assert WALL_CLOCK_MS / SIM_CLOCK_MS > 1000
