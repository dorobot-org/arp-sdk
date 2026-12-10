"""A task-capable vendor node fixture, for the task-dispatch conformance suite.

Models the shape the shipped `aegis-ultra-task-dora-node` has, closely enough
that the suite's checks would have caught the defects that node actually
shipped:

- A dispatch backend that accepts or rejects a goal, then reports status
  asynchronously. Rejection is a first-class outcome, not an exception --
  observed live on a reference ARM64 robot host when Nav2's `waypoint_follower` was not active, and
  the node correctly reported `failed` in seconds rather than hanging.
- A *staleness filter* on incoming status, comparing the backend's stamps
  against the node's own clock. This is the F12 mechanism, and it is
  reproduced faithfully rather than described: give the node a wall clock and
  the backend a simulated one and the terminal state is silently discarded,
  exactly as it was on the real robot.

The clock is injected because that is the whole point. A fixture that read
`time.time()` internally could not express the bug it exists to catch.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Callable

#: Terminal task states. V2 §19.2 fixes this vocabulary.
TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled"})

#: Mirrors `Ros2Subscriber._STALE_SLACK_MS` in the shipped node.
STALE_SLACK_MS = 2000


class RejectedByBackend(Exception):
    """The dispatch backend refused the goal outright."""


class SimulatedTaskNode:
    """Accepts task assignments, streams progress, reports one terminal state.

    `clock_ms` supplies the node's own notion of now, and status events carry
    their own `stamp_ms`. When the two are on different time bases the
    staleness filter drops every status -- which is the defect, not a quirk of
    the fixture.
    """

    def __init__(self, robot_id: str = "sim-task-001", *,
                 clock_ms: Callable[[], int] | None = None,
                 accept: bool = True,
                 reject_reason: str = "backend refused the goal") -> None:
        self.robot_id = robot_id
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._accept = accept
        self._reject_reason = reject_reason
        self._lock = threading.Lock()
        self._seq = 0
        #: task_id -> {"subscribed_at_ms", "total", "completed", "state", "run_id"}
        self._tasks: dict[str, dict[str, Any]] = {}
        #: every message the node emitted, in order, as (kind, payload)
        self.emitted: list[tuple[str, dict[str, Any]]] = []

    # ----- outbound -----

    def _emit(self, kind: str, payload: dict[str, Any]) -> None:
        self._seq += 1
        payload = dict(payload, seq=self._seq, robot_id=self.robot_id)
        self.emitted.append((kind, payload))

    def messages(self, kind: str, task_id: str | None = None) -> list[dict[str, Any]]:
        return [p for k, p in self.emitted
                if k == kind and (task_id is None or p.get("task_id") == task_id)]

    # ----- inbound -----

    def on_task_assignment(self, assignment: dict[str, Any]) -> dict[str, Any]:
        """V2 §11: a task command returns promptly with {task_id, state}."""
        task_id = assignment["task_id"]
        waypoints = assignment.get("waypoints") or []
        with self._lock:
            if not self._accept:
                # Rejection is reported, not raised past the client. V2 §19.2:
                # a client must never have to infer the outcome from silence.
                self._emit("task_ack", {"task_id": task_id, "accepted": False,
                                        "reason": self._reject_reason})
                self._emit("task_progress", {"task_id": task_id, "state": "failed",
                                             "reason": self._reject_reason})
                return {"task_id": task_id, "state": "failed"}
            self._tasks[task_id] = {
                "subscribed_at_ms": self._clock_ms(),
                "total": len(waypoints),
                "completed": 0,
                "state": "running",
                "run_id": assignment.get("run_id"),
            }
            self._emit("task_ack", {"task_id": task_id, "accepted": True})
            self._emit("task_progress", {
                "task_id": task_id, "state": "running",
                "completed_waypoints": 0, "total_waypoints": len(waypoints),
                "progress_pct": 0.0})
        return {"task_id": task_id, "state": "running"}

    def on_backend_status(self, task_id: str, *, stamp_ms: int,
                          completed: int | None = None,
                          terminal: str | None = None) -> None:
        """A status event from the dispatch backend, carrying its own stamp.

        The staleness filter lives here, verbatim in spirit with the shipped
        node: anything stamped before the task subscribed is discarded.
        """
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task["state"] in TERMINAL_STATES:
                return
            cutoff = task["subscribed_at_ms"] - STALE_SLACK_MS
            if stamp_ms < cutoff:
                return                      # <- F12 lives exactly here
            if completed is not None:
                # Progress never goes backwards, whatever the backend says.
                task["completed"] = max(task["completed"], completed)
                total = task["total"]
                self._emit("task_progress", {
                    "task_id": task_id, "state": "running",
                    "completed_waypoints": task["completed"],
                    "total_waypoints": total,
                    "progress_pct": (task["completed"] / total) if total else 0.0})
            if terminal is not None:
                task["state"] = terminal
                self._emit("task_progress", {"task_id": task_id, "state": terminal,
                                             "completed_waypoints": task["completed"],
                                             "total_waypoints": task["total"]})

    def on_task_control(self, control: dict[str, Any]) -> dict[str, Any]:
        """V2 §19.2: cancel is idempotent. §20: stale run ids are rejected."""
        task_id = control.get("task_id")
        kind = str(control.get("kind", "")).lower()
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return {"accepted": False, "error": "UNKNOWN_TASK",
                        "detail": f"no task {task_id!r}"}
            run_id = control.get("run_id")
            if run_id is not None and task["run_id"] is not None and run_id != task["run_id"]:
                return {"accepted": False, "error": "STALE_RUN_ID",
                        "detail": f"control targets run {run_id!r}, task is {task['run_id']!r}"}
            if kind != "cancel":
                return {"accepted": False, "error": "UNSUPPORTED_CONTROL"}
            if task["state"] in TERMINAL_STATES:
                # Idempotent: a second cancel is accepted and changes nothing.
                return {"accepted": True, "state": task["state"]}
            task["state"] = "cancelled"
            self._emit("task_progress", {"task_id": task_id, "state": "cancelled",
                                         "completed_waypoints": task["completed"],
                                         "total_waypoints": task["total"]})
            return {"accepted": True, "state": "cancelled"}
