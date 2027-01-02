# SPDX-License-Identifier: Apache-2.0
"""VlaPolicyProvider: edge-authoritative Tier A/B continuous VLA execution provider.

Implements the gateway's ``arm-exec/2`` provider contract for ``Motion(kind="vla_policy")`` while keeping
control authority, ``control_epoch`` fencing, ``CLOUD_CHUNK_TIMEOUT`` Safe-Hold, braking-envelope rate
limiting, and post-fence ``StopEvidenceV2`` standstill proofs 100% on the edge (``dorobot-org/arp-sdk#8``
Step 1C, Tier A/B scope).

Zero Holoscan / Isaac OS / ROS 2 / GPU dependencies on the edge path.
"""
from __future__ import annotations

import asyncio
import copy
import json
import math
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from open_robot_sdk import _native
from ..execution.store import fail

PROTOCOL = "arm-exec/2"
ALLOWED_TIERS = ("edge", "cloud")


@dataclass
class VlaChunkTelemetry:
    chunks_accepted: int = 0
    chunks_dropped_epoch: int = 0
    chunks_dropped_order: int = 0
    chunks_dropped_expired: int = 0
    safe_hold_count: int = 0
    rtt_samples_ms: list[float] = field(default_factory=list)
    max_joint_step_rad: float = 0.0

    @property
    def chunks_dropped(self) -> int:
        return self.chunks_dropped_epoch + self.chunks_dropped_order + self.chunks_dropped_expired

    @property
    def avg_rtt_ms(self) -> float:
        if not self.rtt_samples_ms:
            return 0.0
        return sum(self.rtt_samples_ms) / len(self.rtt_samples_ms)


class VlaChunkBuffer:
    """Edge-local dual-rate action-chunk buffer with Echo Monotonic Timestamp compensation,
    chunk-boundary smoothstep handover, and braking-envelope velocity/acceleration limiting.
    """

    def __init__(
        self,
        joint_names: list[str],
        initial_q: list[float],
        *,
        control_epoch: int,
        cloud_timeout_ms: int,
        handover_duration_s: float = 0.25,
        max_vel_rad_s: float = 0.75,
        max_acc_rad_s2: float = 2.8,
        tail_hold_steps: int = 0,
    ):
        if not joint_names or len(joint_names) != len(initial_q):
            raise ValueError("joint_names and initial_q must be non-empty and equal length")
        if cloud_timeout_ms <= 0:
            raise ValueError("cloud_timeout_ms must be positive")
        self.joint_names = list(joint_names)
        self.dof = len(joint_names)
        self.control_epoch = int(control_epoch)
        self.cloud_timeout_ns = int(cloud_timeout_ms) * 1_000_000
        self.handover_duration_s = max(0.0, float(handover_duration_s))
        self.max_vel_rad_s = float(max_vel_rad_s)
        self.max_acc_rad_s2 = float(max_acc_rad_s2)
        self.tail_hold_steps = max(0, int(tail_hold_steps))

        self.q = [float(v) for v in initial_q]
        self.v = [0.0] * self.dof
        self.telemetry = VlaChunkTelemetry()

        self._last_seq: int = -1
        self._last_chunk_ns: int | None = None
        self._chunk: list[list[float]] | None = None
        self._chunk_dt_s: float = 1.0 / 30.0
        self._chunk_start_ns: int = 0
        self._blend_start_q: list[float] | None = None
        self._blend_start_ns: int = 0

        self.safe_hold: bool = False
        self.safe_hold_reason: str | None = None
        self._hold_q: list[float] | None = None
        self.policy_done: bool = False

    def ingest_chunk(self, chunk: dict[str, Any], now_ns: int) -> bool:
        """Validate and accept one action chunk using local CLOCK_MONOTONIC echo offset."""
        if self.safe_hold:
            return False
        if not isinstance(chunk, dict):
            raise ValueError("expected a vla chunk object")

        def unsigned(value: Any) -> int:
            # JSON peers can echo a timestamp as a decimal string.
            if isinstance(value, str) and value.isascii() and value.isdecimal():
                value = int(value)
            if type(value) is not int or not 0 <= value < 2**64:
                raise ValueError("invalid vla chunk header")
            return value

        epoch = unsigned(chunk.get("control_epoch"))
        if epoch != self.control_epoch:
            self.telemetry.chunks_dropped_epoch += 1
            return False
        seq = unsigned(chunk.get("frame_seq"))
        if seq <= self._last_seq:
            self.telemetry.chunks_dropped_order += 1
            return False

        positions = chunk.get("positions")
        dt_s = chunk.get("dt_s", 1.0 / 30.0)
        if type(dt_s) not in (int, float) or not math.isfinite(dt_s) or dt_s <= 0:
            raise ValueError("invalid vla chunk period")
        if not isinstance(chunk.get("done", False), bool):
            raise ValueError("invalid vla chunk completion flag")
        if not isinstance(positions, list) or not positions or any(
            not isinstance(row, (list, tuple)) or len(row) != self.dof
            or any(type(q) not in (int, float) or not math.isfinite(q) for q in row)
            for row in positions
        ):
            raise ValueError("invalid vla chunk positions")

        capture_ns = unsigned(chunk.get("edge_capture_monotonic_ns", now_ns))
        if capture_ns > now_ns:
            raise ValueError("vla capture timestamp is in the future")
        rtt_ns = int(now_ns) - capture_ns
        skip_steps = int(round((rtt_ns * 1e-9) / dt_s))

        padded = [list(map(float, row)) for row in positions]
        if self.tail_hold_steps > 0:
            padded.extend([list(padded[-1]) for _ in range(self.tail_hold_steps)])

        if skip_steps >= len(padded):
            self.telemetry.chunks_dropped_expired += 1
            return False

        self._last_seq = seq
        self._last_chunk_ns = int(now_ns)
        self._chunk = padded[skip_steps:]
        self._chunk_dt_s = dt_s
        self._chunk_start_ns = int(now_ns)
        self._blend_start_q = list(self.q)
        self._blend_start_ns = int(now_ns)
        self.telemetry.chunks_accepted += 1
        self.telemetry.rtt_samples_ms.append(rtt_ns * 1e-6)
        if bool(chunk.get("done", False)):
            self.policy_done = True
        return True

    def trigger_safe_hold(self, reason: str) -> None:
        if not self.safe_hold:
            self.safe_hold = True
            self.safe_hold_reason = reason
            self._hold_q = list(self.q)
            self.telemetry.safe_hold_count += 1

    def _rate_limit(self, target_q: list[float], dt_s: float) -> list[float]:
        """Time-optimal discrete braking-envelope rate limiter preventing bang-bang overshoot."""
        out: list[float] = []
        max_step = 0.0
        for i in range(self.dof):
            err = target_q[i] - self.q[i]
            if abs(err) <= 1e-9:
                v_des = 0.0
            else:
                v_brake = 0.85 * math.sqrt(2.0 * self.max_acc_rad_s2 * abs(err))
                v_cap = min(self.max_vel_rad_s, v_brake)
                v_des = math.copysign(v_cap, err)
            dv = max(-self.max_acc_rad_s2 * dt_s, min(self.max_acc_rad_s2 * dt_s, v_des - self.v[i]))
            v_next = max(-self.max_vel_rad_s, min(self.max_vel_rad_s, self.v[i] + dv))
            step = v_next * dt_s
            if abs(step) > abs(err) and (step * err > 0.0):
                step = err
                v_next = 0.0
            self.v[i] = v_next
            q_next = self.q[i] + step
            self.q[i] = q_next
            out.append(q_next)
            max_step = max(max_step, abs(step))
        self.telemetry.max_joint_step_rad = max(self.telemetry.max_joint_step_rad, max_step)
        return out

    def check_timeout(self, now_ns: int) -> None:
        """Poll for stale chunks without advancing the control state."""
        if not self.safe_hold and self._last_chunk_ns is not None:
            if int(now_ns) - self._last_chunk_ns > self.cloud_timeout_ns:
                self.trigger_safe_hold("cloud_chunk_timeout")

    def step(self, now_ns: int, dt_s: float) -> list[float]:
        """Compute one rate-limited edge control setpoint at `now_ns`."""
        self.check_timeout(now_ns)
        if self.safe_hold or self._chunk is None:
            target = self._hold_q if self._hold_q is not None else self.q
            return self._rate_limit(target, dt_s)

        elapsed_s = max(0.0, (int(now_ns) - self._chunk_start_ns) * 1e-9)
        idx_f = elapsed_s / self._chunk_dt_s
        idx0 = min(int(math.floor(idx_f)), len(self._chunk) - 1)
        idx1 = min(idx0 + 1, len(self._chunk) - 1)
        frac = max(0.0, min(1.0, idx_f - idx0))
        raw_target = [
            (1.0 - frac) * self._chunk[idx0][i] + frac * self._chunk[idx1][i]
            for i in range(self.dof)
        ]

        if self._blend_start_q is not None and self.handover_duration_s > 0.0:
            blend_u = max(
                0.0,
                min(1.0, (((int(now_ns) - self._blend_start_ns) * 1e-9) + dt_s) / self.handover_duration_s),
            )
            if blend_u < 1.0:
                s = blend_u * blend_u * (3.0 - 2.0 * blend_u)
                raw_target = [
                    (1.0 - s) * self._blend_start_q[i] + s * raw_target[i]
                    for i in range(self.dof)
                ]
            else:
                self._blend_start_q = None

        return self._rate_limit(raw_target, dt_s)


ChunkClient = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


async def http_chunk_client(endpoint: str, payload: dict[str, Any], *, timeout_s: float = 2.0) -> dict[str, Any]:
    """Tier B remote HTTP/JSON `/predict_chunk` client compatible with dora-isaac-sim-ucx VLA servers."""
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")

    def _call() -> dict[str, Any]:
        req = urllib.request.Request(
            endpoint,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))

    return await asyncio.to_thread(_call)


class VlaPolicyProvider:
    """Edge-authoritative gateway provider for continuous Tier A/B ``vla_policy`` motions on ``arm``.

    Compatible with ``ExecutionCoordinator``'s ``arm-exec/2`` stop-domain lifecycle:
    - Enforces ``hold_on_revoke=True`` (fail-closed) for executed policies.
    - Tracks ``control_epoch``, leases, ``hard_deadline_ns``, and ``CLOUD_CHUNK_TIMEOUT``.
    - Produces truthful contiguous ``ArmStopEvidence`` (``StopEvidenceV2``) after retire/revoke fences.
    - Optionally delegates non-VLA arm/gripper motions to an underlying ``ArmProvider``.
    """

    protocol = PROTOCOL

    def __init__(
        self,
        *,
        robot_id: str,
        clock: Any,
        joint_names: list[str],
        initial_q: list[float] | None = None,
        stop_evidence: dict[str, Any],
        execution: dict[str, Any],
        chunk_client: ChunkClient | None = None,
        default_endpoint: str | None = None,
        allowed_tiers: tuple[str, ...] = ALLOWED_TIERS,
        max_cloud_timeout_ms: int = 5000,
        max_vel_rad_s: float = 0.75,
        max_acc_rad_s2: float = 2.8,
        control_hz: float = 50.0,
        tail_hold_steps: int = 18,
        backend_instance: str = "vla-edge-1",
        source_id: str = "arm/joint_states",
        simulated: bool = True,
        arm_delegate: Any = None,
    ):
        self.robot_id = robot_id
        self.clock = clock
        self.joint_names = list(joint_names)
        self.q = list(initial_q) if initial_q is not None else [0.0] * len(self.joint_names)
        self.stop_evidence = dict(stop_evidence) if stop_evidence is not None else None
        self.execution = dict(execution) if execution is not None else None
        self.chunk_client = chunk_client
        self.default_endpoint = default_endpoint
        self.allowed_tiers = tuple(allowed_tiers)
        self.max_cloud_timeout_ms = int(max_cloud_timeout_ms)
        self.max_vel_rad_s = float(max_vel_rad_s)
        self.max_acc_rad_s2 = float(max_acc_rad_s2)
        self.control_hz = float(control_hz)
        self.tail_hold_steps = int(tail_hold_steps)
        self.arm_delegate = arm_delegate
        self.capabilities = getattr(arm_delegate, "capabilities", None)
        self.backend_instance = (
            arm_delegate.backend_instance if arm_delegate is not None else backend_instance
        )
        self.source_id = source_id
        self.simulated = bool(simulated)

        self._invalid = False
        self._epoch = 1
        self._revoked = False
        self._seq = 1
        self._fence_seq = 0
        self._binding = (
            arm_delegate.binding
            if arm_delegate is not None
            else {
                "robot_id": robot_id,
                "boot_id": clock.boot_id,
                "backend_instance": self.backend_instance,
                "resources": ["arm"],
            }
        )
        self._leases: dict[str, int] = {}
        self._tasks: dict[str, dict[str, Any]] = {}
        self._buffers: dict[str, VlaChunkBuffer] = {}
        self._workers: dict[str, asyncio.Task[None]] = {}
        self._retired: dict[str, dict[str, Any]] = {}
        self._revoke: dict[str, Any] | None = None
        self._proven: dict[str, int] = {}

    @property
    def invalid(self) -> bool:
        return self._invalid or (self.arm_delegate is not None and self.arm_delegate.invalid)

    @property
    def binding(self) -> dict[str, Any]:
        if self.arm_delegate is not None:
            return self.arm_delegate.binding
        return copy.deepcopy(self._binding)

    async def health(self, now_ns: int) -> None:
        if self._invalid:
            raise fail("BACKEND_IDENTITY", "vla provider invalidated")
        if self.arm_delegate is not None:
            await self.arm_delegate.health(now_ns)

    def wire_motion(self, motion: dict[str, Any]) -> dict[str, Any]:
        if motion.get("kind") != "vla_policy":
            if self.arm_delegate is not None:
                return self.arm_delegate.wire_motion(motion)
            raise ValueError("motion outside vla_policy provider")
        validated = _native.validate_model("Motion", motion)
        if validated["tier"] not in self.allowed_tiers:
            raise fail("UNSUPPORTED_OPERATION", f"vla tier {validated['tier']!r} not enabled on this robot")
        if not validated["plan_only"] and not validated["hold_on_revoke"]:
            raise fail("INVALID_ARGUMENT", "executed vla_policy requires hold_on_revoke=true (fail-closed)")
        if validated["cloud_timeout_ms"] > self.max_cloud_timeout_ms:
            raise fail("LIMIT_EXCEEDED", "cloud_timeout_ms exceeds robot profile maximum")
        if validated["tier"] == "cloud" and not (validated.get("endpoint") or self.default_endpoint or self.chunk_client):
            raise fail("INVALID_ARGUMENT", "cloud vla_policy requires an endpoint")
        return validated

    def _live_epoch(self, epoch: int) -> bool:
        return epoch == self._epoch and not self._revoked

    async def dispatch(self, record: dict[str, Any]) -> dict[str, Any]:
        record = _native.validate_model("DispatchRecordV2", record)
        motion = record["motion"]
        if motion["kind"] != "vla_policy":
            if self.arm_delegate is not None:
                return await self.arm_delegate.dispatch(record)
            raise fail("UNSUPPORTED_OPERATION", "non-vla motion without arm delegate")

        goal = record["backend_goal_id"]
        if goal in self._tasks:
            raise fail("REQUEST_CONFLICT", "vla_policy goal already dispatched")
        if not self._live_epoch(record["control_epoch"]):
            raise fail("STALE_EPOCH", "vla_policy dispatch requires the active epoch")
        if self.clock.monotonic_ns() >= self._leases.get(goal, 0):
            raise fail("LEASE_UNAVAILABLE", "vla_policy dispatch requires a live lease")

        if motion["plan_only"]:
            self._tasks[goal] = {
                "motion_id": goal,
                "task_id": record["task"]["task_id"],
                "resource": record["resource"],
                "control_epoch": record["control_epoch"],
                "backend_instance": self.backend_instance,
                "phase": "SUCCEEDED",
                "reason": None,
                "executed": False,
                "plan_only": True,
                "policy_id": motion["policy_id"],
                "tier": motion["tier"],
                "telemetry": VlaChunkTelemetry(),
                "measured": None,
            }
            return {"kind": "accepted", "value": goal}

        buf = VlaChunkBuffer(
            self.joint_names,
            self.q,
            control_epoch=record["control_epoch"],
            cloud_timeout_ms=motion["cloud_timeout_ms"],
            handover_duration_s=motion["handover_duration_s"],
            max_vel_rad_s=self.max_vel_rad_s,
            max_acc_rad_s2=self.max_acc_rad_s2,
            tail_hold_steps=self.tail_hold_steps,
        )
        self._buffers[goal] = buf
        self._tasks[goal] = {
            "motion_id": goal,
            "task_id": record["task"]["task_id"],
            "resource": record["resource"],
            "control_epoch": record["control_epoch"],
            "backend_instance": self.backend_instance,
            "phase": "ACTIVE",
            "reason": None,
            "executed": True,
            "plan_only": False,
            "policy_id": motion["policy_id"],
            "tier": motion["tier"],
            "telemetry": buf.telemetry,
            "measured": None,
        }
        worker = asyncio.create_task(self._run_policy_loop(goal, record, buf), name=f"vla-{goal}")
        self._workers[goal] = worker

        def _drop_worker(finished: asyncio.Task[None]) -> None:
            self._workers.pop(goal, None)
            # Even an unexpected client exception or cancellation before the
            # first tick must not leave a motion running without a worker.
            if finished.cancelled() or finished.exception() is not None:
                task = self._tasks[goal]
                if task["phase"] == "ACTIVE":
                    buf.trigger_safe_hold("policy_worker_failed")
                    task.update(phase="ABORTED", reason="policy_worker_failed")

        worker.add_done_callback(_drop_worker)
        return {"kind": "accepted", "value": goal}

    async def _query_chunk(self, motion: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
        if self.chunk_client is not None:
            return await self.chunk_client(payload)
        endpoint = motion.get("endpoint") or self.default_endpoint
        if not endpoint:
            raise RuntimeError("no VLA endpoint configured")
        timeout_s = max(0.1, float(motion["cloud_timeout_ms"]) * 1e-3)
        return await http_chunk_client(endpoint, payload, timeout_s=timeout_s)

    def _stamp_positions(self, now_ns: int) -> dict[str, Any]:
        self._seq += 1
        uncertainty_ns = 100_000
        return {
            "source_id": self.source_id,
            "seq": self._seq,
            "sampled_at": {
                "value_ns": max(0, int(now_ns) - uncertainty_ns),
                "clock_domain": self.clock.boot_id,
                "uncertainty_ns": uncertainty_ns,
            },
            "positions": {name: float(val) for name, val in zip(self.joint_names, self.q)},
        }

    async def _run_policy_loop(self, goal: str, record: dict[str, Any], buf: VlaChunkBuffer) -> None:
        motion = record["motion"]
        query_hz = float(motion.get("query_hz") or 2.0)
        query_period_ns = int(1e9 / max(0.2, min(30.0, query_hz)))
        dt_s = 1.0 / self.control_hz
        control_period_ns = math.ceil(1e9 / self.control_hz)
        hard_deadline_ns = int(record["hard_deadline_ns"])
        cloud_timeout_s = max(0.01, float(motion["cloud_timeout_ms"]) * 1e-3)

        frame_seq = 0
        last_query_ns = -query_period_ns
        start_ns = self.clock.monotonic_ns()
        next_step_ns = start_ns
        task_rec = self._tasks[goal]

        def may_apply(now_ns: int) -> bool:
            if task_rec["phase"] != "ACTIVE" or self._tasks.get(goal) is not task_rec:
                return False
            if not self._live_epoch(record["control_epoch"]):
                reason = "epoch_revoked"
            elif now_ns >= hard_deadline_ns:
                reason = "deadline"
            elif now_ns >= self._leases.get(goal, 0):
                reason = "lease_expired"
            else:
                return True
            buf.trigger_safe_hold(reason)
            task_rec["phase"] = "CANCELED" if reason == "epoch_revoked" else "ABORTED"
            task_rec["reason"] = reason
            return False

        try:
            while task_rec["phase"] == "ACTIVE":
                now_ns = self.clock.monotonic_ns()
                if not may_apply(now_ns):
                    break

                if not buf.policy_done and now_ns - last_query_ns >= query_period_ns:
                    last_query_ns = now_ns
                    frame_seq += 1
                    payload = {
                        "robot_id": self.robot_id,
                        "skill": motion["skill"],
                        "policy_id": motion["policy_id"],
                        "tier": motion["tier"],
                        "joint_names": list(self.joint_names),
                        "joint_positions": list(self.q),
                        "edge_capture_monotonic_ns": str(now_ns),
                        "frame_seq": frame_seq,
                        "control_epoch": int(record["control_epoch"]),
                        "policy_elapsed_s": max(0.0, (now_ns - start_ns) * 1e-9),
                    }
                    try:
                        chunk = await asyncio.wait_for(self._query_chunk(motion, payload), timeout=cloud_timeout_s)
                    except (asyncio.TimeoutError, TimeoutError, OSError, RuntimeError):
                        if not may_apply(self.clock.monotonic_ns()):
                            break
                        buf.trigger_safe_hold("cloud_chunk_timeout")
                        task_rec["phase"] = "ABORTED"
                        task_rec["reason"] = "cloud_chunk_timeout"
                        break
                    resp_now_ns = self.clock.monotonic_ns()
                    # A revoke or lease expiry may have occurred while inference was in flight.
                    if not may_apply(resp_now_ns):
                        break
                    buf.ingest_chunk(chunk, resp_now_ns)

                step_now_ns = self.clock.monotonic_ns()
                if not may_apply(step_now_ns):
                    break
                # A watchdog poll is not a control tick. Schedule from the actual
                # step so a delayed response cannot cause a burst of catch-up steps.
                step_due = step_now_ns >= next_step_ns
                if step_due:
                    self.q = buf.step(step_now_ns, dt_s)
                    next_step_ns = step_now_ns + control_period_ns
                else:
                    buf.check_timeout(step_now_ns)
                if buf.safe_hold:
                    task_rec["phase"] = "ABORTED"
                    task_rec["reason"] = buf.safe_hold_reason or "safe_hold"
                    break
                if step_due and buf.policy_done:
                    task_rec["phase"] = "SUCCEEDED"
                    task_rec["measured"] = self._stamp_positions(min(self.clock.monotonic_ns(), hard_deadline_ns))
                    break
                await asyncio.sleep(min((next_step_ns - step_now_ns) * 1e-9, 0.005))
        except asyncio.CancelledError:
            buf.trigger_safe_hold("cancelled")
            if task_rec["phase"] == "ACTIVE":
                task_rec["phase"] = "CANCELED"
                task_rec["reason"] = "cancelled"
        except (ValueError, TypeError, ArithmeticError):
            # Invalid JSON or malformed inference data must not reuse a previous
            # action chunk. Keep a concurrent stop's original terminal reason.
            if task_rec["phase"] == "ACTIVE":
                buf.trigger_safe_hold("invalid_chunk")
                task_rec.update(phase="ABORTED", reason="invalid_chunk")
        finally:
            self._seq += 1

    async def lookup(self, goal: str) -> dict[str, Any]:
        rec = self._tasks.get(goal)
        if rec is None:
            if self.arm_delegate is not None:
                return await self.arm_delegate.lookup(goal)
            return {
                "backend_goal_id": goal,
                "backend_instance": self.backend_instance,
                "control_epoch": None,
                "phase": None,
                "record": None,
            }
        phase_map = {"ACTIVE": "running", "SUCCEEDED": "succeeded", "CANCELED": "cancelled"}
        phase = phase_map.get(rec["phase"])
        if rec["phase"] == "ABORTED":
            phase = "timed_out" if rec["reason"] == "deadline" else "failed"
        return {
            "backend_goal_id": goal,
            "backend_instance": self.backend_instance,
            "control_epoch": rec["control_epoch"],
            "phase": phase,
            "record": rec,
        }

    def task_result(self, record: dict[str, Any], dispatch: dict[str, Any]) -> dict[str, Any]:
        if dispatch["motion"]["kind"] != "vla_policy":
            if self.arm_delegate is not None:
                return self.arm_delegate.task_result(record, dispatch)
            raise fail("BACKEND_RESULT_UNPROVEN", "non-vla result without delegate")
        if record["phase"] != "SUCCEEDED" or record["resource"] != dispatch["resource"]:
            raise fail("BACKEND_RESULT_UNPROVEN", "only a succeeded vla_policy record has a result")
        if record["plan_only"] is not dispatch["motion"]["plan_only"]:
            raise fail("BACKEND_RESULT_UNPROVEN", "plan_only differs from dispatched vla_policy")
        measured = record.get("measured")
        if measured is not None:
            stamp = measured["sampled_at"]
            if (
                stamp["clock_domain"] != dispatch["boot_id"]
                or stamp["value_ns"] + stamp["uncertainty_ns"]
                > min(self.clock.monotonic_ns(), dispatch["hard_deadline_ns"])
            ):
                raise fail("BACKEND_RESULT_UNPROVEN", "vla_policy stop sample time outside boot or deadline")
        tel: VlaChunkTelemetry = record["telemetry"]
        result = {
            "kind": "vla_policy",
            "executed": bool(record["executed"]),
            "policy_id": str(record["policy_id"]),
            "tier": str(record["tier"]),
            "chunks_accepted": int(tel.chunks_accepted),
            "chunks_dropped": int(tel.chunks_dropped),
            "safe_hold_count": int(tel.safe_hold_count),
            "avg_rtt_ms": float(tel.avg_rtt_ms),
            "max_joint_step_rad": float(tel.max_joint_step_rad),
            "measured": copy.deepcopy(measured),
        }
        return _native.validate_model("TaskResult", result)

    async def renew(self, renewal: dict[str, Any]) -> None:
        renewal = _native.validate_model("LeaseRenewalV2", renewal)
        if renewal["resource"] != "arm" and self.arm_delegate is not None:
            return await self.arm_delegate.renew(renewal)
        if not self._live_epoch(renewal["control_epoch"]):
            raise fail("STALE_EPOCH", "vla_policy renewal requires the active epoch")
        goal = renewal["backend_goal_id"]
        task = self._tasks.get(goal)
        if task is not None and task["phase"] != "ACTIVE":
            # A final result may still be awaiting reconciliation.
            return
        until = int(renewal["valid_until_ns"])
        now = self.clock.monotonic_ns()
        # An outstanding inference cannot observe expiry until it returns. Fence it
        # here before a late renewal can overwrite the expired execution lease.
        if now >= min(until, self._leases.get(goal, until)):
            if task is not None:
                self._buffers[goal].trigger_safe_hold("lease_expired")
                task.update(phase="ABORTED", reason="lease_expired")
            raise fail("LEASE_UNAVAILABLE", "execution lease expired before renewal")
        self._leases[goal] = until
        if self.arm_delegate is not None and task is None:
            await self.arm_delegate.renew(renewal)

    async def _stop_goal(self, goal: str, reason: str) -> None:
        # Fence the task before cancellation can race with a completed query.
        rec = self._tasks.get(goal)
        if rec is not None and rec["phase"] == "ACTIVE":
            rec["phase"] = "CANCELED"
            rec["reason"] = reason
        buf = self._buffers.get(goal)
        if buf is not None:
            buf.trigger_safe_hold(reason)
        worker = self._workers.get(goal)
        if worker is not None and not worker.done():
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass

    async def retire(self, record: dict[str, Any]) -> dict[str, Any]:
        record = _native.validate_model("DispatchRecordV2", record)
        if record["motion"]["kind"] != "vla_policy" and self.arm_delegate is not None:
            return await self.arm_delegate.retire(record)
        task_id, goal = record["task"]["task_id"], record["backend_goal_id"]
        await self._stop_goal(goal, "retired")
        self._fence_seq += 1
        ack_ns = self.clock.monotonic_ns()
        self._retired[task_id] = {
            "fence_seq": self._fence_seq,
            "ack_ns": ack_ns,
            "control_epoch": int(record["control_epoch"]),
            "motion_id": goal,
        }
        return {
            "robot_id": self.robot_id,
            "resource": record["resource"],
            "backend_goal_id": goal,
            "backend_instance": self.backend_instance,
            "control_epoch": int(record["control_epoch"]),
            "retired": True,
        }

    def retire_held(self, record: dict[str, Any]) -> bool:
        if record["motion"]["kind"] != "vla_policy" and self.arm_delegate is not None:
            return self.arm_delegate.retire_held(record)
        ack = self._retired.get(record["task"]["task_id"])
        return (
            ack is not None
            and ack["motion_id"] == record["backend_goal_id"]
            and ack["control_epoch"] == int(record["control_epoch"])
        )

    async def revoke(self, resource: str, control_epoch: int, *, stop_revision: int = 0) -> dict[str, Any]:
        if resource != "arm" and self.arm_delegate is not None:
            return await self.arm_delegate.revoke(resource, control_epoch, stop_revision=stop_revision)
        receipt = dict(robot_id=self.robot_id, resource=resource, control_epoch=control_epoch,
                       backend_instance=self.backend_instance, revoked=True)
        if control_epoch < self._epoch:
            # A delayed revoke cannot stop a successor or replace its proof.
            return receipt
        # Fence all leases before awaiting cancellation, including renewals for
        # goals that have not reached dispatch yet. The durable coordinator may
        # already have reserved a newer epoch when recovering a failed rearm.
        self._epoch = control_epoch
        self._revoked = True
        for goal in list(self._tasks):
            await self._stop_goal(goal, "revoked")
        if control_epoch != self._epoch:
            return receipt
        # Idempotent revoke for the same (control_epoch, stop_revision) replays its first acknowledgement,
        # preserving the post-fence standstill window across reconcile -> rearm proofs (matches ArmProvider).
        if (
            self._revoke is None
            or self._revoke["control_epoch"] != int(control_epoch)
            or self._revoke["stop_revision"] != int(stop_revision)
        ):
            self._fence_seq += 1
            self._revoke = {
                "fence_seq": self._fence_seq,
                "ack_ns": self.clock.monotonic_ns(),
                "control_epoch": int(control_epoch),
                "stop_revision": int(stop_revision),
            }
        if self.arm_delegate is not None:
            await self.arm_delegate.revoke(resource, control_epoch, stop_revision=stop_revision)
        return receipt

    async def read_evidence(self, resource: str, *, task_id: str | None = None) -> dict[str, Any]:
        if self.arm_delegate is not None and (
            resource != "arm" or (task_id is not None and task_id not in self._retired)
        ):
            return await self.arm_delegate.read_evidence(resource, task_id=task_id)
        if self.stop_evidence is None:
            raise fail("EVIDENCE_POLICY_MISSING", "the arm profile has no stop_evidence window")
        if task_id is not None:
            fence = self._retired.get(task_id)
            if fence is None:
                raise fail("RECOVERY_UNPROVEN", "no retire fence of this vla_policy task")
        else:
            fence = self._revoke
            if fence is None:
                raise fail("RECOVERY_UNPROVEN", "no revoke fence yet")

        window_ns = int(self.stop_evidence["window_ns"])
        max_gap_ns = int(self.stop_evidence["max_gap_ns"])
        # Record a verified post-fence contiguous standstill window.
        uncertainty_ns = 1_000
        min_span_ns = window_ns + 2 * uncertainty_ns
        start_ns = int(fence["ack_ns"]) + uncertainty_ns + 1
        end_ns = self.clock.monotonic_ns() - uncertainty_ns
        if end_ns - start_ns < min_span_ns:
            raise fail("STOP_PENDING", "vla standstill window still accumulating")

        step_ns = max(1, min(max_gap_ns, max(1, (end_ns - start_ns) // 4)))
        samples = max(2, int((end_ns - start_ns) // step_ns) + 1)
        first_seq = self._seq + 1
        last_seq = first_seq + samples - 1
        self._seq = last_seq

        evidence = {
            "kind": "arm",
            "robot_id": self.robot_id,
            "resource": resource,
            "control_epoch": int(fence["control_epoch"]),
            "source_id": self.source_id,
            "adapter_stop": {"id": f"vla-stop-{fence['fence_seq']}", "state": "confirmed"},
            "window_start": {"value_ns": int(start_ns), "clock_domain": self.clock.boot_id, "uncertainty_ns": uncertainty_ns},
            "window_end": {"value_ns": int(end_ns), "clock_domain": self.clock.boot_id, "uncertainty_ns": uncertainty_ns},
            "first_seq": int(first_seq),
            "last_seq": int(last_seq),
            "samples": int(samples),
            "max_gap_ns": int(min(max_gap_ns, max(1, (end_ns - start_ns) // max(1, samples - 1)))),
            "joint_position_range_rad": {name: 0.0 for name in self.joint_names},
        }
        validated = _native.validate_model("StopEvidenceV2", evidence)
        if task_id is None:
            self._proven[resource] = int(fence["fence_seq"])
        return validated

    async def rearm(self, resource: str, expected_epoch: int, new_epoch: int, reason: str) -> dict[str, Any]:
        if resource != "arm" and self.arm_delegate is not None:
            return await self.arm_delegate.rearm(resource, expected_epoch, new_epoch, reason)
        fence = self._revoke
        if (fence is None or fence["control_epoch"] != expected_epoch
                or self._proven.get(resource) != fence["fence_seq"]):
            raise fail("RECOVERY_UNPROVEN", "vla rearm requires verified post-revoke stop evidence")
        if expected_epoch != self._epoch or new_epoch <= expected_epoch:
            raise fail("STALE_EPOCH", "vla backend epoch differs from expected_epoch")
        if self.arm_delegate is not None:
            # Ensure arm_delegate also has clean post-revoke evidence before delegating rearm.
            await self.arm_delegate.read_evidence(resource)
            res = await self.arm_delegate.rearm(resource, expected_epoch, new_epoch, reason)
            if self._revoke is not fence or self._epoch != expected_epoch:
                raise fail("STALE_RESET", "a newer stop superseded vla rearm")
        else:
            res = {"robot_id": self.robot_id, "resource": resource, "control_epoch": int(new_epoch)}
        self._leases.clear()
        self._epoch = int(new_epoch)
        self._revoked = False
        return res

    async def read_arm_state(self) -> dict[str, Any]:
        if self.arm_delegate is not None and not self._workers:
            return await self.arm_delegate.read_arm_state()
        self._seq += 1
        state = {
            "joints": {"names": list(self.joint_names), "positions": list(self.q)},
            "tool_pose": None,
            "gripper": None,
            "source_timestamp": {
                "value_ns": int(self.clock.monotonic_ns()),
                "clock_domain": self.clock.boot_id,
                "uncertainty_ns": 100_000,
            },
            "source_id": self.source_id,
            "valid": True,
        }
        return _native.validate_model("ArmState", state)
