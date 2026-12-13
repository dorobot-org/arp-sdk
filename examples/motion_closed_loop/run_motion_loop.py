#!/usr/bin/env python3
"""Closed-loop motion control example using arp_sdk.

Supports:
  1. Default self-contained closed-loop kinematics simulation over arp_sdk (zero external services).
  2. Live ARP 0.2 execution gateway mode (--execution-url ws://.../execution/v1 --token ...).
"""

from __future__ import annotations

import argparse
import json
import math
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from arp_sdk import Client
from arp_sdk.fleet import FleetClient, InMemoryTransport, RobotResponseError
from arp_sdk.transports import WsTransport

DEFAULT_ROBOT_ID = "tracer-mini-01"
MAX_VX = 0.8
MAX_WZ = 1.2


class SimulatedDifferentialBase:
    """In-process differential-drive robot plant exposing standard ARP verbs & state telemetry."""

    def __init__(self, robot_id: str = DEFAULT_ROBOT_ID) -> None:
        self.robot_id = robot_id
        self._lock = threading.Lock()
        self.x = 0.0
        self.y = 0.0
        self.yaw = 0.0
        self.vx = 0.0
        self.wz = 0.0
        self.stopped = False
        self.seq = 0

    def advert(self) -> dict[str, Any]:
        return {
            "spec_version": "1.0.0",
            "robot_id": self.robot_id,
            "vendor": "agilex",
            "model": "tracer-mini",
            "node_version": "0.2.0",
            "commands": [
                {"verb": "robot.heartbeat"},
                {"verb": "robot.estop"},
                {"verb": "vendor.agilex.tracer.get_pose"},
                {"verb": "vendor.agilex.tracer.set_velocity"},
            ],
            "streams": [{"name": "state", "schema": "arp.base.pose.v1", "rate_hz": 20.0}],
            "safety": {"heartbeat_timeout_ms": 500, "estop_action": "zero_velocity"},
        }

    def attach(self, transport: InMemoryTransport) -> None:
        transport.push("capabilities", self.advert())
        transport.on("robot.heartbeat", lambda _env: {"ok": True, "data": {"deadline_ms": 500}})
        transport.on("robot.estop", self._on_estop)
        transport.on("vendor.agilex.tracer.get_pose", self._on_get_pose)
        transport.on("vendor.agilex.tracer.set_velocity", self._on_set_velocity)

    def _on_estop(self, _env: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            self.vx = 0.0
            self.wz = 0.0
            self.stopped = True
        return {"ok": True, "data": {"applied": True, "vx": 0.0, "wz": 0.0}}

    def _on_get_pose(self, _env: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            return {
                "ok": True,
                "data": {
                    "x": round(self.x, 4),
                    "y": round(self.y, 4),
                    "yaw": round(self.yaw, 4),
                    "vx": round(self.vx, 4),
                    "wz": round(self.wz, 4),
                    "ts_ns": time.time_ns(),
                },
            }

    def _on_set_velocity(self, env: dict[str, Any]) -> dict[str, Any]:
        params = env.get("params") or {}
        vx = float(params.get("vx", 0.0))
        wz = float(params.get("wz", 0.0))
        dt = float(params.get("dt", 0.05))
        if abs(vx) > MAX_VX or abs(wz) > MAX_WZ:
            return {
                "ok": False,
                "code": "INVALID_PARAMS",
                "msg": f"Velocity out of bounds (|vx|<={MAX_VX}, |wz|<={MAX_WZ})",
            }
        with self._lock:
            if self.stopped:
                return {"ok": False, "code": "ESTOPPED", "msg": "Robot is e-stopped"}
            self.vx = vx
            self.wz = wz
            self.yaw = math.atan2(math.sin(self.yaw + wz * dt), math.cos(self.yaw + wz * dt))
            self.x += vx * math.cos(self.yaw) * dt
            self.y += vx * math.sin(self.yaw) * dt
            self.seq += 1
            return {
                "ok": True,
                "data": {
                    "seq": self.seq,
                    "x": round(self.x, 4),
                    "y": round(self.y, 4),
                    "yaw": round(self.yaw, 4),
                },
            }


def run_closed_loop_sim(
    *,
    robot_id: str = DEFAULT_ROBOT_ID,
    waypoints: list[tuple[float, float]] | None = None,
    tolerance_m: float = 0.02,
    max_ticks_per_wp: int = 220,
) -> dict[str, Any]:
    targets = waypoints or [(1.0, 0.0), (1.0, 0.6), (0.2, 0.6)]
    plant = SimulatedDifferentialBase(robot_id)
    transport = InMemoryTransport()
    plant.attach(transport)

    trajectory: list[dict[str, Any]] = []
    wp_results: list[dict[str, Any]] = []
    safety_guard_verified = False

    with FleetClient(transport=transport) as fleet:
        if not fleet.wait_for_robots([robot_id], timeout_s=2.0):
            raise RuntimeError(f"Robot {robot_id!r} did not advertise")
        robot = fleet[robot_id]
        hb = robot.invoke("robot.heartbeat")
        assert hb["deadline_ms"] == 500

        # Verify safety parameter boundary check rejects out-of-range velocity
        try:
            robot.invoke("vendor.agilex.tracer.set_velocity", vx=3.5, wz=0.0)
        except RobotResponseError as exc:
            safety_guard_verified = exc.code == "INVALID_PARAMS"

        dt = 0.05
        for idx, (gx, gy) in enumerate(targets):
            converged = False
            final_err = 999.0
            ticks = 0
            for ticks in range(1, max_ticks_per_wp + 1):
                pose = robot.invoke("vendor.agilex.tracer.get_pose")
                dx = gx - pose["x"]
                dy = gy - pose["y"]
                dist = math.hypot(dx, dy)
                final_err = dist
                trajectory.append(
                    {"waypoint": idx, "tick": ticks, "x": pose["x"], "y": pose["y"], "err_m": round(dist, 4)}
                )
                if dist <= tolerance_m:
                    converged = True
                    break
                desired_yaw = math.atan2(dy, dx)
                yaw_err = math.atan2(math.sin(desired_yaw - pose["yaw"]), math.cos(desired_yaw - pose["yaw"]))
                wz = max(-MAX_WZ, min(MAX_WZ, 3.0 * yaw_err))
                vx = max(0.0, min(MAX_VX, 1.5 * dist * max(0.0, math.cos(yaw_err))))
                if abs(yaw_err) > 0.7:
                    vx = 0.0
                robot.invoke("vendor.agilex.tracer.set_velocity", vx=round(vx, 4), wz=round(wz, 4), dt=dt)

            wp_results.append(
                {
                    "waypoint_index": idx,
                    "goal_xy": [gx, gy],
                    "ticks": ticks,
                    "final_error_m": round(final_err, 4),
                    "converged": converged,
                }
            )

        estop = robot.invoke("robot.estop")

    all_converged = all(w["converged"] for w in wp_results)
    return {
        "example": "motion_closed_loop",
        "mode": "simulated_inmemory",
        "robot_id": robot_id,
        "tolerance_m": tolerance_m,
        "safety_guard_rejected_overspeed": safety_guard_verified,
        "waypoints": wp_results,
        "trajectory_points": len(trajectory),
        "estop_applied": bool(estop.get("applied")),
        "passed": all_converged and safety_guard_verified and bool(estop.get("applied")),
        "sample_trajectory": trajectory[:: max(1, len(trajectory) // 12)],
    }


def run_live_execution_gateway(endpoint: str, token: str, robot_id: str, x: float, y: float) -> dict[str, Any]:
    """Drive a live ARP 0.2 execution gateway over WebSocket (/execution/v1)."""
    client = Client(transport=WsTransport(endpoint, token))
    try:
        desc = client.describe(robot_id)
        def_ver = str(desc.get("definition_version", "1"))
        session = client.open_session(robot_id, "base")
        session = client.claim(session)
        client.heartbeat(session, 1)
        state_before = client.read_state(robot_id)
        motion = {
            "frame": "map",
            "x": x,
            "y": y,
            "yaw": None,
            "mode": "static_target",
            "observation": None,
            "limits": {"linear_speed_m_s": 0.3, "angular_speed_rad_s": 0.5},
            "budget_ns": 5_000_000_000,
            "valid_until": None,
        }
        req_id = {"namespace_id": session.namespace_id, "sequence": 1}
        sub = client.submit_move_to(session, req_id, def_ver, motion)
        handle = sub["task_handle"]
        final = client.wait_task(handle, timeout_s=10.0)
        state_after = client.read_state(robot_id)
        client.release_session(session)
        return {
            "example": "motion_closed_loop",
            "mode": "live_execution_v1",
            "robot_id": robot_id,
            "state_before": state_before,
            "task_final": final,
            "state_after": state_after,
            "passed": final.get("phase") in ("succeeded", "completed"),
        }
    finally:
        client.close(timeout_s=1.0)


def main() -> None:
    ap = argparse.ArgumentParser(description="ARP SDK Closed-Loop Motion Control Example")
    ap.add_argument("--robot-id", default=DEFAULT_ROBOT_ID)
    ap.add_argument("--tolerance-m", type=float, default=0.02)
    ap.add_argument("--execution-url", default=None, help="Live ARP /execution/v1 WebSocket URL")
    ap.add_argument("--token", default=None, help="Bearer token for live execution gateway")
    ap.add_argument("--goal-x", type=float, default=1.0)
    ap.add_argument("--goal-y", type=float, default=0.5)
    ap.add_argument("--output", default=None, help="Optional path to save JSON report")
    args = ap.parse_args()

    if args.execution_url:
        report = run_live_execution_gateway(args.execution_url, args.token or "", args.robot_id, args.goal_x, args.goal_y)
    else:
        report = run_closed_loop_sim(robot_id=args.robot_id, tolerance_m=args.tolerance_m)

    if args.output:
        Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
