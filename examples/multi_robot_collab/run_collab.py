#!/usr/bin/env python3
"""Multi-robot collaboration example (2 independent OS processes using arp_sdk).

Process A (scout, tracer-mini-01): patrols, detects a target parcel, sends handoff over TCP/HTTP.
Process B (manipulator, rebot-b601-01): receives handoff, executes closed-loop pick-and-place via arp_sdk,
and returns the verified completion receipt with trajectory & convergence error.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

from arp_sdk.fleet import FleetClient, InMemoryTransport

SCOUT_ID = "tracer-mini-01"
ARM_ID = "rebot-b601-01"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_arm_transport(robot_id: str = ARM_ID) -> InMemoryTransport:
    """In-process 6-DOF arm plant driven exclusively via arp_sdk.FleetClient."""
    pos = [0.30, 0.00, 0.45]
    gripper = [0.0]  # 0.0 open, 1.0 closed
    t = InMemoryTransport()
    t.push(
        "capabilities",
        {
            "spec_version": "1.0.0",
            "robot_id": robot_id,
            "vendor": "dorobot",
            "model": "rebot-b601",
            "node_version": "0.2.0",
            "commands": [
                {"verb": "robot.heartbeat"},
                {"verb": "robot.estop"},
                {"verb": "vendor.dorobot.b601.move_ee"},
                {"verb": "vendor.dorobot.b601.set_gripper"},
            ],
            "streams": [{"name": "state", "schema": "arp.arm.ee.v1", "rate_hz": 20.0}],
            "safety": {"heartbeat_timeout_ms": 500, "estop_action": "hold"},
        },
    )
    t.on("robot.heartbeat", lambda _e: {"ok": True, "data": {"deadline_ms": 500}})
    t.on("robot.estop", lambda _e: {"ok": True, "data": {"applied": True}})

    def move_ee(env: dict[str, Any]) -> dict[str, Any]:
        xyz = (env.get("params") or {}).get("xyz", pos)
        if not (-1.5 <= xyz[0] <= 1.8 and -1.2 <= xyz[1] <= 1.2 and 0.05 <= xyz[2] <= 1.5):
            return {"ok": False, "code": "OUT_OF_WORKSPACE", "msg": f"Target {xyz} outside arm workspace"}
        # Closed-loop interpolation step (60% per step -> exponential convergence)
        for i in range(3):
            pos[i] = round(pos[i] + 0.65 * (float(xyz[i]) - pos[i]), 5)
        err = math.dist(pos, [float(v) for v in xyz])
        return {"ok": True, "data": {"ee_xyz": list(pos), "err_m": round(err, 5)}}

    def set_gripper(env: dict[str, Any]) -> dict[str, Any]:
        gripper[0] = max(0.0, min(1.0, float((env.get("params") or {}).get("width", 0.0))))
        return {"ok": True, "data": {"gripper": gripper[0]}}

    t.on("vendor.dorobot.b601.move_ee", move_ee)
    t.on("vendor.dorobot.b601.set_gripper", set_gripper)
    return t


def execute_arm_handoff(handoff: dict[str, Any]) -> dict[str, Any]:
    """Run closed-loop pick-and-place on the manipulator using arp_sdk."""
    target_xyz = [float(v) for v in handoff["target_xyz"]]
    place_xyz = [float(v) for v in handoff.get("place_xyz", [0.55, 0.35, 0.60])]
    transport = _make_arm_transport(ARM_ID)
    phases: list[dict[str, Any]] = []

    with FleetClient(transport=transport) as fleet:
        assert fleet.wait_for_robots([ARM_ID], timeout_s=2.0)
        arm = fleet[ARM_ID]
        arm.invoke("robot.heartbeat")

        for phase_name, goal, grip_val in [
            ("approach", [target_xyz[0], target_xyz[1], target_xyz[2] + 0.10], 0.0),
            ("grasp", target_xyz, 0.90),
            ("place", place_xyz, 0.0),
        ]:
            err = 999.0
            ee = [0.0, 0.0, 0.0]
            steps = 0
            for steps in range(1, 25):
                res = arm.invoke("vendor.dorobot.b601.move_ee", xyz=goal)
                ee = res["ee_xyz"]
                err = res["err_m"]
                if err <= 0.005:
                    break
            g_res = arm.invoke("vendor.dorobot.b601.set_gripper", width=grip_val)
            phases.append(
                {
                    "phase": phase_name,
                    "goal_xyz": goal,
                    "final_ee_xyz": ee,
                    "final_err_m": err,
                    "steps": steps,
                    "gripper": g_res["gripper"],
                    "ts_ns": time.time_ns(),
                }
            )
        arm.invoke("robot.estop")

    return {
        "mission_id": handoff["mission_id"],
        "manipulator_robot_id": ARM_ID,
        "manipulator_pid": os.getpid(),
        "received_target_id": handoff["target_id"],
        "phases": phases,
        "all_phases_converged": all(p["final_err_m"] <= 0.005 for p in phases),
        "completed_utc_ns": time.time_ns(),
    }


def run_manipulator_server(host: str, port: int, serve_once: bool = False) -> None:
    """Process B: listen for handoff tasks over TCP/HTTP and execute with arp_sdk."""
    done_ev = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:  # quiet stdout
            return

        def do_GET(self) -> None:
            if self.path == "/health":
                body = json.dumps({"status": "ok", "robot_id": ARM_ID, "pid": os.getpid()}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self) -> None:
            if self.path != "/handoff":
                self.send_response(404)
                self.end_headers()
                return
            n = int(self.headers.get("Content-Length", "0"))
            handoff = json.loads(self.rfile.read(n).decode("utf-8"))
            receipt = execute_arm_handoff(handoff)
            body = json.dumps(receipt).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            if serve_once:
                done_ev.set()

    srv = HTTPServer((host, port), Handler)
    print(f"[manipulator pid={os.getpid()}] listening on http://{host}:{port}", flush=True)
    if serve_once:
        while not done_ev.is_set():
            srv.handle_request()
    else:
        srv.serve_forever()


def run_scout(peer_url: str, output: str | None = None) -> dict[str, Any]:
    """Process A: patrol via arp_sdk, detect target, dispatch handoff over TCP/HTTP to Process B."""
    t = InMemoryTransport()
    t.push(
        "capabilities",
        {
            "spec_version": "1.0.0",
            "robot_id": SCOUT_ID,
            "vendor": "agilex",
            "model": "tracer-mini",
            "node_version": "0.2.0",
            "commands": [
                {"verb": "robot.heartbeat"},
                {"verb": "vendor.agilex.tracer.scan_bay"},
            ],
            "streams": [],
            "safety": {"heartbeat_timeout_ms": 500, "estop_action": "stop"},
        },
    )
    t.on("robot.heartbeat", lambda _e: {"ok": True, "data": {"deadline_ms": 500}})
    t.on(
        "vendor.agilex.tracer.scan_bay",
        lambda _e: {
            "ok": True,
            "data": {
                "target_id": "parcel-A1",
                "confidence": 0.96,
                "world_xyz": [1.15, -0.32, 0.78],
                "capture_utc_ns": time.time_ns(),
            },
        },
    )

    with FleetClient(transport=t) as fleet:
        assert fleet.wait_for_robots([SCOUT_ID], timeout_s=2.0)
        scout = fleet[SCOUT_ID]
        scout.invoke("robot.heartbeat")
        detection = scout.invoke("vendor.agilex.tracer.scan_bay")

    handoff = {
        "mission_id": f"collab-{int(time.time())}",
        "scout_robot_id": SCOUT_ID,
        "scout_pid": os.getpid(),
        "target_id": detection["target_id"],
        "confidence": detection["confidence"],
        "target_xyz": detection["world_xyz"],
        "place_xyz": [0.55, 0.35, 0.60],
        "handoff_sent_utc_ns": time.time_ns(),
    }

    req = urllib.request.Request(
        f"{peer_url.rstrip('/')}/handoff",
        data=json.dumps(handoff).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        receipt = json.loads(resp.read().decode("utf-8"))

    report = {
        "example": "multi_robot_collab",
        "cross_process_verified": handoff["scout_pid"] != receipt["manipulator_pid"],
        "handoff_input": handoff,
        "manipulator_receipt": receipt,
        "roundtrip_ms": round((time.time_ns() - handoff["handoff_sent_utc_ns"]) / 1e6, 3),
        "passed": (
            handoff["scout_pid"] != receipt["manipulator_pid"]
            and receipt["all_phases_converged"] is True
            and receipt["received_target_id"] == handoff["target_id"]
        ),
    }
    if output:
        Path(output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2), flush=True)
    if not report["passed"]:
        raise SystemExit(1)
    return report


def run_all_in_one(output: str | None = None) -> dict[str, Any]:
    """Spawn 2 independent OS subprocesses (manipulator + scout) communicating over real localhost TCP."""
    port = _free_port()
    peer_url = f"http://127.0.0.1:{port}"
    arm_proc = subprocess.Popen(
        [sys.executable, __file__, "--role", "manipulator", "--host", "127.0.0.1", "--port", str(port), "--serve-once"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        # Wait for Process B TCP health endpoint
        for _ in range(50):
            try:
                with urllib.request.urlopen(f"{peer_url}/health", timeout=0.5) as r:
                    if r.status == 200:
                        break
            except Exception:
                time.sleep(0.1)
        else:
            raise RuntimeError("Manipulator process did not become ready")

        # Run Process A as a second independent OS subprocess
        scout_cmd = [sys.executable, __file__, "--role", "scout", "--peer-url", peer_url]
        if output:
            scout_cmd.extend(["--output", output])
        res = subprocess.run(scout_cmd, check=True, capture_output=True, text=True)
        report = json.loads(res.stdout)
        print(json.dumps(report, indent=2))
        return report
    finally:
        arm_proc.wait(timeout=5)


def main() -> None:
    ap = argparse.ArgumentParser(description="ARP SDK Multi-Robot Collaboration Example")
    ap.add_argument("--role", choices=("scout", "manipulator"), default=None)
    ap.add_argument("--all-in-one", action="store_true", help="Spawn both processes locally")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=19100)
    ap.add_argument("--peer-url", default="http://127.0.0.1:19100")
    ap.add_argument("--serve-once", action="store_true")
    ap.add_argument("--output", default=None)
    args = ap.parse_args()

    if args.all_in_one or args.role is None:
        run_all_in_one(output=args.output)
    elif args.role == "manipulator":
        run_manipulator_server(args.host, args.port, serve_once=args.serve_once)
    else:
        run_scout(args.peer_url, output=args.output)


if __name__ == "__main__":
    main()
