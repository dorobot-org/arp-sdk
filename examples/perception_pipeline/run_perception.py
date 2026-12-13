#!/usr/bin/env python3
"""Robot perception pipeline example using arp_sdk.

Subscribes to timestamped robot state & camera/point-cloud frames, runs a
deterministic 3D target detector, verifies timestamp freshness, and prints/writes
structured detection records.
"""

from __future__ import annotations

import argparse
import json
import math
import threading
import time
from pathlib import Path
from typing import Any

from arp_sdk.fleet import FleetClient, InMemoryTransport, WsTransport

DEFAULT_ROBOT_ID = "g1-perception-01"

PERCEPTION_ADVERT = {
    "spec_version": "1.0.0",
    "robot_id": DEFAULT_ROBOT_ID,
    "vendor": "unitree",
    "model": "g1-23dof",
    "node_version": "0.2.0",
    "commands": [
        {"verb": "robot.heartbeat"},
        {"verb": "robot.estop"},
        {"verb": "vendor.unitree.g1.perception.get_intrinsics"},
    ],
    "streams": [
        {"name": "state", "schema": "arp.perception.state.v1", "rate_hz": 15.0},
    ],
    "safety": {"heartbeat_timeout_ms": 1000, "estop_action": "damp"},
}


def build_sim_perception_transport(robot_id: str = DEFAULT_ROBOT_ID) -> InMemoryTransport:
    """Create a self-contained transport simulating RGB-D + LiDAR sensor observations."""
    advert = dict(PERCEPTION_ADVERT, robot_id=robot_id)
    transport = InMemoryTransport()
    transport.push("capabilities", advert)
    transport.on("robot.heartbeat", lambda _env: {"ok": True, "data": {"deadline_ms": 1000}})
    transport.on("robot.estop", lambda _env: {"ok": True, "data": {"applied": True}})
    transport.on(
        "vendor.unitree.g1.perception.get_intrinsics",
        lambda _env: {
            "ok": True,
            "data": {"camera": "head_d435i", "width": 640, "height": 480, "fx": 612.4, "fy": 612.1},
        },
    )
    return transport


def pump_sensor_frames(
    transport: InMemoryTransport,
    robot_id: str,
    total_frames: int,
    stop: threading.Event,
    rate_hz: float = 20.0,
) -> None:
    """Publish timestamped camera + point-cloud observation payloads."""
    period = 1.0 / rate_hz
    for seq in range(total_frames + 5):
        if stop.is_set():
            break
        phase = seq * 0.15
        # Simulated 3D point cluster around a shelf item + fiducial box
        x = round(0.85 + 0.04 * math.sin(phase), 4)
        y = round(-0.18 + 0.03 * math.cos(phase), 4)
        z = round(0.76 + 0.01 * math.sin(phase * 0.5), 4)
        transport.push(
            f"{robot_id}/state",
            {
                "source": robot_id,
                "seq": seq,
                "frame_id": "head_d435i_optical_frame",
                "capture_utc_ns": time.time_ns(),
                "sensor_modalities": ["rgb", "depth", "pointcloud"],
                "point_clusters": [
                    {
                        "cluster_id": "obj_0",
                        "class_hint": "retail_bottle",
                        "centroid_xyz": [x, y, z],
                        "bbox_size_m": [0.07, 0.07, 0.21],
                        "num_points": 420 + (seq % 25),
                    },
                    {
                        "cluster_id": "obj_1",
                        "class_hint": "tote_basket",
                        "centroid_xyz": [0.78, 0.24, 0.62],
                        "bbox_size_m": [0.32, 0.22, 0.16],
                        "num_points": 980 + (seq % 40),
                    },
                ],
            },
        )
        time.sleep(period)


def detect_targets(frame: dict[str, Any], max_age_ms: float = 250.0) -> dict[str, Any]:
    """Run deterministic 3D target extraction and timestamp freshness check."""
    t_proc_start = time.perf_counter_ns()
    now_ns = time.time_ns()
    capture_ns = int(frame.get("capture_utc_ns", now_ns))
    age_ms = max(0.0, (now_ns - capture_ns) / 1e6)

    detections: list[dict[str, Any]] = []
    for cl in frame.get("point_clusters", []):
        pts = int(cl.get("num_points", 0))
        if pts < 50:
            continue
        conf = round(min(0.99, 0.72 + pts / 2000.0), 4)
        detections.append(
            {
                "target_id": f"{cl['class_hint']}_{cl['cluster_id']}",
                "label": cl["class_hint"],
                "confidence": conf,
                "pose_xyz": cl["centroid_xyz"],
                "bbox_size_m": cl["bbox_size_m"],
                "num_points": pts,
            }
        )

    proc_ms = (time.perf_counter_ns() - t_proc_start) / 1e6
    return {
        "seq": frame.get("seq", -1),
        "source": frame.get("source", "unknown"),
        "frame_id": frame.get("frame_id", "base_link"),
        "capture_utc_ns": capture_ns,
        "age_ms": round(age_ms, 3),
        "fresh": age_ms <= max_age_ms,
        "processing_ms": round(proc_ms, 3),
        "detections": detections,
    }


def run_perception_pipeline(
    *,
    robot_id: str = DEFAULT_ROBOT_ID,
    frames: int = 12,
    max_age_ms: float = 250.0,
    ws_url: str | None = None,
    token: str | None = None,
) -> dict[str, Any]:
    stop = threading.Event()
    pump_thread: threading.Thread | None = None

    if ws_url:
        transport: Any = WsTransport(ws_url, token=token or "")
    else:
        transport = build_sim_perception_transport(robot_id)
        pump_thread = threading.Thread(
            target=pump_sensor_frames,
            args=(transport, robot_id, frames, stop),
            daemon=True,
        )
        pump_thread.start()

    records: list[dict[str, Any]] = []
    try:
        with FleetClient(transport=transport) as fleet:
            if not fleet.wait_for_robots([robot_id], timeout_s=3.0):
                raise RuntimeError(f"Robot {robot_id!r} not discovered within timeout")
            robot = fleet[robot_id]
            intrinsics = robot.invoke("vendor.unitree.g1.perception.get_intrinsics")
            for state in robot.subscribe_state(timeout_s=5.0):
                rec = detect_targets(state, max_age_ms=max_age_ms)
                records.append(rec)
                if len(records) >= frames:
                    break
    finally:
        stop.set()
        if pump_thread is not None:
            pump_thread.join(timeout=2.0)

    all_fresh = all(r["fresh"] for r in records)
    total_dets = sum(len(r["detections"]) for r in records)
    return {
        "example": "perception_pipeline",
        "robot_id": robot_id,
        "camera_intrinsics": intrinsics,
        "frames_processed": len(records),
        "total_detections": total_dets,
        "all_timestamps_fresh": all_fresh,
        "max_age_ms": round(max((r["age_ms"] for r in records), default=0.0), 3),
        "passed": len(records) == frames and total_dets > 0 and all_fresh,
        "records": records,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="ARP SDK Robot Perception Pipeline Example")
    ap.add_argument("--robot-id", default=DEFAULT_ROBOT_ID)
    ap.add_argument("--frames", type=int, default=12)
    ap.add_argument("--max-age-ms", type=float, default=250.0)
    ap.add_argument("--ws-url", default=None, help="Optional live WS gateway URL")
    ap.add_argument("--token", default=None, help="Bearer token for live WS gateway")
    ap.add_argument("--output", default=None, help="Optional path to save JSON report")
    args = ap.parse_args()

    report = run_perception_pipeline(
        robot_id=args.robot_id,
        frames=args.frames,
        max_age_ms=args.max_age_ms,
        ws_url=args.ws_url,
        token=args.token,
    )
    if args.output:
        Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {k: v for k, v in report.items() if k != "records"}
            | {"sample_record": report["records"][-1] if report["records"] else None},
            indent=2,
        )
    )
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
