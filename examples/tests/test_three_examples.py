"""Automated tests for the 3 ARP SDK reference examples (perception, motion, multi-robot)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

EXAMPLES_DIR = Path(__file__).resolve().parents[1]


def test_perception_pipeline_example(tmp_path: Path) -> None:
    out = tmp_path / "perception.json"
    res = subprocess.run(
        [sys.executable, str(EXAMPLES_DIR / "perception_pipeline" / "run_perception.py"), "--frames", "8", "--output", str(out)],
        check=True,
        capture_output=True,
        text=True,
    )
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["passed"] is True
    assert report["frames_processed"] == 8
    assert report["total_detections"] >= 8
    assert report["all_timestamps_fresh"] is True
    assert "camera_intrinsics" in report


def test_motion_closed_loop_example(tmp_path: Path) -> None:
    out = tmp_path / "motion.json"
    subprocess.run(
        [sys.executable, str(EXAMPLES_DIR / "motion_closed_loop" / "run_motion_loop.py"), "--tolerance-m", "0.02", "--output", str(out)],
        check=True,
        capture_output=True,
        text=True,
    )
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["passed"] is True
    assert report["safety_guard_rejected_overspeed"] is True
    assert report["estop_applied"] is True
    assert len(report["waypoints"]) == 3
    assert all(w["converged"] and w["final_error_m"] <= 0.02 for w in report["waypoints"])


def test_multi_robot_collab_two_processes(tmp_path: Path) -> None:
    out = tmp_path / "collab.json"
    subprocess.run(
        [sys.executable, str(EXAMPLES_DIR / "multi_robot_collab" / "run_collab.py"), "--all-in-one", "--output", str(out)],
        check=True,
        capture_output=True,
        text=True,
    )
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["passed"] is True
    assert report["cross_process_verified"] is True
    assert report["handoff_input"]["scout_pid"] != report["manipulator_receipt"]["manipulator_pid"]
    assert report["manipulator_receipt"]["all_phases_converged"] is True
    assert len(report["manipulator_receipt"]["phases"]) == 3
