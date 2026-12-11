#!/usr/bin/env python3
"""Cross-language parity harness (F-08.2 / #27): Python SDK vs Rust SDK.

Runs the exact same scenario matrix covering discovery, description, state read,
state subscription, session open/claim/heartbeat/release, task submit/lookup/
watch/cancel/wait_stopped/wait_task, safety stop/rearm, and error handling
against identical live loopback gateway instances (WS or Zenoh), plus a shared-
gateway live interop check where Python submits and Rust queries & cancels the
exact same task.

Exits 0 only when Python and Rust produce structurally & semantically identical
results across all scenarios (zero diffs).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tools/sdk/parity_fixture.py"
CARGO_MANIFEST = ROOT / "packages/arp-sdk/rust/Cargo.toml"

# Volatile per-run identifier keys whose exact UUID/epoch string varies per gateway boot
_VOLATILE_KEYS = {
    "session_id",
    "namespace_id",
    "task_id",
    "backend_goal_id",
    "service_epoch",
    "stop_request_id",
}

# Keys serialized as decimal strings by Rust `robot_model::U64` and as ints by Python `arp_sdk`
_U64_KEYS = {
    "control_epoch",
    "heartbeat_interval_ns",
    "expires_at_ns",
    "sequence",
    "event_seq",
    "value_ns",
    "uncertainty_ns",
    "budget_ns",
    "rearmed_epoch",
}


class _GatewayFixture:
    def __init__(self, python_bin: str) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="arp-parity-gw-")
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env["SDK_FIXTURE_DIRECTORY"] = self._tmp.name
        self._proc = subprocess.Popen(
            [python_bin, str(FIXTURE)],
            cwd=str(ROOT),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        assert self._proc.stdout is not None
        line = self._proc.stdout.readline().strip()
        if not line:
            err = self._proc.stderr.read() if self._proc.stderr else ""
            raise RuntimeError(f"parity_fixture failed to start: {err}")
        endpoints = json.loads(line)
        self.ws: str = endpoints["ws"]
        self.zenoh: str = endpoints["zenoh"]

    def endpoint(self, transport: str) -> str:
        return self.ws if transport == "ws" else self.zenoh

    def close(self) -> None:
        if self._proc.poll() is None:
            try:
                os.killpg(self._proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(self._proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                self._proc.wait(timeout=3)
        self._tmp.cleanup()

    def __enter__(self) -> "_GatewayFixture":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


def _make_py_client(transport: str, endpoint: str, token: str):
    from arp_sdk import Client
    from arp_sdk.transports import WsTransport, ZenohTransport

    t = WsTransport(endpoint, token) if transport == "ws" else ZenohTransport(endpoint, token)
    return Client(transport=t, request_timeout_s=5.0, poll_interval_s=0.02)


def _py_err(exc: Any) -> dict[str, Any]:
    return {
        "code": exc.code,
        "category": exc.category,
        "retry_advice": exc.retry_advice,
        "submission": exc.submission,
    }


def _motion(x: float, y: float, linear_speed: float) -> dict[str, Any]:
    return {
        "frame": "map",
        "x": x,
        "y": y,
        "yaw": None,
        "mode": "static_target",
        "observation": None,
        "limits": {"linear_speed_m_s": linear_speed, "angular_speed_rad_s": 0.3},
        "budget_ns": 1_000_000_000,
        "valid_until": None,
    }


def _run_python_suite(transport: str, endpoint: str, good_token: str, bad_token: str) -> dict[str, Any]:
    from arp_sdk.errors import SdkError
    from arp_sdk.handles import TaskHandle

    out: dict[str, Any] = {}
    client = _make_py_client(transport, endpoint, good_token)
    try:
        # 1. Discover & describe
        out["discover"] = client.discover()
        out["describe"] = client.describe("r1")

        # 2. Read state & subscribe state
        out["read_state"] = client.read_state("r1")
        st_sub = client.subscribe_state("r1", cursor={"service_epoch": "stale-epoch", "event_seq": 0})
        try:
            ev1 = next(st_sub)
            ev2 = next(st_sub)
        finally:
            st_sub.close()
        out["subscribe_state"] = [ev1, ev2]

        # 3. Session open -> unclaimed submit error -> claim -> heartbeat -> get_session
        opened = client.open_session("r1", "base")
        try:
            client.submit_move_to(
                opened,
                {"namespace_id": opened.namespace_id, "sequence": 99},
                "1",
                _motion(1.0, 2.0, 0.2),
            )
            raise AssertionError("unclaimed submit unexpectedly succeeded")
        except SdkError as exc:
            unclaimed_err = _py_err(exc)

        before_claim = client.get_session("r1", opened.session_id)
        claimed = client.claim(opened)
        hb = client.heartbeat(claimed, 1)
        after_claim = client.get_session("r1", claimed.session_id)
        out["session_lifecycle"] = {
            "opened": opened._wire(),
            "unclaimed_submit_error": unclaimed_err,
            "before_claim": before_claim,
            "claimed": claimed._wire(),
            "heartbeat": hb,
            "after_claim": after_claim,
        }

        # 4. Submit -> lookup -> duplicate -> get_task -> watch_task -> cancel -> wait_stopped
        rid1 = {"namespace_id": claimed.namespace_id, "sequence": 1}
        sub1 = client.submit_move_to(claimed, rid1, "1", _motion(1.0, 2.0, 0.2))
        lookup1 = client.lookup_submission("r1", rid1)
        dup1 = client.submit_move_to(claimed, rid1, "1", _motion(1.0, 2.0, 0.2))
        assert sub1["kind"] == "accepted", f"unexpected sub1: {sub1}"
        handle1 = TaskHandle(**sub1["value"])
        snap_running = client.get_task(handle1)

        tk_sub = client.watch_task(handle1, cursor={"service_epoch": "stale-epoch", "event_seq": 0})
        try:
            tev1 = next(tk_sub)
            tev2 = next(tk_sub)
        finally:
            tk_sub.close()

        cancel_snap = client.request_cancel(handle1, "cancel-1")
        stopped_task = client.wait_stopped(handle1, timeout_s=3.0)
        snap_cancelled = client.get_task(handle1)
        out["task_cancel_flow"] = {
            "submitted": sub1,
            "lookup": lookup1,
            "duplicate_same_handle": dup1 == sub1,
            "running": snap_running,
            "watch_events": [tev1, tev2],
            "cancel_response": cancel_snap,
            "wait_stopped": stopped_task,
            "final_snapshot": snap_cancelled,
        }

        # 5. Submit -> wait_task -> wait_stopped -> final snapshot (x >= 5.0)
        rid2 = {"namespace_id": claimed.namespace_id, "sequence": 2}
        sub2 = client.submit_move_to(claimed, rid2, "1", _motion(6.0, 0.0, 0.2))
        assert sub2["kind"] == "accepted"
        handle2 = TaskHandle(**sub2["value"])
        succeeded = client.wait_task(handle2, timeout_s=3.0)
        succeeded_stopped = client.wait_stopped(handle2, timeout_s=3.0)
        succeeded_final = client.get_task(handle2)
        out["task_succeed_flow"] = {
            "submitted": sub2,
            "wait_task_phase": succeeded["phase"],
            "wait_task_result": succeeded["result"],
            "wait_stopped": succeeded_stopped,
            "final_snapshot": succeeded_final,
        }

        # 6. Safety stop -> wait_stopped -> get_stop -> submit while latched -> rearm
        stop_handle = client.stop("r1", "base", f"{claimed.namespace_id}:stop-1")
        stop_outcome = client.wait_stopped(stop_handle, timeout_s=3.0)
        stop_snap = client.get_stop(stop_handle)
        try:
            res = client.submit_move_to(
                claimed,
                {"namespace_id": claimed.namespace_id, "sequence": 3},
                "1",
                _motion(1.0, 0.0, 0.2),
            )
            latched_submit_json: dict[str, Any] = {"ok": res}
        except SdkError as exc:
            latched_submit_json = {"error": _py_err(exc)}
        rearmed_epoch = client.rearm("r1", "base", stop_handle.control_epoch, "parity-rearm")
        out["stop_and_rearm"] = {
            "stop_handle": stop_handle._wire(),
            "stop_snapshot": stop_snap,
            "wait_stopped": stop_outcome,
            "submit_while_stopped": latched_submit_json,
            "rearmed_epoch": rearmed_epoch,
        }

        # 7. Error handling parity
        session2 = client.open_session("r1", "base")
        claimed2 = client.claim(session2)
        try:
            res = client.submit_move_to(
                claimed2,
                {"namespace_id": claimed2.namespace_id, "sequence": 1},
                "1",
                _motion(1.0, 0.0, 99.0),
            )
            bad_speed_json: dict[str, Any] = {"ok": res}
        except SdkError as exc:
            bad_speed_json = {"error": _py_err(exc)}

        try:
            client.get_task(
                TaskHandle(robot_id="r1", task_id="nonexistent-task", service_epoch=handle1.service_epoch)
            )
            raise AssertionError("unknown task unexpectedly succeeded")
        except SdkError as exc:
            unknown_task_err = _py_err(exc)

        try:
            client.describe("nonexistent-robot")
            raise AssertionError("unknown robot unexpectedly succeeded")
        except SdkError as exc:
            unknown_robot_err = _py_err(exc)

        # 8. Release & close
        released = client.release_session(claimed2)
        closed = client.close(timeout_s=1.0)
    finally:
        client.close(timeout_s=1.0)

    # 9. Unauthorized client parity
    unauth = _make_py_client(transport, endpoint, bad_token)
    try:
        unauth_discover = unauth.discover()
        try:
            unauth.describe("r1")
            raise AssertionError("unauthorized describe unexpectedly succeeded")
        except SdkError as exc:
            unauth_describe_err = _py_err(exc)
        unauth_closed = unauth.close(timeout_s=1.0)
    finally:
        unauth.close(timeout_s=1.0)

    out["errors_and_close"] = {
        "speed_limit_violation": bad_speed_json,
        "unknown_task": unknown_task_err,
        "unknown_robot": unknown_robot_err,
        "released": released,
        "closed": closed,
        "unauth_discover": unauth_discover,
        "unauth_describe": unauth_describe_err,
        "unauth_closed": unauth_closed,
    }
    return out


def _normalize(obj: Any, *, key: str | None = None) -> Any:
    """Normalize per-run UUIDs and Rust U64 string <-> Python int representation."""
    if isinstance(obj, dict):
        return {k: _normalize(v, key=k) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_normalize(v, key=key) for v in obj]
    if key in _VOLATILE_KEYS and isinstance(obj, str):
        if obj == "stale-epoch" or obj == "nonexistent-task":
            return obj
        return "<volatile-id>"
    if key in _U64_KEYS and isinstance(obj, str) and re.fullmatch(r"\d+", obj):
        obj = int(obj)
    if key in ("expires_at_ns", "value_ns") and isinstance(obj, int) and obj > 0:
        return "<positive-ns>"
    if key == "event_seq" and isinstance(obj, int) and obj > 0:
        return "<positive-seq>"
    # Normalize error detail strings inside rejected submissions (preserve exact code/category/retry/submission)
    if key == "detail" and isinstance(obj, str):
        return "<detail>"
    return obj


def _diff(py_val: Any, rs_val: Any, path: str = "$") -> list[dict[str, Any]]:
    diffs: list[dict[str, Any]] = []
    if type(py_val) is not type(rs_val):
        if isinstance(py_val, (int, float)) and isinstance(rs_val, (int, float)) and not isinstance(py_val, bool) and not isinstance(rs_val, bool):
            if abs(float(py_val) - float(rs_val)) <= 1e-9:
                return diffs
        diffs.append({"path": path, "python": py_val, "rust": rs_val})
        return diffs
    if isinstance(py_val, dict):
        all_keys = sorted(set(py_val) | set(rs_val))
        for k in all_keys:
            if k not in py_val:
                diffs.append({"path": f"{path}.{k}", "python": "<missing>", "rust": rs_val[k]})
            elif k not in rs_val:
                diffs.append({"path": f"{path}.{k}", "python": py_val[k], "rust": "<missing>"})
            else:
                diffs.extend(_diff(py_val[k], rs_val[k], f"{path}.{k}"))
    elif isinstance(py_val, list):
        if len(py_val) != len(rs_val):
            diffs.append({"path": path, "python_len": len(py_val), "rust_len": len(rs_val)})
        else:
            for idx, (a, b) in enumerate(zip(py_val, rs_val)):
                diffs.extend(_diff(a, b, f"{path}[{idx}]"))
    elif py_val != rs_val:
        diffs.append({"path": path, "python": py_val, "rust": rs_val})
    return diffs


def _build_rust_runner(cargo_cmd: list[str]) -> Path:
    cmd = [
        *cargo_cmd,
        "build",
        "--manifest-path",
        str(CARGO_MANIFEST),
        "-p",
        "robot-client",
        "--features",
        "ws,zenoh",
        "--example",
        "parity_runner",
        "--message-format=json",
    ]
    proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build parity_runner failed:\n{proc.stderr}")
    exe: Path | None = None
    for line in proc.stdout.splitlines():
        if not line.startswith("{"):
            continue
        msg = json.loads(line)
        if msg.get("reason") == "compiler-artifact" and msg.get("target", {}).get("name") == "parity_runner":
            if msg.get("executable"):
                exe = Path(msg["executable"])
    if exe is None or not exe.is_file():
        raise RuntimeError("parity_runner executable not found in cargo build output")
    return exe


def _run_rust_binary(exe: Path, args: list[str]) -> dict[str, Any]:
    proc = subprocess.run([str(exe), *args], cwd=str(ROOT), capture_output=True, text=True, check=False, timeout=60)
    if proc.returncode != 0:
        raise RuntimeError(f"Rust parity_runner exited {proc.returncode}:\nSTDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}")
    return json.loads(proc.stdout.strip())


def _run_shared_gateway_interop(
    transport: str, gateway_python: str, rust_exe: Path
) -> dict[str, Any]:
    """Same live gateway: Python submits task -> Rust looks up, inspects, cancels, confirms stop."""
    from arp_sdk.handles import TaskHandle

    with _GatewayFixture(gateway_python) as gw:
        ep = gw.endpoint(transport)
        py = _make_py_client(transport, ep, "good")
        try:
            sess = py.claim(py.open_session("r1", "base"))
            rid = {"namespace_id": sess.namespace_id, "sequence": 1}
            sub = py.submit_move_to(sess, rid, "1", _motion(1.5, 2.5, 0.2))
            assert sub["kind"] == "accepted"
            py_handle = TaskHandle(**sub["value"])

            rs = _run_rust_binary(
                rust_exe,
                [
                    "--transport",
                    transport,
                    "--endpoint",
                    ep,
                    "--good-token",
                    "good",
                    "--interop-req",
                    f"{sess.namespace_id}:1",
                ],
            )
            py_after = py.get_task(py_handle)
        finally:
            py.close(timeout_s=1.0)

    rs_handle = rs["lookup"]["value"]
    assert rs_handle["task_id"] == py_handle.task_id, "task_id mismatch across Python/Rust"
    assert rs_handle["service_epoch"] == py_handle.service_epoch, "service_epoch mismatch"
    assert rs["before_phase"] in ("accepted", "running"), f"unexpected before_phase: {rs['before_phase']!r}"
    assert rs["wait_stopped_kind"] == "confirmed"
    assert rs["after"]["phase"] == py_after["phase"] == "cancelled"
    assert rs["after"]["stop_status"] == py_after["stop_status"] == "confirmed"
    return {
        "passed": True,
        "transport": transport,
        "task_id": py_handle.task_id,
        "python_final_phase": py_after["phase"],
        "rust_final_phase": rs["after"]["phase"],
        "python_stop_status": py_after["stop_status"],
        "rust_stop_status": rs["after"]["stop_status"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Python vs Rust ARP SDK cross-language parity runner")
    parser.add_argument("--transport", choices=["ws", "zenoh"], default="ws")
    parser.add_argument("--gateway-python", default=os.environ.get("SDK_GATEWAY_PYTHON", sys.executable))
    parser.add_argument("--rust-toolchain", default=os.environ.get("RUSTUP_TOOLCHAIN", ""))
    parser.add_argument("--output", type=Path, default=ROOT / "out/parity")
    args = parser.parse_args()

    args.output.mkdir(parents=True, exist_ok=True)
    cargo_cmd = ["cargo", f"+{args.rust_toolchain}"] if args.rust_toolchain else ["cargo"]
    t0 = time.monotonic()
    rust_exe = _build_rust_runner(cargo_cmd)

    with _GatewayFixture(args.gateway_python) as gw_py:
        py_raw = _run_python_suite(args.transport, gw_py.endpoint(args.transport), "good", "other")

    with _GatewayFixture(args.gateway_python) as gw_rs:
        rs_raw = _run_rust_binary(
            rust_exe,
            [
                "--transport",
                args.transport,
                "--endpoint",
                gw_rs.endpoint(args.transport),
                "--good-token",
                "good",
                "--bad-token",
                "other",
            ],
        )

    py_norm = _normalize(py_raw)
    rs_norm = _normalize(rs_raw)
    diffs = _diff(py_norm, rs_norm)
    interop = _run_shared_gateway_interop(args.transport, args.gateway_python, rust_exe)

    (args.output / "python_trace.json").write_text(json.dumps(py_norm, indent=2, sort_keys=True) + "\n")
    (args.output / "rust_trace.json").write_text(json.dumps(rs_norm, indent=2, sort_keys=True) + "\n")
    report = {
        "passed": len(diffs) == 0 and interop["passed"],
        "transport": args.transport,
        "scenarios": sorted(py_norm.keys()),
        "scenario_count": len(py_norm),
        "diff_count": len(diffs),
        "diffs": diffs,
        "same_gateway_interop": interop,
        "elapsed_s": round(time.monotonic() - t0, 2),
    }
    (args.output / "parity_report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "diffs"}, indent=2))
    if diffs:
        print("PARITY DIFFS FOUND:", json.dumps(diffs, indent=2), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
