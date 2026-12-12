# SPDX-License-Identifier: Apache-2.0
"""Step 1C (dorobot-org/arp-sdk#8) Tier A/B continuous vla_policy execution tests.

Covers:
1. VlaChunkBuffer echo-monotonic latency compensation, stale-epoch / out-of-order / expired chunk
   filtering, tail-hold full-chunk execution, handover blending, braking-envelope rate limiting, and
   CLOUD_CHUNK_TIMEOUT Safe-Hold.
2. ExecutionCoordinator + ExecutionRpc end-to-end Tier A (edge) and Tier B (cloud, simulated RTT)
   lifecycles, plan_only dry-runs, fail-closed hold_on_revoke enforcement, arm_requires_still_base
   interlock, CLOUD_CHUNK_TIMEOUT latch + StopEvidenceV2 + stop-proof rearm, and mid-run cancel/stop.
"""
from __future__ import annotations

import asyncio
import copy
import json

import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from open_robot_sdk.testing import FakeClock
from robot_gateway.authz import ExecutionAuthContext, Principal, StaticTokenVerifier
from robot_gateway.execution.coordinator import ExecutionCoordinator
from robot_gateway.execution.rpc import ExecutionRpc
from robot_gateway.execution.sessions import ExecutionSessions
from robot_gateway.execution.store import TaskStore
from robot_gateway.execution.supervisor import Supervisor
from robot_gateway.policy import Grant, Policy
from robot_gateway.providers.vla_execution import VlaChunkBuffer, VlaPolicyProvider

from .fake_provider import FakeProvider

MS = 1_000_000
S = 1_000_000_000
JOINTS = ["joint1", "joint2", "joint3", "joint4", "joint5", "joint6"]
ALICE = ExecutionAuthContext(Principal("alice"))
OPERATOR = ExecutionAuthContext(Principal("operator"))
STOP_EVIDENCE = {
    "stillness_rad": 0.01,
    "window_ns": 20 * MS,
    "max_gap_ns": 10 * MS,
    "max_age_ns": 5 * S,
}
EXECUTION = {
    "health_ttl_ns": 2 * S,
    "lease_ttl_ns": 1 * S,
    "renewal_period_ns": 200 * MS,
    "rearm_budgets_ns": {"adapter": 100 * MS, "relay": 200 * MS, "provider": 500 * MS},
}


def _arm_only_definition(robot_id: str = "b601") -> dict:
    return {
        "robot_id": robot_id,
        "definition_version": "1",
        "backend_versions": {"schema": "robot-exec/2", "core": "0.2.0a2", "package": "vla-sim/1"},
        "operations": [
            {
                "name": "arm_move",
                "description": "Arm and VLA policy execution",
                "input_schema": {},
                "result_schema": {},
                "observation_policy": "static_target",
                "required_permissions": ["execution.arm.move"],
                "resources": ["arm"],
            },
            {
                "name": "stop",
                "description": "Stop arm",
                "input_schema": {},
                "result_schema": {},
                "observation_policy": "static_target",
                "required_permissions": ["execution.stop"],
                "resources": ["arm"],
            },
        ],
        "frames": ["arm_base"],
        "units": {"position": "m", "angle": "rad"},
        "static_limits": {"linear_speed_m_s": 0.0, "angular_speed_rad_s": 0.0},
        "components": [
            {
                "resource": "arm",
                "kind": "arm",
                "api": {"name": "arm_api", "version": "1.0"},
                "config_digest": "a" * 64,
                "frames": ["arm_base"],
                "limits": {
                    "arm": {
                        "joints": [
                            {"name": j, "lower": -3.14, "upper": 3.14, "velocity": 1.5}
                            for j in JOINTS
                        ],
                        "max_relative_step_m": 0.5,
                        "workspace": None,
                        "motion_timeout_s": 30.0,
                        "named_poses": ["home"],
                    }
                },
            }
        ],
    }


def _composite_definition(robot_id: str = "tracer_b601") -> dict:
    d = _arm_only_definition(robot_id)
    d["frames"] = ["map", "arm_base"]
    d["static_limits"] = {"linear_speed_m_s": 0.5, "angular_speed_rad_s": 0.5}
    d["components"].insert(
        0,
        {
            "resource": "base",
            "kind": "mobile_base",
            "api": {"name": "nav_api", "version": "1.5"},
            "config_digest": "b" * 64,
            "frames": ["map"],
            "limits": {"mobile_base": {"linear_speed_m_s": 0.5, "angular_speed_rad_s": 0.5, "reverse_speed_m_s": 0.2}},
            "reports_rc": False,
        },
    )
    d["operations"].insert(
        0,
        {
            "name": "move_to",
            "description": "Drive base",
            "input_schema": {},
            "result_schema": {},
            "observation_policy": "static_target",
            "required_permissions": ["execution.move_to"],
            "resources": ["base"],
        },
    )
    d["operations"][-1]["resources"] = ["base", "arm"]
    return d


def _vla_motion(**overrides) -> dict:
    m = {
        "kind": "vla_policy",
        "skill": "pick up the red block and place it in the bowl",
        "policy_id": "smolvla_b601_v2",
        "tier": "cloud",
        "endpoint": "http://127.0.0.1:8780/predict_chunk",
        "cloud_timeout_ms": 2000,
        "handover_duration_s": 0.20,
        "hold_on_revoke": True,
        "query_hz": 0.62,
        "plan_only": False,
        "budget_ns": 30 * S,
        "valid_until": None,
    }
    m.update(overrides)
    return m


def _setup_arm_only(tmp_path, chunk_client):
    clock = FakeClock(boot_id="boot-vla", now_ns=1_000 * MS)
    store = TaskStore(
        tmp_path / "vla.sqlite",
        clock=clock,
        namespace_ttl_ns=60 * S,
        history_ttl_ns=120 * S,
        max_tasks=100,
    )
    policy = Policy([Grant(who, "b601", verb_allow=("execution.*",)) for who in ("alice", "operator")])
    provider = VlaPolicyProvider(
        robot_id="b601",
        clock=clock,
        joint_names=JOINTS,
        stop_evidence=STOP_EVIDENCE,
        execution=EXECUTION,
        chunk_client=chunk_client,
        default_endpoint="http://127.0.0.1:8780/predict_chunk",
    )
    sessions = ExecutionSessions(
        store,
        clock=clock,
        policy=policy,
        resources={("b601", "arm"): provider.backend_instance},
        session_timeout_ns=10 * S,
        heartbeat_interval_ns=2 * S,
        recovery_limits=None,
        evidence_policies={"b601": STOP_EVIDENCE},
    )
    supervisor = Supervisor(sessions, gate_lease_ns=1 * S, renewal_period_ns=200 * MS)
    coord = ExecutionCoordinator(
        sessions,
        supervisor,
        providers={("b601", "arm"): provider},
        definitions={"b601": _arm_only_definition("b601")},
        max_state_age_ns=None,
        provider_timeout_s=5.0,
        policies={"b601": {"arm_requires_still_base": False, "gripper_during_arm": True}},
    )
    return clock, store, coord, provider


async def _arm_ready(clock, coord, robot_id: str = "b601") -> None:
    clock.advance_ns(50 * MS)
    await coord.reconcile()
    clock.advance_ns(50 * MS)
    await coord.rearm(OPERATOR, robot_id, "arm", 1, "startup")


# ---- VlaChunkBuffer unit tests (Step 1A/1B invariants) -----------------------------------------------------


def test_chunk_buffer_echo_monotonic_skip_and_fencing():
    buf = VlaChunkBuffer(JOINTS, [0.0] * 6, control_epoch=3, cloud_timeout_ms=800, handover_duration_s=0.0)
    # 200 ms RTT at 30 Hz -> skip 6 steps
    positions = [[0.01 * k] * 6 for k in range(20)]
    ok = buf.ingest_chunk(
        {
            "control_epoch": 3,
            "frame_seq": 1,
            "dt_s": 1.0 / 30.0,
            "edge_capture_monotonic_ns": 1_000 * MS,
            "positions": positions,
        },
        now_ns=1_200 * MS,
    )
    assert ok is True
    assert buf.telemetry.chunks_accepted == 1
    assert abs(buf.telemetry.avg_rtt_ms - 200.0) < 1e-6
    assert buf._chunk[0][0] == pytest.approx(0.06, abs=1e-6)

    # Stale epoch dropped
    assert buf.ingest_chunk(
        {"control_epoch": 2, "frame_seq": 2, "dt_s": 1.0 / 30.0, "edge_capture_monotonic_ns": 1_200 * MS, "positions": positions},
        now_ns=1_220 * MS,
    ) is False
    assert buf.telemetry.chunks_dropped_epoch == 1

    # Out-of-order seq dropped
    assert buf.ingest_chunk(
        {"control_epoch": 3, "frame_seq": 1, "dt_s": 1.0 / 30.0, "edge_capture_monotonic_ns": 1_200 * MS, "positions": positions},
        now_ns=1_220 * MS,
    ) is False
    assert buf.telemetry.chunks_dropped_order == 1

    # Expired chunk (RTT exceeds entire chunk duration) dropped
    assert buf.ingest_chunk(
        {"control_epoch": 3, "frame_seq": 2, "dt_s": 1.0 / 30.0, "edge_capture_monotonic_ns": 1_000 * MS, "positions": positions},
        now_ns=3_000 * MS,
    ) is False
    assert buf.telemetry.chunks_dropped_expired == 1


def test_chunk_buffer_braking_envelope_no_overshoot_and_timeout_safe_hold():
    buf = VlaChunkBuffer(
        JOINTS,
        [0.0] * 6,
        control_epoch=1,
        cloud_timeout_ms=500,
        handover_duration_s=0.1,
        max_vel_rad_s=0.75,
        max_acc_rad_s2=2.8,
        tail_hold_steps=18,
    )
    target = [0.25, 0.0, 0.0, 0.0, 0.0, 0.0]
    buf.ingest_chunk(
        {
            "control_epoch": 1,
            "frame_seq": 1,
            "dt_s": 1.0 / 30.0,
            "edge_capture_monotonic_ns": 1_000 * MS,
            "positions": [target for _ in range(50)],
        },
        now_ns=1_050 * MS,
    )
    # Step smoothly for 400 ms at 50 Hz; verify zero overshoot beyond target
    max_q0 = 0.0
    now = 1_050 * MS
    for _ in range(20):
        now += 20 * MS
        q = buf.step(now, 0.02)
        max_q0 = max(max_q0, q[0])
    assert max_q0 <= 0.25 + 1e-4
    assert buf.telemetry.max_joint_step_rad <= 0.75 * 0.02 + 1e-6
    assert buf.safe_hold is False

    # Exceed cloud_timeout_ms (500 ms after last chunk at 1050 ms -> 1600 ms)
    buf.step(1_600 * MS, 0.02)
    assert buf.safe_hold is True
    assert buf.safe_hold_reason == "cloud_chunk_timeout"
    assert buf.telemetry.safe_hold_count == 1


# ---- ExecutionCoordinator + ExecutionRpc end-to-end tests --------------------------------------------------


@pytest.mark.parametrize("tier,sim_rtt_ms", [("edge", 15), ("cloud", 180)])
def test_vla_policy_tier_a_and_b_end_to_end(tmp_path, tier, sim_rtt_ms):
    calls = []

    async def fake_vla_server(payload: dict) -> dict:
        calls.append(payload)
        clock.advance_ns(sim_rtt_ms * MS)
        seq = payload["frame_seq"]
        return {
            "control_epoch": payload["control_epoch"],
            "frame_seq": seq,
            "edge_capture_monotonic_ns": payload["edge_capture_monotonic_ns"],
            "dt_s": 1.0 / 30.0,
            "positions": [[0.05 * seq, 0.1, 0.05, 0.0, 0.0, 0.0] for _ in range(50)],
            "done": seq >= 2,
        }

    clock, store, coord, provider = _setup_arm_only(tmp_path, fake_vla_server)

    async def run():
        try:
            await _arm_ready(clock, coord, "b601")
            sess = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", sess["session_id"], ["arm"])
            epoch = claimed["claims"][0]["control_epoch"]
            sub = await coord.submit_motion(
                ALICE,
                "b601",
                session_id=sess["session_id"],
                control_epoch=epoch,
                request_id={"namespace_id": sess["namespace_id"], "sequence": 1},
                definition_version="1",
                resource="arm",
                motion=_vla_motion(tier=tier, query_hz=20.0),
            )
            tid = sub["value"]["task_id"]
            await coord.drain()
            for _ in range(40):
                clock.advance_ns(50 * MS)
                await coord.poll()
                snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
                if snap["phase"] == "succeeded" and snap["stop_status"] == "confirmed":
                    break
                await asyncio.sleep(0.005)
            snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
            assert snap["phase"] == "succeeded", snap
            assert snap["stop_status"] == "confirmed", snap
            assert snap["result"]["kind"] == "vla_policy"
            assert snap["result"]["executed"] is True
            assert snap["result"]["tier"] == tier
            assert snap["result"]["chunks_accepted"] >= 2
            assert snap["result"]["safe_hold_count"] == 0
            assert snap["result"]["avg_rtt_ms"] == pytest.approx(sim_rtt_ms, abs=1.0)
            assert snap["result"]["measured"]["positions"]["joint1"] > 0.0
            assert snap["evidence"]["kind"] == "stopped"
            assert snap["evidence"]["evidence"]["kind"] == "arm"
            assert len(calls) >= 2
        finally:
            store.close()

    asyncio.run(run())


def test_vla_policy_plan_only_and_hold_on_revoke_guard(tmp_path):
    called = False

    async def never_called(_payload: dict) -> dict:
        nonlocal called
        called = True
        return {}

    clock, store, coord, _provider = _setup_arm_only(tmp_path, never_called)

    async def run():
        try:
            await _arm_ready(clock, coord, "b601")
            sess = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", sess["session_id"], ["arm"])
            epoch = claimed["claims"][0]["control_epoch"]

            # Fail-closed: hold_on_revoke=False refused for executed vla_policy
            with pytest.raises(SdkError) as exc:
                await coord.submit_motion(
                    ALICE,
                    "b601",
                    session_id=sess["session_id"],
                    control_epoch=epoch,
                    request_id={"namespace_id": sess["namespace_id"], "sequence": 1},
                    definition_version="1",
                    resource="arm",
                    motion=_vla_motion(hold_on_revoke=False, plan_only=False),
                )
            assert exc.value.code == "INVALID_ARGUMENT"

            # plan_only=True succeeds without invoking the chunk backend or moving
            sub = await coord.submit_motion(
                ALICE,
                "b601",
                session_id=sess["session_id"],
                control_epoch=epoch,
                request_id={"namespace_id": sess["namespace_id"], "sequence": 2},
                definition_version="1",
                resource="arm",
                motion=_vla_motion(plan_only=True),
            )
            tid = sub["value"]["task_id"]
            await coord.drain()
            await coord.poll()
            snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
            assert snap["phase"] == "succeeded"
            assert snap["stop_status"] == "not_executed"
            assert snap["result"]["kind"] == "vla_policy"
            assert snap["result"]["executed"] is False
            assert snap["result"]["measured"] is None
            assert called is False
        finally:
            store.close()

    asyncio.run(run())


def test_vla_policy_cloud_timeout_triggers_safe_hold_latch_and_rearm(tmp_path):
    async def outage_server(_payload: dict) -> dict:
        raise TimeoutError("simulated cloud outage")

    clock, store, coord, provider = _setup_arm_only(tmp_path, outage_server)

    async def run():
        try:
            await _arm_ready(clock, coord, "b601")
            sess = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", sess["session_id"], ["arm"])
            epoch = claimed["claims"][0]["control_epoch"]
            sub = await coord.submit_motion(
                ALICE,
                "b601",
                session_id=sess["session_id"],
                control_epoch=epoch,
                request_id={"namespace_id": sess["namespace_id"], "sequence": 1},
                definition_version="1",
                resource="arm",
                motion=_vla_motion(cloud_timeout_ms=200),
            )
            tid = sub["value"]["task_id"]
            await coord.drain()
            for _ in range(30):
                clock.advance_ns(50 * MS)
                await coord.poll()
                snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
                if snap["phase"] == "failed" and snap["stop_status"] == "confirmed":
                    break
                await asyncio.sleep(0.005)
            snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
            assert snap["phase"] == "failed"
            assert snap["stop_status"] == "confirmed"
            assert snap["error"]["detail"] == "cloud_chunk_timeout"
            assert snap["evidence"]["kind"] == "stopped"
            assert snap["evidence"]["evidence"]["kind"] == "arm"
            assert coord.sessions.resource("b601", "arm").latched is True

            # Operator stop-proof rearm advances control_epoch cleanly
            clock.advance_ns(50 * MS)
            receipt = await coord.rearm(OPERATOR, "b601", "arm", epoch, "cloud_recovered")
            assert receipt["control_epoch"] == epoch + 1
            assert coord.sessions.resource("b601", "arm").latched is False
        finally:
            store.close()

    asyncio.run(run())


def test_vla_policy_mid_run_cancel_proves_stop_evidence(tmp_path):
    gate = asyncio.Event()

    async def slow_server(payload: dict) -> dict:
        if payload["frame_seq"] >= 2:
            await gate.wait()
        return {
            "control_epoch": payload["control_epoch"],
            "frame_seq": payload["frame_seq"],
            "edge_capture_monotonic_ns": payload["edge_capture_monotonic_ns"],
            "dt_s": 1.0 / 30.0,
            "positions": [[0.02] * 6 for _ in range(50)],
            "done": False,
        }

    clock, store, coord, _provider = _setup_arm_only(tmp_path, slow_server)

    async def run():
        try:
            await _arm_ready(clock, coord, "b601")
            sess = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", sess["session_id"], ["arm"])
            epoch = claimed["claims"][0]["control_epoch"]
            sub = await coord.submit_motion(
                ALICE,
                "b601",
                session_id=sess["session_id"],
                control_epoch=epoch,
                request_id={"namespace_id": sess["namespace_id"], "sequence": 1},
                definition_version="1",
                resource="arm",
                motion=_vla_motion(query_hz=20.0),
            )
            handle = sub["value"]
            await coord.drain()
            clock.advance_ns(60 * MS)
            await asyncio.sleep(0.02)
            # Mid-run cancel must fence and confirm ArmStopEvidence
            clock.advance_ns(60 * MS)
            await coord.cancel(ALICE, handle, sess["namespace_id"] + ":cancel-1")
            clock.advance_ns(60 * MS)
            await coord.poll()
            snap = coord.store.get_task_v2(ALICE.identity, "b601", handle["task_id"])
            assert snap["phase"] == "cancelled"
            assert snap["stop_status"] == "confirmed"
            assert snap["evidence"]["kind"] == "stopped"
            assert snap["evidence"]["evidence"]["kind"] == "arm"
        finally:
            gate.set()
            store.close()

    asyncio.run(run())


def test_vla_policy_enforces_arm_requires_still_base_interlock(tmp_path):
    clock = FakeClock(boot_id="boot-mob", now_ns=1_000 * MS)
    store = TaskStore(
        tmp_path / "mob.sqlite",
        clock=clock,
        namespace_ttl_ns=60 * S,
        history_ttl_ns=120 * S,
        max_tasks=100,
    )
    policy = Policy([Grant("alice", "tracer_b601", verb_allow=("execution.*",))])
    from robot_gateway.execution.sessions import RecoveryLimits

    base_provider = FakeProvider(clock, robot_id="tracer_b601")
    arm_provider = VlaPolicyProvider(
        robot_id="tracer_b601",
        clock=clock,
        joint_names=JOINTS,
        stop_evidence=STOP_EVIDENCE,
        execution=EXECUTION,
        default_endpoint="http://127.0.0.1:8780/predict_chunk",
    )
    sessions = ExecutionSessions(
        store,
        clock=clock,
        policy=policy,
        resources={
            ("tracer_b601", "base"): base_provider.backend_instance,
            ("tracer_b601", "arm"): arm_provider.backend_instance,
        },
        session_timeout_ns=10 * S,
        heartbeat_interval_ns=2 * S,
        recovery_limits=RecoveryLimits(
            max_linear_speed=0.05,
            max_angular_speed=0.05,
            window_ns=20 * MS,
            max_age_ns=5 * S,
        ),
        evidence_policies={"tracer_b601": STOP_EVIDENCE},
    )
    supervisor = Supervisor(sessions, gate_lease_ns=1 * S, renewal_period_ns=200 * MS)
    coord = ExecutionCoordinator(
        sessions,
        supervisor,
        providers={("tracer_b601", "base"): base_provider, ("tracer_b601", "arm"): arm_provider},
        definitions={"tracer_b601": _composite_definition("tracer_b601")},
        max_state_age_ns=5 * S,
        provider_timeout_s=5.0,
        policies={"tracer_b601": {"arm_requires_still_base": True, "gripper_during_arm": True}},
    )

    async def run():
        try:
            clock.advance_ns(50 * MS)
            await coord.reconcile()
            clock.advance_ns(50 * MS)
            await coord.rearm(ALICE, "tracer_b601", "base", 1, "startup")
            await coord.rearm(ALICE, "tracer_b601", "arm", 1, "startup")
            sess = coord.sessions.open_robot(ALICE, "tracer_b601")
            claimed = await coord.claim(ALICE, "tracer_b601", sess["session_id"], ["base", "arm"])
            epochs = {c["resource"]: c["control_epoch"] for c in claimed["claims"]}
            with pytest.raises(SdkError) as exc:
                await coord.submit_motion(
                    ALICE,
                    "tracer_b601",
                    session_id=sess["session_id"],
                    control_epoch=epochs["arm"],
                    request_id={"namespace_id": sess["namespace_id"], "sequence": 1},
                    definition_version="1",
                    resource="arm",
                    motion=_vla_motion(plan_only=True),
                )
            assert exc.value.code == "BASE_NOT_STILL"
        finally:
            store.close()

    asyncio.run(run())
