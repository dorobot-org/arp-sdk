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


def _clocked_policy(monkeypatch, hz, *, done_at=None, timeout_ms=2000, second_query_ms=0):
    clock = FakeClock(boot_id="rate-test", now_ns=0)
    samples = []
    queries = []

    async def chunk(payload):
        queries.append(clock.monotonic_ns())
        if len(queries) == 2:
            clock.advance_ns(second_query_ms * MS)
        return {"control_epoch": 1, "frame_seq": payload["frame_seq"], "positions": [[2.5] * 6] * 50,
                "done": payload["frame_seq"] == done_at}

    provider = VlaPolicyProvider(
        robot_id="b601", clock=clock, joint_names=JOINTS, stop_evidence=STOP_EVIDENCE,
        execution=EXECUTION, chunk_client=chunk, control_hz=hz,
    )
    buf = VlaChunkBuffer(JOINTS, provider.q, control_epoch=1, cloud_timeout_ms=timeout_ms, handover_duration_s=0)
    provider._tasks["goal"] = {"phase": "ACTIVE"}
    provider._leases["goal"] = 2 * S
    record = {"motion": _vla_motion(query_hz=20, cloud_timeout_ms=timeout_ms),
              "control_epoch": 1, "hard_deadline_ns": S}
    step = buf.step

    def track(now_ns, dt_s):
        q = step(now_ns, dt_s)
        samples.append((now_ns, q[0]))
        return q

    async def advance(delay):
        clock.advance_ns(round(delay * S))

    monkeypatch.setattr(buf, "step", track)
    monkeypatch.setattr(asyncio, "sleep", advance)
    asyncio.run(provider._run_policy_loop("goal", record, buf))
    return provider, queries, samples


@pytest.mark.parametrize("hz", [10, 50, 200])
def test_policy_polls_do_not_advance_the_limiter_early(hz, monkeypatch):
    provider, queries, samples = _clocked_policy(monkeypatch, hz)
    assert provider._tasks["goal"]["reason"] == "deadline"
    assert queries == list(range(0, S, 50 * MS))
    assert [t for t, _ in samples] == list(range(0, S, S // hz))
    for (t0, q0), (t1, q1) in zip(samples, samples[1:]):
        assert abs(q1 - q0) <= provider.max_vel_rad_s * (t1 - t0) / S + 1e-12


def test_late_chunk_does_not_trigger_a_catch_up_step(monkeypatch):
    _, _, samples = _clocked_policy(monkeypatch, 50, second_query_ms=29)
    # The 50 ms query returns at 79 ms. The next step after that is not at 80 ms.
    assert [t for t, _ in samples[:5]] == [0, 20 * MS, 40 * MS, 79 * MS, 99 * MS]


def test_final_chunk_waits_for_control_tick_without_requery(monkeypatch):
    provider, queries, samples = _clocked_policy(monkeypatch, 10, done_at=2)
    assert provider._tasks["goal"]["phase"] == "SUCCEEDED"
    assert queries == [0, 50 * MS]
    assert [t for t, _ in samples] == [0, 100 * MS]


def test_chunk_timeout_is_polled_between_control_ticks(monkeypatch):
    provider, queries, samples = _clocked_policy(monkeypatch, 10, timeout_ms=30)
    assert provider._tasks["goal"]["reason"] == "cloud_chunk_timeout"
    assert 30 * MS < provider.clock.monotonic_ns() < 50 * MS
    assert queries == [0] and len(samples) == 1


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


@pytest.mark.parametrize(
    "change, reason",
    [("lease_boundary", "lease_expired"), ("late", "lease_expired"),
     ("renew_at_expiry", "lease_expired"), ("renew_after_expiry", "lease_expired"),
     ("deadline", "deadline"), ("epoch", "epoch_revoked")],
)
def test_should_discard_inflight_response_when_execution_invalidates(tmp_path, change, reason):
    # Given: an otherwise valid final chunk, held until after the dispatch has started.
    queried, release = asyncio.Event(), asyncio.Event()

    async def delayed_chunk(payload):
        queried.set()
        await release.wait()
        return {
            "control_epoch": payload["control_epoch"],
            "frame_seq": payload["frame_seq"],
            "edge_capture_monotonic_ns": payload["edge_capture_monotonic_ns"],
            "positions": [[0.3] * len(JOINTS) for _ in range(50)],
            "done": True,
        }

    clock, store, coord, provider = _setup_arm_only(tmp_path, delayed_chunk)

    async def run():
        with store:
            await _arm_ready(clock, coord)
            session = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", session["session_id"], ["arm"])
            epoch = claimed["claims"][0]["control_epoch"]
            initial = list(provider.q)
            sub = await coord.submit_motion(
                ALICE, "b601", session_id=session["session_id"], control_epoch=epoch,
                request_id={"namespace_id": session["namespace_id"], "sequence": 1},
                definition_version="1", resource="arm",
                motion=_vla_motion(budget_ns=500 * MS if change == "deadline" else 30 * S),
            )
            await asyncio.wait_for(queried.wait(), 1.0)
            dispatch = store.get_dispatch(sub["value"]["task_id"])
            goal = dispatch["backend_goal_id"]
            worker = provider._workers[goal]

            # When: the epoch changes or local time reaches the lease/deadline during inference.
            if change == "epoch":
                provider._epoch += 1
            elif change in {"renew_at_expiry", "renew_after_expiry"}:
                # The controller's session and task budget remain live. A delayed
                # supervisor must not bridge a gap in the provider's own execution lease.
                expiry = provider._leases[goal]
                clock.advance_ns(S if change == "renew_at_expiry" else S + 100 * MS)
                await coord.supervise()
                assert coord.sessions.resource("b601", "arm").latched
                assert (await provider.lookup(goal))["phase"] == "failed"
                assert provider._leases[goal] == expiry
                with pytest.raises(SdkError) as error:
                    await provider.dispatch(dispatch)
                assert error.value.code == "REQUEST_CONFLICT"
            else:
                clock.advance_ns({"lease_boundary": S, "late": S + 100 * MS, "deadline": 500 * MS}[change])
            release.set()
            await asyncio.wait_for(worker, 1.0)
            await coord.drain()

            # Then: no sample was accepted or applied, even if the response marked the task done.
            assert provider.q == initial
            assert provider._buffers[goal].telemetry.chunks_accepted == 0
            assert provider._buffers[goal].safe_hold_reason == reason
            assert (await provider.lookup(goal))["phase"] == {
                "lease_expired": "failed", "deadline": "timed_out", "epoch_revoked": "cancelled"
            }[reason]

    asyncio.run(run())


def test_should_fence_an_undispatched_lease_when_control_is_revoked(tmp_path):
    # Given: the gateway has renewed a goal, but dispatch is delayed in transit.
    queried = asyncio.Event()

    async def chunk(payload):
        queried.set()
        return dict(payload, positions=[[0.2] * len(JOINTS)], done=True)

    clock, store, coord, provider = _setup_arm_only(tmp_path, chunk)
    dispatch = provider.dispatch
    renew = provider.renew
    renewal = {}

    async def remember(value):
        renewal.update(value)
        await renew(value)

    async def delayed(record):
        # When: a stop wins the race, before the provider sees this goal.
        await provider.revoke("arm", record["control_epoch"])
        return await dispatch(record)

    async def run():
        with store:
            await _arm_ready(clock, coord)
            provider.renew = remember
            provider.dispatch = delayed
            session = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", session["session_id"], ["arm"])
            epoch = claimed["claims"][0]["control_epoch"]
            sub = await coord.submit_motion(
                ALICE, "b601", session_id=session["session_id"], control_epoch=epoch,
                request_id={"namespace_id": session["namespace_id"], "sequence": 1},
                definition_version="1", resource="arm", motion=_vla_motion(),
            )
            await coord.drain()
            record = store.get_dispatch(sub["value"]["task_id"])
            # Then: neither renewal nor dispatch can bring back the old authority.
            assert renewal["backend_goal_id"] == record["backend_goal_id"]
            assert record["backend_goal_id"] not in provider._tasks and not queried.is_set()
            with pytest.raises(SdkError) as error:
                await renew(renewal)
            assert error.value.code == "STALE_EPOCH"
            with pytest.raises(SdkError) as error:
                await dispatch(record)
            assert error.value.code == "STALE_EPOCH"

            # A delayed old revoke cannot close the next, explicitly rearmed epoch.
            clock.advance_ns(50 * MS)
            await provider.read_evidence("arm")
            await provider.rearm("arm", epoch, epoch + 1, "recovered")
            await provider.revoke("arm", epoch)
            successor = dict(record, control_epoch=epoch + 1)
            with pytest.raises(SdkError) as error:
                await dispatch(successor)
            assert error.value.code == "LEASE_UNAVAILABLE"
            await renew(dict(renewal, control_epoch=epoch + 1))
            await dispatch(successor)
            await provider._workers[record["backend_goal_id"]]
            assert queried.is_set()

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


@pytest.mark.parametrize("bad", [
    {"positions": [["bad"] * 6]}, {"positions": [[float("nan")] * 6]}, {"positions": [[0] * 5]},
    {"dt_s": float("inf")}, {"done": "false"}, {"control_epoch": 2.5}, "invalid_json", "worker_error",
])
def test_should_abort_and_hold_when_inference_returns_invalid_data(tmp_path, bad):
    # Given: a response that cannot safely be applied, or a failing inference client.
    async def invalid_chunk(payload):
        if bad == "invalid_json":
            return json.loads("{")
        if bad == "worker_error":
            raise LookupError("client error")
        return {**payload, "positions": [[0.3] * len(JOINTS)], "done": True, **bad}

    clock, store, coord, provider = _setup_arm_only(tmp_path, invalid_chunk)

    async def run():
        with store:
            await _arm_ready(clock, coord)
            session = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", session["session_id"], ["arm"])
            initial = list(provider.q)
            # When: the gateway dispatches and polls the failed task.
            sub = await coord.submit_motion(
                ALICE, "b601", session_id=session["session_id"], control_epoch=claimed["claims"][0]["control_epoch"],
                request_id={"namespace_id": session["namespace_id"], "sequence": 1},
                definition_version="1", resource="arm", motion=_vla_motion(),
            )
            await coord.drain()
            tid = sub["value"]["task_id"]
            goal = store.get_dispatch(tid)["backend_goal_id"]
            for _ in range(10):
                clock.advance_ns(50 * MS)
                await coord.poll()
                snap = store.get_task_v2(ALICE.identity, "b601", tid)
                if snap["phase"] == "failed" and snap["stop_status"] == "confirmed":
                    break
                await asyncio.sleep(0)
            # Then: the client sees a terminal failure and motion is inhibited.
            reason = "policy_worker_failed" if bad == "worker_error" else "invalid_chunk"
            assert snap["phase"] == "failed" and snap["error"]["detail"] == reason
            assert snap["stop_status"] == "confirmed" and coord.sessions.resource("b601", "arm").latched
            assert provider._buffers[goal].safe_hold_reason == reason
            assert provider._buffers[goal].telemetry.chunks_accepted == 0
            assert provider.q == initial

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


# ---- Task 2b & Task 3: Live Tier B HTTP /predict_chunk soak + declarative profile wiring ------------------


def _start_test_http_vla_server(*, fail_after: int | None = None, jitter_s: tuple[float, ...] = (0.04, 0.08, 0.06)):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import threading
    import time

    state = {"calls": [], "drop": False, "epochs_seen": []}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return

        def do_GET(self):
            if self.path != "/health":
                self.send_error(404)
                return
            body = b'{"ok":true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            if self.path != "/predict_chunk":
                self.send_error(404)
                return
            req = json.loads(self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8"))
            state["calls"].append(req)
            state["epochs_seen"].append(int(req["control_epoch"]))
            idx = len(state["calls"])
            if state["drop"] or (fail_after is not None and idx > fail_after):
                self.send_response(504)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "29")
                self.end_headers()
                self.wfile.write(b'{"error":"SIMULATED_OUTAGE"}')
                return
            delay = jitter_s[(idx - 1) % len(jitter_s)]
            if delay > 0:
                time.sleep(delay)
            seq = int(req["frame_seq"])
            done = seq >= 3
            n = len(req["joint_names"])
            row = [0.04 * seq if j == 0 else (0.06 * seq if j == 1 else (0.03 * seq if j == 2 else 0.0)) for j in range(n)]
            resp = {
                "joint_names": req["joint_names"],
                "dt_s": 1.0 / 30.0,
                "positions": [row for _ in range(50)],
                "edge_capture_monotonic_ns": str(req["edge_capture_monotonic_ns"]),
                "frame_seq": seq,
                "control_epoch": int(req["control_epoch"]),
                "policy_id": req["policy_id"],
                "done": done,
            }
            body = json.dumps(resp, separators=(",", ":")).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    return srv, f"http://127.0.0.1:{port}/predict_chunk", state


def test_vla_policy_live_http_server_with_jitter_and_echo_skip(tmp_path):
    """Real loopback HTTP /predict_chunk server + VlaPolicyProvider (no mocked chunk_client)."""
    srv, url, state = _start_test_http_vla_server(jitter_s=(0.02, 0.05, 0.03))
    clock, store, coord, _provider = _setup_arm_only(tmp_path, chunk_client=None)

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
                motion=_vla_motion(tier="cloud", endpoint=url, query_hz=20.0, cloud_timeout_ms=2000),
            )
            tid = sub["value"]["task_id"]
            await coord.drain()
            for _ in range(80):
                clock.advance_ns(50 * MS)
                await coord.poll()
                snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
                if snap["phase"] == "succeeded" and snap["stop_status"] == "confirmed":
                    break
                await asyncio.sleep(0.01)
            snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
            assert snap["phase"] == "succeeded", snap
            assert snap["stop_status"] == "confirmed", snap
            assert snap["result"]["kind"] == "vla_policy"
            assert snap["result"]["chunks_accepted"] >= 3
            assert snap["result"]["safe_hold_count"] == 0
            assert len(state["calls"]) >= 3
            assert all(e == epoch for e in state["epochs_seen"])
        finally:
            srv.shutdown()
            srv.server_close()
            store.close()

    asyncio.run(run())


def test_vla_policy_live_http_mid_run_outage_safe_hold_and_recovery(tmp_path):
    """Real HTTP server drops mid-run (504) -> Safe-Hold + latch + stop-proof rearm -> next epoch recovers."""
    srv, url, state = _start_test_http_vla_server(fail_after=1, jitter_s=(0.01,))
    clock, store, coord, _provider = _setup_arm_only(tmp_path, chunk_client=None)

    async def run():
        try:
            await _arm_ready(clock, coord, "b601")
            sess = coord.sessions.open_robot(ALICE, "b601")
            claimed = await coord.claim(ALICE, "b601", sess["session_id"], ["arm"])
            epoch = claimed["claims"][0]["control_epoch"]

            # Run 1: server returns 504 on chunk #2 -> fail-closed Safe-Hold + latch
            sub = await coord.submit_motion(
                ALICE,
                "b601",
                session_id=sess["session_id"],
                control_epoch=epoch,
                request_id={"namespace_id": sess["namespace_id"], "sequence": 1},
                definition_version="1",
                resource="arm",
                motion=_vla_motion(tier="cloud", endpoint=url, query_hz=20.0, cloud_timeout_ms=1000),
            )
            tid = sub["value"]["task_id"]
            await coord.drain()
            for _ in range(50):
                clock.advance_ns(50 * MS)
                await coord.poll()
                snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
                if snap["phase"] == "failed" and snap["stop_status"] == "confirmed":
                    break
                await asyncio.sleep(0.01)
            snap = coord.store.get_task_v2(ALICE.identity, "b601", tid)
            assert snap["phase"] == "failed" and snap["error"]["detail"] == "cloud_chunk_timeout"
            assert snap["stop_status"] == "confirmed"
            assert coord.sessions.resource("b601", "arm").latched is True

            # Recover server & operator stop-proof rearm -> new epoch succeeds cleanly
            srv2, url2, state2 = _start_test_http_vla_server(fail_after=None, jitter_s=(0.01,))
            try:
                clock.advance_ns(50 * MS)
                receipt = await coord.rearm(OPERATOR, "b601", "arm", epoch, "http_server_restored")
                new_epoch = receipt["control_epoch"]
                assert new_epoch == epoch + 1

                # Reclaim arm on the active controller session (or after releasing the old session)
                claimed2 = await coord.claim(ALICE, "b601", sess["session_id"], ["arm"])
                assert claimed2["claims"][0]["control_epoch"] == new_epoch
                sub2 = await coord.submit_motion(
                    ALICE,
                    "b601",
                    session_id=sess["session_id"],
                    control_epoch=new_epoch,
                    request_id={"namespace_id": sess["namespace_id"], "sequence": 2},
                    definition_version="1",
                    resource="arm",
                    motion=_vla_motion(tier="cloud", endpoint=url2, query_hz=20.0, cloud_timeout_ms=1000),
                )
                tid2 = sub2["value"]["task_id"]
                await coord.drain()
                for _ in range(80):
                    clock.advance_ns(50 * MS)
                    await coord.poll()
                    snap2 = coord.store.get_task_v2(ALICE.identity, "b601", tid2)
                    if snap2["phase"] == "succeeded" and snap2["stop_status"] == "confirmed":
                        break
                    await asyncio.sleep(0.01)
                snap2 = coord.store.get_task_v2(ALICE.identity, "b601", tid2)
                assert snap2["phase"] == "succeeded", snap2
                assert snap2["stop_status"] == "confirmed", snap2
                assert all(e == new_epoch for e in state2["epochs_seen"])
            finally:
                srv2.shutdown()
                srv2.server_close()
        finally:
            srv.shutdown()
            srv.server_close()
            store.close()

    asyncio.run(run())


def test_declarative_vla_policy_profile_parsing_and_validation():
    from robot_gateway.execution.robot_profile import RobotProfile
    from .test_arm_only import arm_only_profile

    valid_cfg = {
        "tiers": ["edge", "cloud"],
        "default_endpoint": "http://127.0.0.1:8780/predict_chunk",
        "max_cloud_timeout_ms": 3000,
        "max_vel_rad_s": 0.75,
        "max_acc_rad_s2": 2.8,
        "control_hz": 50.0,
        "tail_hold_steps": 18,
    }
    p = arm_only_profile()
    p["components"][0]["vla_policy"] = copy.deepcopy(valid_cfg)
    parsed = RobotProfile.parse(p)
    assert parsed.arm.vla_policy == valid_cfg

    for bad_update in [
        {"tiers": []},
        {"tiers": ["thor"]},
        {"tiers": ["cloud", "cloud"]},
        {"max_cloud_timeout_ms": 0},
        {"max_vel_rad_s": -0.5},
        {"max_acc_rad_s2": 0.0},
        {"default_endpoint": "ftp://bad.example/predict"},
        {"control_hz": 5.0},
        {"tail_hold_steps": -1},
        {"unknown_key": 1},
    ]:
        bad_p = arm_only_profile()
        bad_p["components"][0]["vla_policy"] = {**valid_cfg, **bad_update}
        with pytest.raises(ValueError):
            RobotProfile.parse(bad_p)


def test_build_nav_execution_wraps_arm_provider_when_vla_policy_configured(tmp_path):
    """Declarative vla_policy in arm profile wraps ArmProvider so both arm_named and vla_policy work."""
    from robot_gateway.app import build_nav_execution
    from robot_gateway.providers.arm_execution import ArmProvider
    from robot_gateway.providers.vla_execution import VlaPolicyProvider
    from .fake_arm_exec import FakeArmExec
    from .test_aggregation import ARM_MANAGED
    from .test_arm_only import ARM_SETTINGS, all_grants, arm_only_profile

    srv, url, _state = _start_test_http_vla_server(jitter_s=(0.01,))
    clock = FakeClock(boot_id="test-boot", now_ns=1_000 * MS)
    store = TaskStore(
        tmp_path / "decl_vla.sqlite",
        clock=clock,
        namespace_ttl_ns=60 * S,
        history_ttl_ns=120 * S,
        max_tasks=100,
    )

    async def arm_factory(component, *, robot_id, clock, resources, simulated):
        fake = FakeArmExec(clock, copy.deepcopy(ARM_MANAGED["payload"]), robot_id=robot_id, gripper=True)
        return await ArmProvider.connect(
            component, robot_id=robot_id, clock=clock, resources=resources, simulated=simulated, rpc=fake
        )

    async def run():
        try:
            profile = arm_only_profile(gripper=True, robot_id="r1")
            profile["components"][0]["vla_policy"] = {
                "tiers": ["edge", "cloud"],
                "default_endpoint": url,
                "max_cloud_timeout_ms": 3000,
                "max_vel_rad_s": 0.75,
                "max_acc_rad_s2": 2.8,
            }
            coord = await build_nav_execution(
                [profile],
                store=store,
                clock=clock,
                policy=Policy(all_grants("r1")),
                settings=ARM_SETTINGS,
                arm_provider_factory=arm_factory,
            )
            assert isinstance(coord.providers[("r1", "arm")], VlaPolicyProvider)
            clock.advance_ns(50 * MS)
            await coord.reconcile()
            clock.advance_ns(50 * MS)
            await coord.rearm(OPERATOR, "r1", "arm", 1, "startup")

            sess = coord.sessions.open_robot(ALICE, "r1")
            claimed = await coord.claim(ALICE, "r1", sess["session_id"], ["arm", "gripper"])
            epochs = {c["resource"]: c["control_epoch"] for c in claimed["claims"]}

            # 1) Point-to-point arm_named still delegates cleanly to ArmProvider
            sub_named = await coord.submit_motion(
                ALICE,
                "r1",
                session_id=sess["session_id"],
                control_epoch=epochs["arm"],
                request_id={"namespace_id": sess["namespace_id"], "sequence": 1},
                definition_version="1",
                resource="arm",
                motion={"kind": "arm_named", "name": "home", "plan_only": True, "budget_ns": 5 * S, "valid_until": None},
            )
            await coord.drain()
            await coord.poll()
            snap_named = coord.store.get_task_v2(ALICE.identity, "r1", sub_named["value"]["task_id"])
            assert snap_named["phase"] == "succeeded" and snap_named["result"]["kind"] == "arm_motion"

            # 2) Continuous vla_policy uses declarative default_endpoint over live HTTP
            sub_vla = await coord.submit_motion(
                ALICE,
                "r1",
                session_id=sess["session_id"],
                control_epoch=epochs["arm"],
                request_id={"namespace_id": sess["namespace_id"], "sequence": 2},
                definition_version="1",
                resource="arm",
                motion=_vla_motion(tier="cloud", endpoint=None, query_hz=20.0, cloud_timeout_ms=2000),
            )
            tid = sub_vla["value"]["task_id"]
            await coord.drain()
            for hb_seq in range(1, 81):
                clock.advance_ns(50 * MS)
                coord.sessions.heartbeat(ALICE, sess["session_id"], hb_seq)
                await coord.poll()
                snap_vla = coord.store.get_task_v2(ALICE.identity, "r1", tid)
                if snap_vla["phase"] == "succeeded" and snap_vla["stop_status"] == "confirmed":
                    break
                await asyncio.sleep(0.01)
            snap_vla = coord.store.get_task_v2(ALICE.identity, "r1", tid)
            assert snap_vla["phase"] == "succeeded", snap_vla
            assert snap_vla["stop_status"] == "confirmed", snap_vla
            assert snap_vla["result"]["kind"] == "vla_policy"
            assert snap_vla["result"]["chunks_accepted"] >= 3
        finally:
            srv.shutdown()
            srv.server_close()
            store.close()

    asyncio.run(run())
