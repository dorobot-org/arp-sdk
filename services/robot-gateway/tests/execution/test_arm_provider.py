"""ArmProvider over arm-exec/2 (Task 8), against the in-process authority that speaks the pinned schema."""
import asyncio
import copy
import json
import os
import socket

import pytest
from open_robot_sdk.errors import SdkError

from robot_gateway.providers.arm_execution import ArmExecRpc, ArmProvider, arm_error, decode_reply
from robot_gateway.providers.arm_execution_wire import encode_message, parse_message

from .fake_arm_exec import MS, FakeArmExec
from .test_aggregation import ARM_MANAGED as ARM, robot_profile

STOP_EVIDENCE = dict(simulated=True, stillness_rad=0.01, window_ns=10 * MS, max_gap_ns=10 * MS, max_age_ns=50 * MS)
EXECUTION = dict(simulated=True, health_ttl_ns=300 * MS, lease_ttl_ns=200 * MS, renewal_period_ns=50 * MS,
                 rearm_budgets_ns=dict(adapter=100 * MS, relay=200 * MS, provider=300 * MS))
NAMED = dict(kind="arm_named", name="home", plan_only=False, budget_ns=5_000 * MS, valid_until=None)
GRIP = dict(kind="gripper", position=0.5, effort=None, plan_only=False, budget_ns=5_000 * MS, valid_until=None)


def component(*, stop_evidence=STOP_EVIDENCE, execution=EXECUTION, gripper=True):
    from robot_gateway.execution.robot_profile import RobotProfile
    profile = robot_profile(gripper=gripper)
    arm = profile["components"][1]
    if stop_evidence is not None:
        arm["stop_evidence"] = dict(stop_evidence)
    if execution is not None:
        arm["execution"] = copy.deepcopy(execution)
    return RobotProfile.parse(profile).components[1]


async def connect(clock, fake=None, **kw):
    fake = fake or FakeArmExec(clock, ARM["payload"], gripper=kw.get("gripper", True))
    provider = await ArmProvider.connect(component(**kw), robot_id="r1", clock=clock, rpc=fake,
                                         resources=fake.binding["resources"], simulated=True)
    return provider, fake


def record(provider, goal="g-1", *, motion=NAMED, resource="arm", epoch=None, task="t-1", deadline=None):
    return dict(task=dict(robot_id="r1", task_id=task, service_epoch="se-1"),
                request_id=dict(namespace_id="ns-1", sequence=1), backend_goal_id=goal,
                backend_instance=provider.backend_instance, resource=resource,
                control_epoch=provider._epoch if epoch is None else epoch, boot_id="test-boot", motion=copy.deepcopy(motion),
                hard_deadline_ns=deadline or provider.clock.monotonic_ns() + 5_000 * MS)


def lease(rec, *, sequence=1, until=None, clock=None):
    return dict(robot_id="r1", resource=rec["resource"], task_id=rec["task"]["task_id"], backend_goal_id=rec["backend_goal_id"],
                backend_instance=rec["backend_instance"], control_epoch=rec["control_epoch"], sequence=sequence,
                boot_id="test-boot", hard_deadline_ns=rec["hard_deadline_ns"],
                valid_until_ns=until if until is not None else clock.monotonic_ns() + 150 * MS)


async def prove(provider):
    """Read every domain member's stop window under the latest revoke, as the coordinator's domain proof does."""
    return {r: await provider.read_evidence(r) for r in provider.resources}


async def armed(clock, **kw):
    """A provider whose domain was revoked, proven still and rearmed to epoch 2, with current health."""
    provider, fake = await connect(clock, **kw)
    await provider.health(clock.monotonic_ns())
    await provider.revoke("arm", 1, stop_revision=1)
    clock.advance_ns(20 * MS)
    await prove(provider)
    await provider.rearm("arm", 1, 2, "test")
    return provider, fake


async def send(provider, rec, clock):
    await provider.renew(lease(rec, clock=clock))
    return await provider.dispatch(rec)


def code(error):
    return getattr(error.value, "code", None)


def test_describe_requires_exact_capability_set_and_pinned_digest(clock):
    async def run():
        provider, fake = await connect(clock)
        assert provider.capabilities.instance_id == ARM["payload"]["instance_id"] and not provider.invalid
        breaks = [
            lambda f: setattr(f, "gripper", False),                                    # gripper.motion/2 missing
            lambda f: f.payload.__setitem__("description_sha256", "0" * 64),           # digest not the pinned one
            lambda f: f.binding.__setitem__("robot_id", "r2"),                         # another robot
            lambda f: f.binding.__setitem__("boot_id", "other-boot"),                  # another host or boot
            lambda f: setattr(f, "ready", False),
            lambda f: setattr(f, "restart_required", True),
            lambda f: setattr(f, "simulated", False),
        ]
        for change in breaks:
            other = FakeArmExec(clock, ARM["payload"])
            change(other)
            with pytest.raises(Exception):
                await connect(clock, other)
    asyncio.run(run())


def test_dispatch_same_id_same_content_is_idempotent(clock):
    async def run():
        provider, fake = await armed(clock)
        rec = record(provider)
        assert await send(provider, rec, clock) == {"kind": "accepted", "value": "g-1"}
        assert await provider.dispatch(rec) == {"kind": "accepted", "value": "g-1"}
        assert len(fake.motions) == 1 and [c[0] for c in fake.calls].count("dispatch") == 2
    asyncio.run(run())


def test_dispatch_same_id_other_content_is_duplicate_motion_id(clock):
    async def run():
        provider, fake = await armed(clock)
        await send(provider, record(provider), clock)
        with pytest.raises(SdkError) as error:
            await provider.dispatch(record(provider, motion=dict(NAMED, name="ready")))
        assert code(error) == "DUPLICATE_MOTION_ID"       # never a definite refusal: that id is recorded
        assert fake.motions["g-1"]["params"]["motion"]["name"] == "home"
    asyncio.run(run())


def test_a_dispatch_without_a_preceding_lease_sends_nothing(clock):
    async def run():
        provider, fake = await armed(clock)
        with pytest.raises(SdkError) as error:
            await provider.dispatch(record(provider))
        assert code(error) == "LEASE_UNAVAILABLE" and "dispatch" not in [c[0] for c in fake.calls]
    asyncio.run(run())


def test_lease_lapse_aborts_motion_lease_expired(clock):
    async def run():
        provider, fake = await armed(clock)
        rec = record(provider)
        await send(provider, rec, clock)
        clock.advance_ns(100 * MS)
        await provider.renew(lease(rec, sequence=2, clock=clock))      # renewed: sequence 2 on the wire
        assert fake.motions["g-1"]["lease_seq"] == 2
        await provider.health(clock.monotonic_ns())                 # health stays current: only the lease lapses
        clock.advance_ns(200 * MS)
        found = await provider.lookup("g-1")
        assert (found["phase"], found["record"]["reason"]) == ("failed", "lease_expired")
        await provider.renew(lease(rec, sequence=3, clock=clock))      # NOT_ACTIVE: a lease is moot, not a fault
    asyncio.run(run())


def test_health_expiry_stops_and_latches(clock):
    async def run():
        provider, fake = await armed(clock)
        await send(provider, record(provider), clock)
        clock.advance_ns(301 * MS)
        found = await provider.lookup("g-1")
        assert (found["phase"], found["record"]["reason"]) == ("cancelled", "health_expired") and fake.latched
        await provider.health(clock.monotonic_ns())              # health never clears the latch
        rec = record(provider, "g-2", task="t-2")
        assert (await send(provider, rec, clock))["value"]["code"] == "GATE_LATCHED"
    asyncio.run(run())


def test_revoke_superseded_maps_fence_superseded(clock):
    async def run():
        provider, fake = await connect(clock)
        await provider.revoke("arm", 1, stop_revision=5)
        with pytest.raises(SdkError) as error:
            await provider.revoke("arm", 1, stop_revision=3)
        assert code(error) == "FENCE_SUPERSEDED"
        assert error.value.summary["current_fence_seq"] == "1" and error.value.summary["ack_pending"] is False
    asyncio.run(run())


def test_evidence_requires_adapter_confirmed_after_fence_and_contiguous_still_samples(clock):
    async def run():
        provider, fake = await connect(clock)
        receipt = await provider.revoke("arm", 1, stop_revision=1)
        assert receipt == dict(robot_id="r1", resource="arm", control_epoch=1,
                               backend_instance=provider.backend_instance, revoked=True)
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "STOP_PENDING"                       # window shorter than the profile's
        clock.advance_ns(20 * MS)
        arm = await provider.read_evidence("arm")
        ack_at = int(fake.latest_revoke["ack_at_ns"])
        assert arm["kind"] == "arm" and arm["adapter_stop"]["state"] == "confirmed" and arm["control_epoch"] == 1
        assert arm["window_start"]["value_ns"] >= ack_at and arm["first_seq"] <= arm["last_seq"]
        assert set(arm["joint_position_range_rad"]) == {"j1", "j2", "j3", "j4"}
        gripper = await provider.read_evidence("gripper")
        assert (gripper["kind"], gripper["state"], gripper["resource"]) == ("gripper", "idle", "gripper")
        for mode, detail in (("gap", "SEQ_GAP"), ("stop_failed", "STOP_FAILED")):
            fake.evidence_mode = mode
            with pytest.raises(SdkError) as error:
                await provider.read_evidence("arm")
            assert code(error) == "BACKEND_UNCONFIRMED" and error.value.arm_detail == detail
        fake.evidence_mode = "ok"
        fake.joint_range = {"j1": 0.0}                             # a window that misses joints proves nothing
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "RECOVERY_UNPROVEN"
    asyncio.run(run())


def test_window_request_adds_the_stamp_uncertainty_the_gateway_subtracts(clock):
    """G4: the gateway proves a window by ``span - start.uncertainty_ns - end.uncertainty_ns >= window_ns``, while
    arm-exec/2 answers once the raw span reaches the requested ``window_ns``. The provider asks for ``window_ns`` plus
    the uncertainty of the last window it read from that joint source, and a window that is short only after the
    subtraction is STOP_PENDING (not proven, no new revoke). The gateway's own check is unchanged."""
    async def run():
        clock.advance_ns(1_000 * MS)                                       # stamps keep uncertainty <= value
        provider, fake = await connect(clock)
        fake.stamp_uncertainty_ns = fake.sample_lag_ns = 3 * MS           # the newest sample's uncertainty elapsed
        await provider.revoke("arm", 1, stop_revision=1)
        window, changed = STOP_EVIDENCE["window_ns"], int(fake.latest_revoke["ack_at_ns"]) + MS
        clock.advance_ns(changed + window + 3 * MS - clock.monotonic_ns())   # raw span exactly window_ns
        generation = provider._generation
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "STOP_PENDING" and "arm" not in provider._proven
        clock.advance_ns(3 * MS)                                           # raw span window + 3 ms: still short
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "STOP_PENDING"
        clock.advance_ns(3 * MS)
        arm = await provider.read_evidence("arm")
        start, end = arm["window_start"], arm["window_end"]
        assert end["value_ns"] - start["value_ns"] - end["uncertainty_ns"] - start["uncertainty_ns"] >= window
        asked = [int(params["window_ns"]) for op, params in fake.calls if op == "evidence"]
        assert asked == [window, window + 6 * MS, window + 6 * MS]
        assert provider._generation == generation and provider._proven["arm"] == provider._revoke["ack"]["fence_seq"]
    asyncio.run(run())


def test_a_window_end_whose_uncertainty_has_not_elapsed_is_pending_and_one_ahead_is_unproven(clock):
    """S2: the gateway refuses a stamp while ``value_ns + uncertainty_ns`` lies after now. The provider answers that
    STOP_PENDING (it proves later, no new revoke) and keeps RECOVERY_UNPROVEN for a stamp ahead of now itself."""
    async def run():
        clock.advance_ns(1_000 * MS)
        provider, fake = await connect(clock)
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(100 * MS)                                          # the window is long enough
        generation = provider._generation
        fake.stamp_uncertainty_ns, fake.sample_lag_ns = 3 * MS, 1 * MS
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "STOP_PENDING" and "uncertainty" in error.value.detail
        assert provider._generation == generation and "arm" not in provider._proven
        fake.sample_lag_ns = -1 * MS                                       # stamped ahead of the gateway's now
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "RECOVERY_UNPROVEN"
        fake.sample_lag_ns = 3 * MS
        arm = await provider.read_evidence("arm")
        assert arm["window_end"]["value_ns"] + arm["window_end"]["uncertainty_ns"] <= clock.monotonic_ns()
    asyncio.run(run())


def test_the_gripper_sample_follows_the_same_uncertainty_rule(clock):
    async def run():
        clock.advance_ns(1_000 * MS)
        provider, fake = await connect(clock)
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(100 * MS)
        fake.gripper_uncertainty_ns, fake.sample_lag_ns = 3 * MS, 1 * MS
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("gripper")
        assert code(error) == "STOP_PENDING" and "uncertainty" in error.value.detail
        fake.sample_lag_ns = -1 * MS
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("gripper")
        assert code(error) == "RECOVERY_UNPROVEN"
        fake.sample_lag_ns = 3 * MS
        gripper = await provider.read_evidence("gripper")
        assert gripper["sampled_at"]["value_ns"] + gripper["sampled_at"]["uncertainty_ns"] <= clock.monotonic_ns()
    asyncio.run(run())


def test_window_request_beyond_the_arm_history_fails_closed(clock):
    """window_ns plus the stamp uncertainty must stay within arm-exec/2's 30 s history; beyond it the provider refuses
    to prove (RECOVERY_UNPROVEN) instead of sending a request the arm would refuse as bad_params."""
    async def run():
        clock.advance_ns(20_000 * MS)                                      # stamps keep uncertainty <= value
        provider, fake = await connect(clock)
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(20 * MS)
        fake.stamp_uncertainty_ns = 15_000 * MS                            # 2 x 15 s + window_ns > 30 s history
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "STOP_PENDING"
        clock.advance_ns(20 * MS)
        calls = len(fake.calls)
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "RECOVERY_UNPROVEN" and len(fake.calls) == calls
        # The refusal forgets the allowance: the next read asks for window_ns again and learns it anew, so one
        # outlying stamp cannot block every later proof (it still never proves while the uncertainty stays large).
        fake.stamp_uncertainty_ns = 0
        arm = await provider.read_evidence("arm")
        assert arm["kind"] == "arm"
        asked = [int(params["window_ns"]) for op, params in fake.calls if op == "evidence"]
        assert asked == [STOP_EVIDENCE["window_ns"]] * 2
    asyncio.run(run())


def test_evidence_without_source_stamps_is_backend_unconfirmed(clock):
    async def run():
        provider, fake = await armed(clock)
        fake.stamped = False
        with pytest.raises(SdkError) as error:                     # not a definite refusal: raised, never rejected
            await send(provider, record(provider), clock)
        assert (code(error), error.value.arm_detail) == ("BACKEND_UNCONFIRMED", "UNSTAMPED")
        await provider.revoke("arm", 2, stop_revision=2)
        clock.advance_ns(20 * MS)
        fake.evidence_mode = "unstamped"
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert (code(error), error.value.arm_detail) == ("BACKEND_UNCONFIRMED", "UNSTAMPED")
    asyncio.run(run())


def test_rearm_refused_without_profile_evidence_policy(clock):
    async def run():
        provider, fake = await connect(clock, stop_evidence=None)
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(20 * MS)
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "EVIDENCE_POLICY_MISSING" and "evidence" not in [c[0] for c in fake.calls]
    asyncio.run(run())


def test_arm_motions_refused_without_profile_ttls(clock):
    async def run():
        provider, fake = await connect(clock, execution=None)
        with pytest.raises(SdkError) as error:
            await provider.health(clock.monotonic_ns())
        assert code(error) == "EXECUTION_POLICY_MISSING" and "health" not in [c[0] for c in fake.calls]
        await provider.revoke("arm", 1, stop_revision=1)
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 1, 2, "test")
        assert code(error) == "EXECUTION_POLICY_MISSING"
    asyncio.run(run())


def test_rearm_refused_while_arm_gate_latched(clock):
    async def run():
        provider, fake = await connect(clock)
        await provider.health(clock.monotonic_ns())
        fake.estop = True                                          # operator estop held: the revoke is voided
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(20 * MS)
        await prove(provider)
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 1, 2, "test")
        assert code(error) == "ESTOP_ACTIVE"
        fake.estop = False                                         # the operator's release
        with pytest.raises(SdkError) as error:                    # a new attempt (a refused one is final)
            await provider.rearm("arm", 1, 2, "test")
        assert code(error) == "REVOKE_REQUIRED"
        attempts = [c[1]["attempt"]["attempt_id"] for c in fake.calls if c[0] == "rearm"]
        assert len(set(attempts)) == 2
        await provider.revoke("arm", 1, stop_revision=1)           # a fresh revoke (new operation id), not a replay
        revokes = [c[1]["operation_id"] for c in fake.calls if c[0] == "revoke"]
        assert len(set(revokes)) == 2 and fake.needs_revoke is False
        clock.advance_ns(20 * MS)
        await prove(provider)
        assert (await provider.rearm("arm", 1, 2, "test"))["control_epoch"] == 2
        assert (await provider.rearm("gripper", 1, 2, "test"))["resource"] == "gripper"   # one backend rearm
        assert [c[0] for c in fake.calls].count("rearm") == 3 and fake.epoch == 2 and not fake.latched
    asyncio.run(run())


def test_revoke_and_rearm_speak_the_backend_epoch_when_the_gateway_is_ahead(clock):
    async def run():
        provider, fake = await connect(clock)
        await provider.health(clock.monotonic_ns())
        receipt = await provider.revoke("arm", 3, stop_revision=4)  # a gateway rearm reserved epoch 3, never applied
        assert receipt["control_epoch"] == 3 and fake.latest_revoke["request"]["control_epoch"] == "1"
        clock.advance_ns(20 * MS)
        assert (await prove(provider))["arm"]["control_epoch"] == 3
        assert (await provider.rearm("arm", 3, 4, "test"))["control_epoch"] == 4
        attempt = [c[1]["attempt"] for c in fake.calls if c[0] == "rearm"][0]
        assert (attempt["expected_epoch"], attempt["new_epoch"]) == ("1", "4") and fake.epoch == 4
    asyncio.run(run())


def test_lost_reply_is_unknown_and_resolved_by_lookup(clock):
    async def run():
        provider, fake = await armed(clock)
        rec = record(provider)
        await provider.renew(lease(rec, clock=clock))
        fake.lose_reply.add("dispatch")
        with pytest.raises(asyncio.TimeoutError):
            await provider.dispatch(rec)
        assert (await provider.lookup("g-1"))["phase"] == "running"   # it was applied
        assert await provider.dispatch(rec) == {"kind": "accepted", "value": "g-1"}
        assert len(fake.motions) == 1
        assert (await provider.lookup("g-unknown"))["phase"] is None   # unknown is not proof of non-execution
    asyncio.run(run())


def test_cancel_of_gripper_motion_cancels_arm_motion_too(clock):
    async def run():
        provider, fake = await armed(clock)
        arm, grip = record(provider), record(provider, "g-2", motion=GRIP, resource="gripper", task="t-2")
        await send(provider, arm, clock)
        await send(provider, grip, clock)
        await provider.cancel("g-2", 2)
        assert (await provider.lookup("g-2"))["record"]["reason"] == "user"
        assert (await provider.lookup("g-1"))["phase"] == "cancelled"
    asyncio.run(run())


def test_a_definite_refusal_is_a_rejected_receipt(clock):
    async def run():
        provider, fake = await armed(clock)
        expired = dict(value_ns=clock.monotonic_ns(), clock_domain="test-boot", uncertainty_ns=0)
        receipt = await send(provider, record(provider, motion=dict(NAMED, valid_until=expired)), clock)
        assert receipt["kind"] == "rejected" and receipt["value"]["code"] == "REQUEST_EXPIRED"
        assert "g-1" not in fake.motions
    asyncio.run(run())


def test_retire_fences_a_task_and_evidence_needs_a_stopping_fence(clock):
    async def run():
        provider, fake = await armed(clock)
        active, done = record(provider), record(provider, "g-2", motion=GRIP, resource="gripper", task="t-2")
        await send(provider, active, clock)
        await send(provider, done, clock)
        fake.complete("g-2")
        receipt = await provider.retire(done)                      # final already: no fence stop
        assert receipt["retired"] is True and receipt["backend_goal_id"] == "g-2"
        clock.advance_ns(20 * MS)
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("gripper", task_id="t-2")
        assert (code(error), error.value.arm_detail) == ("BACKEND_UNCONFIRMED", "NO_FENCE_STOP")
        assert not provider.retire_held(active)                   # never retired: settlement must retire it
        await provider.retire(active)                              # active: a fence stop, then a proof
        assert await provider.retire(active) == await provider.retire(active)   # same operation id replays
        assert provider.retire_held(active) and provider.retire_held(done)      # C3 #41: reused, not resent
        assert not provider.retire_held(dict(active, backend_goal_id="g-other"))
        assert not provider.retire_held(dict(active, control_epoch=active["control_epoch"] + 1))
        clock.advance_ns(20 * MS)
        assert (await provider.read_evidence("arm", task_id="t-1"))["kind"] == "arm"
        assert (await provider.lookup("g-1"))["record"]["reason"] == "retired"
        await provider.revoke("arm", 2, stop_revision=2)
        clock.advance_ns(20 * MS)
        await prove(provider)
        await provider.health(clock.monotonic_ns())
        await provider.rearm("arm", 2, 3, "next")
        with pytest.raises(SdkError) as error:                     # gateway note 3: scope before replay
            await provider.retire(active)
        assert code(error) == "BACKEND_IDENTITY"
    asyncio.run(run())


def test_task_results_map_measured_arrivals_and_refuse_unproven_ones(clock):
    async def run():
        provider, fake = await armed(clock)
        rec, grip = record(provider), record(provider, "g-2", motion=GRIP, resource="gripper", task="t-2")
        await send(provider, rec, clock)
        await send(provider, grip, clock)
        fake.complete("g-1")
        fake.complete("g-2", outcome="blocked")
        arm = provider.task_result((await provider.lookup("g-1"))["record"], rec)
        assert arm["kind"] == "arm_motion" and arm["executed"] is True and arm["measured"]["seq"] == 150
        assert arm["measured"]["sampled_at"]["clock_domain"] == "test-boot"
        gripper = provider.task_result((await provider.lookup("g-2"))["record"], grip)
        assert gripper["measured"]["outcome"] == "blocked"
        found = (await provider.lookup("g-1"))["record"]
        for change in (lambda r: r["measured"].__setitem__("tolerance_rad", 0.05),     # above arrival_tolerance
                       lambda r: r["measured"]["sampled_at"].__setitem__("clock_domain", "other-boot"),
                       lambda r: r["measured"]["sampled_at"].__setitem__("value_ns", str(10**15)),
                       lambda r: r.__setitem__("plan_only", True)):
            bad = copy.deepcopy(found)
            change(bad)
            with pytest.raises(SdkError) as error:
                provider.task_result(bad, rec)
            assert code(error) == "BACKEND_RESULT_UNPROVEN"
        plan_only = record(provider, "g-3", motion=dict(GRIP, plan_only=True), resource="gripper", task="t-3")
        await send(provider, plan_only, clock)
        result = provider.task_result((await provider.lookup("g-3"))["record"], plan_only)
        assert result == dict(kind="gripper", executed=False, measured=None)
    asyncio.run(run())


def test_robot_frames_map_to_the_arms_own_frame(clock):
    async def run():
        provider, fake = await armed(clock)
        pose = dict(kind="arm_pose", position=[0.3, 0.0, 0.4], orientation=None, frame="arm_base", plan_only=True,
                    budget_ns=5_000 * MS, valid_until=dict(value_ns=4_000 * MS, clock_domain="test-boot", uncertainty_ns=0))
        assert provider.wire_motion(pose)["frame"] == "base"
        assert provider.wire_motion(pose)["valid_until"] == dict(value_ns=str(4_000 * MS), clock_domain="test-boot",
                                                                 uncertainty_ns="0")
        with pytest.raises(SdkError) as error:
            provider.wire_motion(dict(pose, frame="map"))
        assert code(error) == "UNSUPPORTED_FRAME"
    asyncio.run(run())


def test_a_changed_backend_instance_invalidates_the_provider(clock):
    async def run():
        provider, fake = await armed(clock)
        fake.payload["instance_id"] = fake.binding["backend_instance"] = "00000000-0000-0000-0000-000000000001"
        with pytest.raises(Exception):
            await provider.health(clock.monotonic_ns())
        assert provider.invalid
        with pytest.raises(SdkError) as error:
            await provider.lookup("g-1")
        assert code(error) == "BACKEND_IDENTITY"
    asyncio.run(run())


def test_errors_reflect_no_input(clock):
    # A free-text detail stays at the backend; the generic error answers the request of a connected socket.
    error = arm_error(dict(code="BUSY", detail="token=secret params=..."))
    assert error.code == "RESOURCE_BUSY" and "secret" not in str(error) and "params" not in str(error)
    generic = encode_message("ArmReply", dict(v="arm-exec/2", id="invalid", ok=False, value=None,
                                              error=dict(code="BAD_REQUEST")))
    with pytest.raises(SdkError) as raised:
        decode_reply(generic, "g123")
    assert raised.value.code == "BACKEND_PROTOCOL"
    with pytest.raises(SdkError) as raised:
        decode_reply(b'{"v":"arm-exec/2","id":"g123","ok":true}', "g123")   # schema-invalid reply
    assert raised.value.code == "BACKEND_PROTOCOL"


def test_loopback_transport_authenticates_and_matches_its_reply(clock, monkeypatch):
    """ArmExecRpc over a real 127.0.0.1 socket: a wrong token gets the generic error, never an echo."""
    async def run():
        loop = asyncio.get_running_loop()
        fake = FakeArmExec(clock, ARM["payload"])

        class Server(asyncio.DatagramProtocol):
            def connection_made(self, transport):
                self.transport = transport

            def datagram_received(self, data, addr):
                request = json.loads(data)
                if request.get("token") != "right-token":
                    reply = dict(v="arm-exec/2", id="invalid", ok=False, value=None, error=dict(code="BAD_REQUEST"))
                else:
                    reply = dict(v="arm-exec/2", id=request["id"], ok=True, value=fake._describe({}))
                self.transport.sendto(b'{"v":"arm-exec/2","id":"other","ok":true,"value":{}}', addr)  # not ours
                self.transport.sendto(encode_message("ArmReply", reply), addr)

        transport, _ = await loop.create_datagram_endpoint(Server, local_addr=("127.0.0.1", 0))
        port = transport.get_extra_info("sockname")[1]
        try:
            endpoint = dict(host="127.0.0.1", port=port, timeout_s=1.0, token_env="ARM_EXEC_TEST_TOKEN")
            monkeypatch.setenv("ARM_EXEC_TEST_TOKEN", "right-token")
            assert (await ArmExecRpc(endpoint).call("describe", {}))["protocol"] == "arm-exec/2"
            monkeypatch.setenv("ARM_EXEC_TEST_TOKEN", "wrong-token")
            with pytest.raises(SdkError) as error:
                await ArmExecRpc(endpoint).call("describe", {})
            assert error.value.code == "BACKEND_PROTOCOL" and "wrong-token" not in str(error.value)
        finally:
            transport.close()
    asyncio.run(run())


# ---- final review fixes (2026-12-07) ---------------------------------------------------------------------------

def test_not_ready_fails_the_pulse_and_an_identity_change_invalidates(clock):
    """Review I1: readiness and transport failures raise without unbinding; only identity (binding, instance,
    digest, mode) and restart_required invalidate, and invalidation blocks positive operations, never a stop."""
    async def run():
        provider, fake = await armed(clock)
        fake.ready = False
        with pytest.raises(SdkError) as error:
            await provider.health(clock.monotonic_ns())
        assert code(error) == "BACKEND_NOT_READY" and not provider.invalid
        fake.ready = True
        fake.lose_reply.add("describe")
        with pytest.raises(asyncio.TimeoutError):
            await provider.health(clock.monotonic_ns())
        assert not provider.invalid
        await provider.health(clock.monotonic_ns())
        fake.restart_required = True                    # arm-exec/2 keeps it for the life of the process
        with pytest.raises(SdkError):
            await provider.health(clock.monotonic_ns())
        assert provider.invalid
        rec = record(provider)
        with pytest.raises(SdkError) as error:
            await send(provider, rec, clock)
        assert code(error) == "BACKEND_IDENTITY" and not any(op == "dispatch" for op, _ in fake.calls)
        receipt = await provider.revoke("arm", 2, stop_revision=2)      # a stop still goes out
        assert receipt["revoked"] is True and fake.latched
        with pytest.raises(SdkError):
            await provider.rearm("arm", 2, 3, "after restart_required")
    asyncio.run(run())


def test_a_superseded_revoke_id_is_never_reused(clock):
    """Review (minor 1, re-graded): the revoke generation is in memory, so a new gateway on the same backend reuses
    rv.<E>.<S>.0 and replays an older revoke's acknowledgement. FENCE_SUPERSEDED from evidence or rearm moves the
    generation on, so the next proof revokes anew and the domain rearms."""
    async def run():
        provider, fake = await connect(clock)
        await provider.health(clock.monotonic_ns())
        fake.estop = True
        await provider.revoke("arm", 1, stop_revision=1)                # voided by the held estop (gateway note 2)
        fake.estop = False
        clock.advance_ns(20 * MS)
        await prove(provider)
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 1, 2, "x")
        assert code(error) == "REVOKE_REQUIRED"
        await provider.revoke("arm", 1, stop_revision=1)                # rv.1.1.1, the latest fence
        again = await ArmProvider.connect(component(), robot_id="r1", clock=clock, rpc=fake,
                                          resources=fake.binding["resources"], simulated=True)
        await again.health(clock.monotonic_ns())
        await again.revoke("arm", 1, stop_revision=1)                   # rv.1.1.0: the voided revoke's replay
        clock.advance_ns(20 * MS)
        with pytest.raises(SdkError) as error:
            await again.read_evidence("arm")
        assert code(error) == "FENCE_SUPERSEDED"
        await again.revoke("arm", 1, stop_revision=1)                   # a fresh id this time
        clock.advance_ns(20 * MS)
        await prove(again)
        await again.health(clock.monotonic_ns())
        receipt = await again.rearm("arm", 1, 2, "x")
        assert receipt["control_epoch"] == 2 and not fake.latched
    asyncio.run(run())


def test_concurrent_renewals_of_one_motion_are_sent_in_sequence(clock):
    """Review I3 (renew): two renewals of one motion in flight together never send the same sequence."""
    async def run():
        provider, fake = await armed(clock)
        rec = record(provider)
        await send(provider, rec, clock)
        real = provider.rpc

        class SlowRenew:
            async def call(self, op, params):
                value = await real.call(op, params)
                if op == "renew":
                    await asyncio.sleep(0.02)
                return value
        provider.rpc = SlowRenew()
        results = await asyncio.gather(provider.renew(lease(rec, sequence=2, clock=clock)),
                                       provider.renew(lease(rec, sequence=3, clock=clock)), return_exceptions=True)
        assert not [r for r in results if isinstance(r, BaseException)], results
        sent = [p["sequence"] for op, p in fake.calls if op == "renew"]
        assert sent == ["2", "3"] and fake.motions["g-1"]["lease_seq"] == 3
    asyncio.run(run())


def test_a_new_instance_answer_unbinds_the_provider(clock):
    """A positive op answered BACKEND_UNCONFIRMED NEW_INSTANCE (the adapter changed: restart_required for the life of
    the backend process) unbinds the provider: later positive ops are refused before anything is sent."""
    async def run():
        provider, fake = await armed(clock)
        real = provider.rpc

        class NewInstance:
            async def call(self, op, params):
                if op == "evidence":
                    raise arm_error(dict(code="BACKEND_UNCONFIRMED", detail="NEW_INSTANCE"))
                return await real.call(op, params)
        provider.rpc = NewInstance()
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "BACKEND_UNCONFIRMED" and provider.invalid
        provider.rpc = real
        sent = len(fake.calls)
        with pytest.raises(SdkError) as error:
            await provider.health(clock.monotonic_ns())
        assert code(error) == "BACKEND_IDENTITY" and len(fake.calls) == sent
    asyncio.run(run())


def test_health_pulses_from_two_callers_reach_the_backend_in_order(clock):
    """Review I3 at the provider: a pulse held by the transport before it is sent is never overtaken by a later one."""
    async def run():
        provider, fake = await armed(clock)
        real, first = provider.rpc, {"health": True}

        class SlowFirstSend:
            async def call(self, op, params):
                if op == "health" and first["health"]:
                    first["health"] = False
                    await asyncio.sleep(0.02)
                return await real.call(op, params)
        provider.rpc = SlowFirstSend()
        a = asyncio.create_task(provider.health(clock.monotonic_ns()))
        await asyncio.sleep(0)
        clock.advance_ns(1 * MS)
        b = asyncio.create_task(provider.health(clock.monotonic_ns()))
        results = await asyncio.gather(a, b, return_exceptions=True)
        assert not [r for r in results if isinstance(r, BaseException)], results
        sent = [int(p["sequence"]) for op, p in fake.calls if op == "health"]
        assert sent == sorted(sent) and len(set(sent)) == len(sent)
    asyncio.run(run())


def test_rearm_needs_the_revoke_of_its_own_epoch(clock):
    async def run():
        provider, fake = await armed(clock)                    # revoked at epoch 1, rearmed to 2
        before = sum(op == "rearm" for op, _ in fake.calls)
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 2, 3, "no revoke at epoch 2")
        assert code(error) == "RECOVERY_UNPROVEN"
        assert sum(op == "rearm" for op, _ in fake.calls) == before, "nothing sent"
    asyncio.run(run())


def test_a_restarted_gateway_keeps_health_sequences_rising(clock):
    """No durable counter: boot-monotonic time keeps a new gateway's first pulse above the last one's."""
    async def run():
        provider, fake = await armed(clock)
        for _ in range(3):
            clock.advance_ns(10 * MS)
            await provider.health(clock.monotonic_ns())
        again = await ArmProvider.connect(component(), robot_id="r1", clock=clock, rpc=fake,
                                          resources=fake.binding["resources"], simulated=True)
        clock.advance_ns(1 * MS)
        await again.health(clock.monotonic_ns())
        assert not fake.latched
    asyncio.run(run())


def test_a_joint_sample_lost_in_transport_revokes_anew_for_a_fresh_window(clock):
    """dora-moveit ARM_EXEC.md §Evidence (aaa8af1): the joint window starts at the fence's stop confirmation, so a
    sample dropped in transport inside it is a SEQ_GAP for that fence for as long as the backend keeps it (30 s); the
    gateway revokes again for a new confirmation and a new window. Only SEQ_GAP moves the revoke generation on: a new
    fence cures nothing else, so the other unconfirmed details still replay the same revoke."""
    async def run():
        provider, fake = await connect(clock)
        await provider.revoke("arm", 1, stop_revision=1)
        first = int(fake.latest_revoke["fence_seq"])
        clock.advance_ns(5 * MS)
        fake.drop_joint_sample()
        clock.advance_ns(20 * MS)
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "BACKEND_UNCONFIRMED" and error.value.arm_detail == "SEQ_GAP"
        await provider.revoke("arm", 1, stop_revision=1)               # the next proof: a new fence after the loss
        assert int(fake.latest_revoke["fence_seq"]) == first + 1
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert code(error) == "STOP_PENDING"                            # its own window fills
        clock.advance_ns(20 * MS)
        assert (await provider.read_evidence("arm"))["kind"] == "arm"
        fake.evidence_mode = "stop_failed"
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")
        assert error.value.arm_detail == "STOP_FAILED"
        await provider.revoke("arm", 1, stop_revision=1)               # replayed: the same fence
        assert int(fake.latest_revoke["fence_seq"]) == first + 1
    asyncio.run(run())


def test_a_rearm_cites_only_a_fence_whose_every_window_was_read_clean(clock):
    """Scoped review (Important 1): one backend rearm re-enables the whole domain with the latest revoke's
    acknowledgement, so it is sent only when every member's stop window was read clean under that fence and no read of
    it failed since. A SEQ_GAP moves the generation once per fence, however many reads meet it."""
    async def run():
        provider, fake = await connect(clock)
        await provider.health(clock.monotonic_ns())
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(20 * MS)
        await provider.read_evidence("arm")

        def sent():
            return sum(op == "rearm" for op, _ in fake.calls)
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 1, 2, "x")                      # the gripper's window is unread
        assert code(error) == "RECOVERY_UNPROVEN" and sent() == 0
        await provider.read_evidence("gripper")
        fake.drop_joint_sample()
        for _ in range(2):                                                # later reads of that fence meet the loss
            with pytest.raises(SdkError):
                await provider.read_evidence("arm")
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 1, 2, "x")                      # its windows broke after they were read
        assert code(error) == "RECOVERY_UNPROVEN" and sent() == 0
        clock.advance_ns(MS)
        await provider.revoke("arm", 1, stop_revision=1)
        assert [p["operation_id"] for op, p in fake.calls if op == "revoke"][-1] == "rv.1.1.1"   # one bump
        clock.advance_ns(20 * MS)
        await provider.read_evidence("gripper")                          # the new fence: the arm is unread
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 1, 2, "x")
        assert code(error) == "RECOVERY_UNPROVEN" and sent() == 0
        await provider.read_evidence("arm")
        await provider.health(clock.monotonic_ns())
        assert (await provider.rearm("arm", 1, 2, "x"))["control_epoch"] == 2
        cited = [p for op, p in fake.calls if op == "rearm"][-1]["fence"]["fence_seq"]
        assert cited == fake.latest_revoke["fence_seq"] == "2"
    asyncio.run(run())


class Interleave:
    """The fake behind a provider, running ``hook`` once before the first ``op`` call: a call from another proof
    arriving while that op is in flight."""

    def __init__(self, fake, op, hook):
        self.fake, self.op, self.hook, self.done = fake, op, hook, False

    async def call(self, op, params):
        if op == self.op and not self.done:
            self.done = True
            await self.hook()
        return await self.fake.call(op, params)


def test_a_stale_read_of_an_older_revoke_moves_nothing(clock):
    """A read of fence 1 answered FENCE_SUPERSEDED because this provider itself revoked again meanwhile (fence 2) is no
    reason to revoke anew: the next proof replays fence 2 instead of sending one more stop (scoped review, Minor 2)."""
    async def run():
        provider, fake = await connect(clock)
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(20 * MS)

        async def newer():
            await provider.revoke("arm", 1, stop_revision=2)
        provider.rpc = Interleave(fake, "evidence", newer)
        with pytest.raises(SdkError) as error:
            await provider.read_evidence("arm")                         # fence 1's window, read after fence 2
        assert code(error) == "FENCE_SUPERSEDED"
        await provider.revoke("arm", 1, stop_revision=2)
        assert fake.latest_revoke["fence_seq"] == "2"
        assert [p["operation_id"] for op, p in fake.calls if op == "revoke"] == ["rv.1.1.0", "rv.1.2.0", "rv.1.2.0"]
    asyncio.run(run())


def test_a_rearm_never_cites_a_revoke_that_arrived_while_it_was_sent(clock):
    """The rearm cites the revoke whose windows it checked, even when another revoke lands while it reads the backend
    epoch; the backend then refuses it as superseded. Citing the newer revoke instead would rearm on a stop window
    nobody read (scoped review, Important 1)."""
    async def run():
        provider, fake = await connect(clock)
        await provider.health(clock.monotonic_ns())
        await provider.revoke("arm", 1, stop_revision=1)
        clock.advance_ns(20 * MS)
        await prove(provider)

        async def newer():
            await provider.revoke("arm", 1, stop_revision=2)
        provider.rpc = Interleave(fake, "describe", newer)
        with pytest.raises(SdkError) as error:
            await provider.rearm("arm", 1, 2, "x")
        assert code(error) == "FENCE_SUPERSEDED" and fake.latched
        assert [p for op, p in fake.calls if op == "rearm"][-1]["fence"]["fence_seq"] == "1"
    asyncio.run(run())
