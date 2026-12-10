"""Arm and gripper tasks end to end (Task 8): coordinator → ArmProvider → the in-process arm-exec/2 authority.

Simulated throughout: the authority synthesizes its samples; nothing here is hardware evidence."""
import asyncio
import copy

import pytest
from open_robot_sdk.errors import SdkError
from robot_gateway.policy import Grant, Policy
from robot_gateway.providers.arm_execution import ArmProvider

from .fake_arm_exec import MS, FakeArmExec
from .test_aggregation import ARM_MANAGED, SETTINGS, no_gripper, robot_profile
from .test_arm_provider import EXECUTION, GRIP, NAMED, STOP_EVIDENCE
from .test_controller_slot import ALICE, BOB, GateRpc, claimed, code, epoch, session

SEQ = iter(range(1, 10**6))


async def arm_robot(store, clock, *, execution=EXECUTION, policies=None, grants=None, gripper=True):
    """A P4B-shaped robot whose arm and gripper speak arm-exec/2, with the base and the arm domain rearmed."""
    from robot_gateway.app import build_nav_execution
    profile = robot_profile(gripper=gripper)
    if policies is not None:
        profile["policies"] = policies
    profile["components"][1]["stop_evidence"] = dict(STOP_EVIDENCE)
    if execution is not None:
        profile["components"][1]["execution"] = copy.deepcopy(execution)
    rpc, fakes = GateRpc(clock, store), []

    async def arm_factory(component, *, robot_id, clock, resources, simulated):
        payload = copy.deepcopy(ARM_MANAGED["payload"])
        if "gripper" not in resources:
            no_gripper(payload)
        fakes.append(FakeArmExec(clock, payload, robot_id=robot_id, gripper="gripper" in resources))
        return await ArmProvider.connect(component, robot_id=robot_id, clock=clock, resources=resources,
                                         simulated=simulated, rpc=fakes[-1])
    grants = grants or [Grant(who, "r1", verb_allow=("execution.*",)) for who in ("alice", "bob")]
    c = await build_nav_execution([profile], store=store, clock=clock, policy=Policy(grants), settings=SETTINGS,
                                  rpc_factory=lambda p: rpc, arm_provider_factory=arm_factory)
    clock.advance_ns(20 * MS)
    await c.rearm(ALICE, "r1", "base", 1, "startup")
    if execution is not None:
        await c.reconcile()                 # the first proof revokes the domain; its stop window then fills
        clock.advance_ns(20 * MS)
        await c.rearm(ALICE, "r1", "arm", 1, "startup")
    return c, rpc, fakes[0]


async def submit(c, s, resource, motion, *, auth=ALICE, sequence=None):
    return await c.submit_motion(auth, "r1", session_id=s["session_id"], control_epoch=epoch(s, resource),
                                 request_id=dict(namespace_id=s["namespace_id"], sequence=sequence or next(SEQ)),
                                 definition_version=c.definitions_v2["r1"]["definition_version"],
                                 resource=resource, motion=copy.deepcopy(motion))


def view(c, task_id):
    return c.store.get_task_v2(ALICE.identity, "r1", task_id)


def goal(c, task_id):
    return c.store.get_dispatch(task_id)["backend_goal_id"]


def latched(c, resource):
    return c.sessions.resource("r1", resource).latched


async def running(c, s, resource, motion, fake):
    reply = await submit(c, s, resource, motion)
    assert reply["kind"] == "accepted", reply
    await c.drain()
    task_id = reply["value"]["task_id"]
    return task_id, fake.motions[goal(c, task_id)]


def test_an_arm_motion_runs_under_a_lease_and_succeeds_with_its_measured_arrival(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        assert not latched(c, "arm") and fake.epoch == 2 and not fake.latched
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        assert view(c, task_id)["phase"] == "running" and motion["record"]["phase"] == "ACTIVE"
        sent = motion["params"]
        assert sent["motion"] == dict(NAMED, budget_ns=str(NAMED["budget_ns"])), "the robot-exec/2 motion, verbatim"
        assert sent["lease"]["sequence"] == "1" and sent["task_id"] == task_id and sent["resource"] == "arm"
        clock.advance_ns(60 * MS)
        await c.supervise()                                               # the supervisor renews the lease
        assert motion["lease_seq"] == 2 and motion["record"]["phase"] == "ACTIVE"
        fake.complete(goal(c, task_id))
        await c.reconcile()
        task = view(c, task_id)
        assert task["phase"] == "succeeded" and task["result"]["kind"] == "arm_motion"
        assert task["result"]["executed"] is True and task["result"]["measured"]["seq"] == 150
        # A retire of a finished motion stops nothing (NO_FENCE_STOP): the stop proof needs a revoke (ruling).
        assert latched(c, "arm") and latched(c, "gripper") and task["stop_status"] == "stopping"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        task = view(c, task_id)
        assert task["stop_status"] == "confirmed" and task["evidence"]["evidence"]["kind"] == "arm"
        assert c.store.resource_status("r1", "arm")["task_id"] == task_id, "held until the domain is rearmed"
        await c.rearm(ALICE, "r1", "arm", c.sessions.resource("r1", "arm").control_epoch, "checked")
        assert c.store.resource_status("r1", "arm")["task_id"] is None and not latched(c, "arm")
    asyncio.run(run())


def test_cancel_retires_first_and_the_domain_stays_armed(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        handle = dict(robot_id="r1", task_id=task_id, service_epoch=c.store.service_epoch)
        snapshot = await c.cancel(ALICE, handle, s["namespace_id"] + ":cancel-1")
        assert snapshot["phase"] == "cancelling" and motion["record"]["reason"] == "retired"
        assert "cancel" not in [op for op, _ in fake.calls], "arm-exec/2 cancel is never sent"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        task = view(c, task_id)
        assert (task["phase"], task["stop_status"]) == ("cancelled", "confirmed")
        assert task["evidence"]["evidence"]["kind"] == "arm" and not latched(c, "arm") and not fake.latched
        assert c.store.resource_status("r1", "arm")["task_id"] is None
        again, _ = await running(c, s, "arm", dict(NAMED, name="ready"), fake)   # no rearm needed
        assert view(c, again)["phase"] == "running"
    asyncio.run(run())


def test_cancel_needs_the_permission_of_the_tasks_kind(store, clock):
    """An arm task is cancelled with arm.move, never with the base's move_to (deferred minor, Task 8)."""
    async def run():
        verbs = ("execution.arm.move", "execution.gripper.move", "execution.rearm", "execution.read", "execution.stop")
        c, rpc, fake = await arm_robot(store, clock, grants=[Grant("alice", "r1", verb_allow=verbs)])
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        handle = dict(robot_id="r1", task_id=task_id, service_epoch=c.store.service_epoch)
        snapshot = await c.cancel(ALICE, handle, s["namespace_id"] + ":cancel-1")
        assert snapshot["phase"] == "cancelling"
    asyncio.run(run())


def test_a_plan_only_gripper_motion_succeeds_not_executed_and_releases(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["gripper"])
        task_id, motion = await running(c, s, "gripper", dict(GRIP, plan_only=True), fake)
        assert motion["record"]["phase"] == "SUCCEEDED"
        await c.reconcile()
        task = view(c, task_id)
        assert task["result"] == dict(kind="gripper", executed=False, measured=None)
        assert (task["phase"], task["stop_status"]) == ("succeeded", "not_executed")
        assert not latched(c, "gripper") and c.store.resource_status("r1", "gripper")["task_id"] is None
    asyncio.run(run())


def test_an_aborted_motion_fails_and_latches_the_domain(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        fake.abort(goal(c, task_id))
        await c.reconcile()
        assert view(c, task_id)["phase"] == "failed" and latched(c, "arm") and latched(c, "gripper")
        clock.advance_ns(20 * MS)
        await c.reconcile()
        task = view(c, task_id)
        assert task["stop_status"] == "confirmed" and task["evidence"]["evidence"]["kind"] == "arm"
    asyncio.run(run())


def test_an_unproven_result_faults_only_its_task(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        grip_task, _ = await running(c, s, "gripper", GRIP, fake)
        fake.complete(goal(c, arm_task), offset=0.0)
        fake.motions[goal(c, arm_task)]["record"]["measured"]["tolerance_rad"] = 0.5    # above arrival_tolerance
        fake.complete(goal(c, grip_task))
        await c.reconcile()
        assert view(c, arm_task)["phase"] == "failed"
        assert view(c, arm_task)["error"]["code"] == "BACKEND_RESULT_UNPROVEN"
        assert view(c, grip_task)["phase"] == "succeeded" and view(c, grip_task)["result"]["kind"] == "gripper"
    asyncio.run(run())


def test_a_scope_stop_revokes_the_backend_domain_and_proves_each_task(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, arm_motion = await running(c, s, "arm", NAMED, fake)
        grip_task, _ = await running(c, s, "gripper", GRIP, fake)
        stop = c.store.issue_namespace(ALICE.identity, "r1") + ":stop-1"
        snapshot = await c.stop(ALICE, "r1", scope={"resource": "gripper"}, stop_request_id=stop)
        assert set(snapshot["per_resource"]) == {"arm", "gripper"} and fake.latched
        assert arm_motion["record"]["reason"] == "revoked"
        revokes = [p for op, p in fake.calls if op == "revoke"]
        assert len({p["operation_id"] for p in revokes[-2:]}) == 1, "one backend revoke serves the domain"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        for task_id, kind in ((arm_task, "arm"), (grip_task, "gripper")):
            task = view(c, task_id)
            assert (task["phase"], task["stop_status"]) == ("cancelled", "confirmed")
            assert task["evidence"]["evidence"]["kind"] == kind
        stopped = c.sessions.resource("r1", "arm").control_epoch
        await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        assert not latched(c, "arm") and fake.epoch == stopped + 1 and not fake.latched
    asyncio.run(run())


def test_health_lapse_at_the_arm_latches_and_the_gateway_follows(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        pulses = [p for op, p in fake.calls if op == "health"]
        assert pulses and all(int(p["valid_until_ns"]) - int(p["issued_at_ns"]) == EXECUTION["health_ttl_ns"]
                              for p in pulses)
        clock.advance_ns(400 * MS)                                    # no supervisor cycle: health lapses
        await c.reconcile()
        assert motion["record"]["reason"] == "health_expired" and fake.latched
        assert view(c, task_id)["phase"] in ("cancelled", "failed", "timed_out") and latched(c, "arm")
    asyncio.run(run())


def test_supervision_keeps_health_and_a_failed_pulse_latches_the_domain(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        before = sum(op == "health" for op, _ in fake.calls)
        clock.advance_ns(200 * MS)
        await c.supervise()
        assert sum(op == "health" for op, _ in fake.calls) == before + 1
        fake.binding["boot_id"] = "another-boot"                      # the arm no longer answers to this binding
        clock.advance_ns(200 * MS)
        await c.supervise()
        assert latched(c, "arm") and latched(c, "gripper")
    asyncio.run(run())


def test_arm_motions_refused_without_the_profile_execution_policy(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock, execution=None)
        s = session(c)
        with pytest.raises(SdkError) as error:
            await c.submit_motion(ALICE, "r1", session_id=s["session_id"], control_epoch=1,
                                  request_id=dict(namespace_id=s["namespace_id"], sequence=1),
                                  definition_version=c.definitions_v2["r1"]["definition_version"],
                                  resource="arm", motion=NAMED)
        assert code(error) == "EXECUTION_POLICY_MISSING"
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", 1, "startup")
        assert code(error) == "EXECUTION_POLICY_MISSING"
        assert not [op for op, _ in fake.calls if op in ("dispatch", "rearm", "health")]
    asyncio.run(run())


def test_a_retry_of_an_accepted_arm_motion_returns_it_and_another_motion_conflicts(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        first = await submit(c, s, "arm", NAMED, sequence=7)
        await c.drain()
        assert await submit(c, s, "arm", NAMED, sequence=7) == first
        with pytest.raises(SdkError) as error:
            await submit(c, s, "arm", dict(NAMED, name="ready"), sequence=7)
        assert code(error) == "REQUEST_CONFLICT"
        assert len(fake.motions) == 1
    asyncio.run(run())


def test_a_motion_in_an_unmapped_frame_or_expired_is_refused_before_acceptance(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        pose = dict(kind="arm_pose", position=[0.3, 0.0, 0.4], orientation=None, frame="map", plan_only=False,
                    budget_ns=5_000 * MS, valid_until=None)
        with pytest.raises(SdkError) as error:
            await submit(c, s, "arm", pose)
        assert code(error) == "UNSUPPORTED_FRAME"
        old = dict(value_ns=clock.monotonic_ns(), clock_domain="test-boot", uncertainty_ns=0)
        with pytest.raises(SdkError) as error:
            await submit(c, s, "arm", dict(NAMED, valid_until=old))
        assert code(error) == "REQUEST_EXPIRED"
        assert c.store.resource_status("r1", "arm")["task_id"] is None and not fake.motions
    asyncio.run(run())


def test_a_lost_dispatch_reply_faults_the_task_and_latches(store, clock):
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        fake.lose_reply.add("dispatch")
        reply = await submit(c, s, "arm", NAMED)
        await c.drain()
        task_id = reply["value"]["task_id"]
        assert view(c, task_id)["phase"] == "failed" and latched(c, "arm")
        assert fake.motions[goal(c, task_id)]["record"]["phase"] != "ACTIVE", "the domain revoke stopped it"
    asyncio.run(run())


def test_recover_reconciles_arm_tasks_without_resending(tmp_path, clock):
    from robot_gateway.execution.store import TaskStore

    def open_store():
        return TaskStore(tmp_path / "tasks.sqlite", clock=clock, namespace_ttl_ns=2_000_000_000,
                         history_ttl_ns=4_000_000_000, max_tasks=100)

    async def run():
        with open_store() as store:
            c, rpc, fake = await arm_robot(store, clock)
            s = await claimed(c, ["arm"])
            task_id, motion = await running(c, s, "arm", NAMED, fake)
            dispatches = sum(op == "dispatch" for op, _ in fake.calls)
            await c.recover()
            assert sum(op == "dispatch" for op, _ in fake.calls) == dispatches, "never resent"
            assert view(c, task_id)["phase"] == "failed" and latched(c, "arm") and fake.latched
            assert motion["record"]["phase"] == "CANCELED"
    asyncio.run(run())


def test_v2_state_carries_the_arm_part(store, clock):
    async def run():
        from robot_gateway.authz import Principal, StaticTokenVerifier
        from robot_gateway.execution.rpc import ExecutionRpc
        from .test_task_v2 import call
        from .test_task_v2 import vector
        c, rpc, fake = await arm_robot(store, clock)
        gateway = ExecutionRpc(c, StaticTokenVerifier({"good": Principal("alice")}))
        base = {k: v for k, v in vector("state_base_only").items() if k != "arm"}

        async def base_state(robot):          # this harness's Nav gate has no state source; the base part is a vector
            return copy.deepcopy(base)
        gateway._base_state = base_state
        state = await call(gateway, "robot-exec/2", "read_state", {})
        assert state["status"] == "ok", state
        arm = state["value"]["arm"]
        assert arm["joints"]["names"] == ["j1", "j2", "j3", "j4"] and arm["tool_pose"]["frame"] == "arm_base"
        assert arm["gripper"]["state"] == "idle" and arm["valid"] is True
    asyncio.run(run())


# ---- final review fixes (2026-12-07) ---------------------------------------------------------------------------

def revokes(fake):
    """Distinct backend revokes (a domain's second member replays the first's operation id)."""
    return len({p["operation_id"] for op, p in fake.calls if op == "revoke"})


def test_an_arm_that_is_briefly_not_ready_is_stopped_and_stays_bound(store, clock):
    """Review I1: a describe with ready=false (or a lost describe reply) fails that health pulse and latches the
    domain, and the latch's revoke still reaches the reachable backend; the provider is not invalidated, so the
    domain can be proven and rearmed once the arm is ready again."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        fake.ready = False
        clock.advance_ns(110 * MS)                                        # health due (TTL/3)
        before = revokes(fake)
        await c.supervise()
        provider = c.providers[("r1", "arm")]
        assert not provider.invalid and latched(c, "arm") and latched(c, "gripper")
        await c.supervise()                                               # the queued revoke goes out
        assert revokes(fake) == before + 1, "the latch's revoke reached the arm"
        assert motion["record"]["phase"] == "CANCELED" and motion["record"]["reason"] == "revoked"
        fake.ready = True
        c.require_available("r1")
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert view(c, task_id)["stop_status"] == "confirmed"
        await c.rearm(ALICE, "r1", "arm", c.sessions.resource("r1", "arm").control_epoch, "ready again")
        assert not latched(c, "arm") and not fake.latched
    asyncio.run(run())


def test_an_explicit_stop_reaches_an_arm_whose_describe_fails(store, clock):
    """Review I1: a stop never depends on describe; when describe is lost, the revoke goes out at the gateway's
    epoch (arm-exec/2 honours any epoch not above its own)."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        fake.lose_reply.add("describe")
        before = revokes(fake)
        stop = c.store.issue_namespace(ALICE.identity, "r1") + ":stop-1"
        await c.stop(ALICE, "r1", scope={"robot": True}, stop_request_id=stop)
        assert revokes(fake) == before + 1
        assert motion["record"]["phase"] == "CANCELED" and fake.latched
        assert not c.providers[("r1", "arm")].invalid
    asyncio.run(run())


def test_concurrent_health_pulses_never_reorder(store, clock):
    """Review I3: health pulses from a dispatch worker and from supervise() in flight together reach the backend
    in sequence order; neither is refused and nothing latches."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        key = ("r1", "arm")
        provider = c.providers[key]
        real, first = provider.rpc, {"describe": True}

        class SlowFirstDescribe:
            async def call(self, op, params):
                if op == "describe" and first["describe"]:
                    first["describe"] = False
                    await asyncio.sleep(0.02)
                value = await real.call(op, params)
                if op == "health":
                    await asyncio.sleep(0.03)
                return value
        provider.rpc = SlowFirstDescribe()
        clock.advance_ns(110 * MS)
        a = asyncio.create_task(c._arm_health(key))
        await asyncio.sleep(0)
        clock.advance_ns(1 * MS)
        b = asyncio.create_task(c._arm_health(key))
        results = await asyncio.gather(a, b, return_exceptions=True)
        assert not [r for r in results if isinstance(r, BaseException)], results
        assert not latched(c, "arm") and not fake.latched
        sent = [int(p["sequence"]) for op, p in fake.calls if op == "health"]
        assert sent == sorted(sent) and len(set(sent)) == len(sent)
    asyncio.run(run())


def test_a_finished_arm_motion_waits_for_its_sibling_before_the_domain_proof(store, clock):
    """Review I2: the stop proof of a finished motion revokes the whole stop domain, so it waits while the
    sibling's motion is still running instead of cancelling it; one revoke then proves both."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, arm_motion = await running(c, s, "arm", NAMED, fake)
        grip_task, grip_motion = await running(c, s, "gripper", GRIP, fake)
        fake.complete(goal(c, arm_task))
        before = revokes(fake)
        await c.reconcile()
        assert view(c, arm_task)["phase"] == "succeeded" and view(c, arm_task)["stop_status"] == "stopping"
        assert grip_motion["record"]["phase"] == "ACTIVE", "the gripper keeps moving"
        assert revokes(fake) == before and not latched(c, "gripper")
        clock.advance_ns(40 * MS)
        await c.supervise()
        await c.reconcile()
        assert grip_motion["record"]["phase"] == "ACTIVE" and revokes(fake) == before
        fake.complete(goal(c, grip_task))
        await c.reconcile()
        assert view(c, grip_task)["phase"] == "succeeded"
        assert revokes(fake) == before + 1, "one domain revoke proves both"
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert view(c, arm_task)["stop_status"] == "confirmed" and view(c, grip_task)["stop_status"] == "confirmed"
    asyncio.run(run())


def test_a_dispatch_carries_fresh_health(store, clock):
    """Dispatch pulses health first when it is due: the motion starts with a full health TTL ahead at the backend."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        for resource in ("arm", "gripper"):
            c._last_health.pop(("r1", resource), None)   # as after a gateway restart: no pulse of its own yet
        sent = len(fake.calls)
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        ops = [op for op, _ in fake.calls[sent:]]
        assert "health" in ops and ops.index("health") < ops.index("dispatch"), ops
    asyncio.run(run())


def test_an_unknown_retire_outcome_revokes_the_domain(store, clock):
    """A retire whose reply is lost may or may not have stopped the motion: the domain is revoked at once."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        handle = dict(robot_id="r1", task_id=task_id, service_epoch=c.store.service_epoch)
        fake.lose_reply.add("retire")
        await c.cancel(ALICE, handle, s["namespace_id"] + ":cancel-lost")
        assert latched(c, "arm") and latched(c, "gripper")
        await c.supervise()
        assert fake.latched and motion["record"]["phase"] == "CANCELED"
    asyncio.run(run())


def test_a_joint_sample_lost_in_transport_makes_the_next_domain_proof_revoke_again(store, clock):
    """EPYC loopback follow-up (dora-moveit aaa8af1 ARM_EXEC.md): a joint sample dropped in transport inside the
    domain's stop window is a SEQ_GAP for that revoke. The next proof revokes again and the domain rearms once the new
    window fills; before, every later proof replayed the same revoke and met the same gap until the backend's 30 s
    history dropped it."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock)
        stop = c.store.issue_namespace(ALICE.identity, "r1") + ":stop-1"
        await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=stop)
        clock.advance_ns(5 * MS)
        fake.drop_joint_sample()
        clock.advance_ns(20 * MS)
        stopped, before = c.sessions.resource("r1", "arm").control_epoch, revokes(fake)
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        assert code(error) == "BACKEND_UNCONFIRMED" and revokes(fake) == before
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        assert code(error) == "STOP_PENDING" and revokes(fake) == before + 1     # a new fence, a fresh window
        clock.advance_ns(20 * MS)
        await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        assert not latched(c, "arm") and not latched(c, "gripper") and fake.epoch == stopped + 1
    asyncio.run(run())


def test_a_base_robots_lone_arm_rearms_through_its_stop_domain(store, clock):
    """Scoped review (Minor 1, ruled): the one change F2 makes to a profile with a base. A base robot's arm without a
    gripper rearms like the arm-only lone arm: refused without its stop_evidence policy before any provider I/O, and
    with a health pulse before the backend rearm. Before, it took the single-resource path (a refusal after the
    revoke and evidence I/O, and REFUSED HEALTH once health had lapsed). The base's own rearm is unchanged."""
    async def run():
        c, rpc, fake = await arm_robot(store, clock, gripper=False)
        assert c.sessions.domain("r1", "arm") == ("arm",)
        stop = c.store.issue_namespace(ALICE.identity, "r1") + ":stop-1"
        await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=stop)
        clock.advance_ns(20 * MS)
        await c.reconcile()
        stopped = c.sessions.resource("r1", "arm").control_epoch
        policy, before = c.sessions.evidence_policies["r1"], len(fake.calls)
        c.sessions.evidence_policies["r1"] = None
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        assert code(error) == "EVIDENCE_POLICY_MISSING" and len(fake.calls) == before
        c.sessions.evidence_policies["r1"] = policy
        clock.advance_ns(400 * MS)                                   # no supervisor cycle: health has lapsed
        await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        ops = [op for op, _ in fake.calls[before:]]
        assert ops.index("health") < ops.index("rearm"), ops
        assert not latched(c, "arm") and fake.epoch == stopped + 1 and not fake.latched
    asyncio.run(run())
