"""The settle stop (dora-moveit 442ff01, ARM_EXEC.md note 8) through the coordinator: once no motion of its stop domain
is ACTIVE, the retire of an executed motion that has ended stops the arm, and the evidence after that fence proves the
stop with no revoke, latch, rearm or new control_epoch. Until that evidence is in, the gateway settles one motion of
the domain at a time and dispatches nothing to the domain (RFC D5): while the stop is issued the gate drops commands,
and a motion ACTIVE meanwhile makes the evidence MOTION_ACTIVE.

Simulated throughout: the authority synthesizes its samples; nothing here is hardware evidence."""
import asyncio
import itertools

from .fake_arm_exec import MS
from .test_arm_provider import EXECUTION, GRIP, NAMED, STOP_EVIDENCE
from .test_arm_tasks import arm_robot, goal, latched, revokes, running, submit, view
from .test_controller_slot import ALICE, claimed

BEATS = itertools.count(1)

# How long a retire's evidence may stay STOP_PENDING before the domain is revoked: the arm's rearm provider budget
# plus its evidence window (310 ms with the test profile).
BOUND = EXECUTION["rearm_budgets_ns"]["provider"] + STOP_EVIDENCE["window_ns"]


async def settle_robot(store, clock, *, settle_stop=True):
    """The arm robot of test_arm_tasks with an arm_command that has the settle stop, and a record of every revoke the
    gateway queues."""
    c, rpc, fake = await arm_robot(store, clock)
    fake.settle_stop = settle_stop
    queued, queue = [], c.sessions.queue_revoke

    def record(target, reason):
        queued.append((target.resource, reason))
        queue(target, reason)
    c.sessions.queue_revoke = record
    return c, fake, queued


def calls(fake, op):
    return [p for o, p in fake.calls if o == op]


def epochs(c):
    return {r: c.sessions.resource("r1", r).control_epoch for r in ("arm", "gripper")}


async def step(c, clock, s, ns=20 * MS):
    """Time passes: the client's session keeper and the supervisor keep the session, health and leases alive, then
    reconciliation runs and the workers it starts end."""
    clock.advance_ns(ns)
    c.sessions.heartbeat(ALICE, s["session_id"], next(BEATS))
    await c.supervise()
    await c.reconcile()
    await c.drain()


def test_a_success_is_settled_by_its_retire_with_no_revoke(store, clock):
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        before, revoked, rearmed = epochs(c), revokes(fake), len(calls(fake, "rearm"))
        fake.complete(goal(c, task_id))
        await c.reconcile()
        task = view(c, task_id)
        assert (task["phase"], task["stop_status"]) == ("succeeded", "stopping"), "the stop window is still filling"
        assert [p["task_id"] for p in calls(fake, "retire")] == [task_id]
        assert fake.fences[fake.fence_seq]["stop"], "the retire of the ended motion sent the settle stop"
        await step(c, clock, s)
        task = view(c, task_id)
        assert task["stop_status"] == "confirmed" and task["evidence"]["evidence"]["kind"] == "arm"
        assert queued == [] and revokes(fake) == revoked and len(calls(fake, "rearm")) == rearmed
        assert epochs(c) == before and not latched(c, "arm") and not latched(c, "gripper") and not fake.latched
        assert c.store.resource_status("r1", "arm")["task_id"] is None, "released: the next motion needs no rearm"
        again, _ = await running(c, s, "arm", dict(NAMED, name="ready"), fake)
        assert view(c, again)["phase"] == "running"
    asyncio.run(run())


def test_a_sibling_motion_is_held_while_a_settle_stop_is_pending(store, clock):
    """Note 8: a gripper motion dispatched while the arm's settle stop is issued would be dropped by the gate (ABORTED
    refused:stop_pending, a backend fault and a revoke). It is held, not refused, and goes once the evidence is in."""
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        fake.complete(goal(c, arm_task))
        await c.reconcile()                                     # retired: the settle stop is issued
        assert view(c, arm_task)["stop_status"] == "stopping"
        reply = await submit(c, s, "gripper", GRIP)
        assert reply["kind"] == "accepted", reply
        await c.drain()
        grip_task = reply["value"]["task_id"]
        assert view(c, grip_task)["phase"] == "accepted" and goal(c, grip_task) not in fake.motions, "held, not sent"
        await step(c, clock, s)                                    # the arm's evidence is in: the held motion goes
        assert view(c, arm_task)["stop_status"] == "confirmed"
        assert fake.motions[goal(c, grip_task)]["record"]["phase"] == "ACTIVE"
        assert view(c, grip_task)["phase"] == "running"
        assert queued == [] and not latched(c, "gripper")
    asyncio.run(run())


def test_an_ended_motion_is_retired_once_its_sibling_has_ended_and_one_at_a_time(store, clock):
    """Note 8: retire an ended motion once no motion of the domain is ACTIVE (a retire while the gripper moves stops
    nothing: NO_FENCE_STOP, then a revoke), and settle one motion of the domain at a time (the adapter holds one stop
    at a time: a second settle stop sent before the first confirmed can leave the first issued)."""
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        grip_task, grip = await running(c, s, "gripper", GRIP, fake)
        revoked = revokes(fake)
        fake.complete(goal(c, arm_task))
        await c.reconcile()
        assert view(c, arm_task)["phase"] == "succeeded" and grip["record"]["phase"] == "ACTIVE"
        assert calls(fake, "retire") == [], "no retire while a domain motion is ACTIVE: it could not stop the arm"
        await step(c, clock, s, 40 * MS)
        assert calls(fake, "retire") == [] and grip["record"]["phase"] == "ACTIVE"
        fake.complete(goal(c, grip_task))
        await c.reconcile()
        assert len(calls(fake, "retire")) == 1, "both ended: one settles, the other waits for its evidence"
        for _ in range(4):
            pending = [t for t in (arm_task, grip_task)
                       if view(c, t)["stop_status"] == "stopping" and c.store.task_fence_ns(t) is not None]
            assert len(pending) <= 1, "one settle stop in flight at a time"
            await step(c, clock, s)
        assert {view(c, t)["stop_status"] for t in (arm_task, grip_task)} == {"confirmed"}
        assert sorted(p["task_id"] for p in calls(fake, "retire")) == sorted([arm_task, grip_task]), "each once"
        assert queued == [] and revokes(fake) == revoked and not latched(c, "arm") and not latched(c, "gripper")
    asyncio.run(run())


def test_a_settle_stop_still_pending_past_the_bound_revokes_the_domain(store, clock):
    """Note 8: a settle fence's evidence can stay STOP_PENDING (its stop report fell out of the kept history, or a newer
    stop left it issued); not positive within the gateway's own bound, the domain is revoked and its proof settles
    the task."""
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        fake.complete(goal(c, task_id))
        fake.evidence_mode = "pending"
        await c.reconcile()
        fenced = c.store.task_fence_ns(task_id)
        while clock.monotonic_ns() + 50 * MS < fenced + BOUND:
            await step(c, clock, s, 50 * MS)
        assert queued == [] and view(c, task_id)["stop_status"] == "stopping", "within the bound: still waiting"
        await step(c, clock, s, fenced + BOUND - clock.monotonic_ns())
        assert queued[:1] == [("arm", "stop_evidence_unknown")] and latched(c, "arm") and latched(c, "gripper")
        fake.evidence_mode = "ok"
        await step(c, clock, s)
        task = view(c, task_id)
        assert (task["phase"], task["stop_status"]) == ("succeeded", "confirmed"), "the domain proof settles it"
    asyncio.run(run())


def test_a_held_motion_past_its_deadline_times_out_not_executed_without_a_latch(store, clock):
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        fake.complete(goal(c, arm_task))
        fake.evidence_mode = "pending"                          # the arm's settle stays pending for now
        await c.reconcile()
        reply = await submit(c, s, "gripper", dict(GRIP, budget_ns=60 * MS))
        await c.drain()
        grip_task = reply["value"]["task_id"]
        await step(c, clock, s, 40 * MS)
        assert view(c, grip_task)["phase"] == "accepted", "held"
        await step(c, clock, s, 40 * MS)
        task = view(c, grip_task)
        assert (task["phase"], task["stop_status"]) == ("timed_out", "not_executed")
        assert task["error"]["code"] == "EXECUTION_EXPIRED" and task["evidence"]["kind"] == "not_executed"
        assert goal(c, grip_task) not in fake.motions, "never sent"
        assert queued == [] and not latched(c, "gripper") and c.store.resource_status("r1", "gripper")["task_id"] is None
    asyncio.run(run())


def test_a_held_motion_fails_not_executed_when_its_domain_latches(store, clock):
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        fake.complete(goal(c, arm_task))
        fake.evidence_mode = "pending"
        await c.reconcile()
        reply = await submit(c, s, "gripper", GRIP)
        await c.drain()
        grip_task = reply["value"]["task_id"]
        fenced = c.store.task_fence_ns(arm_task)
        while clock.monotonic_ns() < fenced + BOUND:            # the arm's settle passes its bound: a domain revoke
            await step(c, clock, s, 50 * MS)
        task = view(c, grip_task)
        assert latched(c, "gripper") and (task["phase"], task["stop_status"]) == ("failed", "not_executed")
        assert task["error"]["code"] == "GATE_LATCHED" and goal(c, grip_task) not in fake.motions
        assert [reason for _, reason in queued] == ["stop_evidence_unknown"], "the held motion adds no revoke"
    asyncio.run(run())


def test_a_refused_dispatch_is_not_executed_and_never_retired(store, clock):
    """E7d: a definite refusal (the arm refused before its driver; the motion id is not recorded) moved nothing, so
    there is no motion to retire; the domain still latches on it, as before."""
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm"])
        fake.refuse_dispatch = "LATCHED"
        reply = await submit(c, s, "arm", NAMED)
        await c.drain()
        task_id = reply["value"]["task_id"]
        task = view(c, task_id)
        assert (task["phase"], task["error"]["code"]) == ("failed", "GATE_LATCHED") and latched(c, "arm")
        assert task["stop_status"] == "not_executed" and task["evidence"]["kind"] == "not_executed"
        fake.refuse_dispatch = None
        await step(c, clock, s)
        await step(c, clock, s)
        assert calls(fake, "retire") == [], "nothing to retire"
        assert view(c, task_id)["stop_status"] == "not_executed"
    asyncio.run(run())


def test_without_the_settle_stop_a_motion_held_meanwhile_runs_once_the_retire_stops_nothing(store, clock):
    """An arm_command without the settle stop (before 442ff01; the wire cannot tell them apart) answers the retire of
    an ended motion NO_FENCE_STOP. That settlement ends in a domain revoke once the sibling's task has ended, so it
    holds nothing back: a gripper motion accepted while the arm settled runs, and one revoke proves both."""
    async def run():
        c, fake, queued = await settle_robot(store, clock, settle_stop=False)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        provider = c._provider(("r1", "arm"))
        retire, accepted = provider.retire, []

        async def a_gripper_motion_first(record):           # accepted (and held) while the arm's settlement runs
            reply = await submit(c, s, "gripper", GRIP)
            await c.drain()
            accepted.append(reply["value"]["task_id"])
            return await retire(record)
        provider.retire = a_gripper_motion_first
        revoked = revokes(fake)
        fake.complete(goal(c, arm_task))
        await c.reconcile()
        provider.retire = retire
        await c.drain()
        grip_task = accepted[0]
        assert goal(c, grip_task) in fake.motions and view(c, grip_task)["phase"] == "running"
        assert view(c, arm_task)["stop_status"] == "stopping" and not latched(c, "arm"), "the arm waits for it"
        fake.complete(goal(c, grip_task))
        await step(c, clock, s)
        await step(c, clock, s)
        assert {view(c, t)["stop_status"] for t in (arm_task, grip_task)} == {"confirmed"}
        # Whichever task settles first queues the domain revoke (retire_without_stop); one revoke proves both.
        assert revokes(fake) == revoked + 1 and "retire_without_stop" in {reason for _, reason in queued}
    asyncio.run(run())


def test_a_held_motion_whose_ended_worker_is_still_listed_is_started_later(store, clock):
    """A worker that held its task stays listed until its done-callback runs, one loop iteration later; a reconcile
    pass in that iteration keeps the task held instead of dropping it (it would stay accepted, never sent, holding
    its reservation: review I1)."""
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        fake.complete(goal(c, arm_task))
        fake.evidence_mode = "pending"
        await c.reconcile()
        reply = await submit(c, s, "gripper", GRIP)
        await c.drain()
        grip_task = reply["value"]["task_id"]
        assert grip_task in c._held
        ended = asyncio.get_running_loop().create_future()
        ended.set_result(None)
        c._workers[grip_task] = ended                       # returned; its done-callback has not popped it yet
        await c._start_held()
        del c._workers[grip_task]
        fake.evidence_mode = "ok"
        await step(c, clock, s)
        assert view(c, arm_task)["stop_status"] == "confirmed"
        assert view(c, grip_task)["phase"] == "running" and goal(c, grip_task) in fake.motions
        assert queued == []
    asyncio.run(run())


def test_positive_evidence_the_gateway_rejects_revokes_the_domain_past_the_bound(store, clock):
    """Note 8: revoke whenever the evidence is not positive within the gateway's own bound. Evidence the arm calls
    positive but the gateway's own checks reject (here the joints moved more than stillness_rad over the window) is
    not positive: past the bound the domain is revoked (review I2), instead of the task settling forever while it
    holds back its domain's dispatches."""
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        fake.joint_range = {j: 0.05 for j in fake.joint_range}     # stillness_rad is 0.01
        fake.complete(goal(c, task_id))
        await c.reconcile()
        fenced = c.store.task_fence_ns(task_id)
        while clock.monotonic_ns() + 50 * MS < fenced + BOUND:
            await step(c, clock, s, 50 * MS)
        assert queued == [] and view(c, task_id)["stop_status"] == "stopping", "within the bound: still waiting"
        await step(c, clock, s, fenced + BOUND - clock.monotonic_ns())
        assert queued[:1] == [("arm", "stop_evidence_unknown")] and latched(c, "arm") and latched(c, "gripper")
    asyncio.run(run())


def test_motion_active_at_a_settle_with_a_held_sibling_revokes_at_once(store, clock):
    """MOTION_ACTIVE: a motion this gateway did not dispatch is ACTIVE in the domain. A held sibling was never sent, so
    it is not the mover, and it waits for this very settle: the domain is revoked at once (review M3), not after the
    held motion's deadline."""
    async def run():
        c, fake, queued = await settle_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        arm_task, _ = await running(c, s, "arm", NAMED, fake)
        fake.complete(goal(c, arm_task))
        fake.evidence_mode = "pending"
        await c.reconcile()
        reply = await submit(c, s, "gripper", dict(GRIP, budget_ns=2_000 * MS))
        await c.drain()
        grip_task = reply["value"]["task_id"]
        mine = fake.motions[goal(c, arm_task)]
        fake.motions["foreign"] = dict(mine, params={}, record=dict(mine["record"], phase="ACTIVE", motion_id="foreign"))
        fake.evidence_mode = "ok"
        await step(c, clock, s)
        assert queued[:1] == [("arm", "stop_evidence_unknown")] and latched(c, "arm") and latched(c, "gripper")
        await step(c, clock, s)
        task = view(c, grip_task)
        assert (task["phase"], task["stop_status"]) == ("failed", "not_executed") and goal(c, grip_task) not in fake.motions
    asyncio.run(run())
