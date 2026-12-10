"""P12c contract (frozen 2026-12-08, epyc-agy #19/#24): the gateway side of the MCP robot-exec/2 consumer.

M4: an arm-exec/2 ABORTED record's reason reaches TaskSnapshotV2.error. M5: the arm binding is readable with
``read``. M6 (Q4 values: session 3 s, heartbeat 1 s, lease 1 s, renewal 250 ms): a silent session ends its running
arm task and latches the domain within session_timeout + lease_ttl, also when the revoke is lost. Q3: a stop taken at
the arm itself, then the SDK stop. Simulated throughout; nothing here is hardware evidence."""
import asyncio

import pytest
from open_robot_sdk.errors import SdkError

from .fake_arm_exec import MS
from .test_arm_only import ALICE, ARM_SETTINGS, OPERATOR, all_grants, arm_only_robot, stop_id
from .test_arm_provider import EXECUTION, NAMED
from .test_arm_tasks import goal, latched, running, view
from .test_controller_slot import claimed
from robot_gateway.policy import Grant

S = 1_000 * MS
Q4_SETTINGS = dict(ARM_SETTINGS, session_timeout_ns=3 * S, heartbeat_interval_ns=1 * S)
Q4_EXECUTION = dict(EXECUTION, health_ttl_ns=3 * S, lease_ttl_ns=1 * S, renewal_period_ns=250 * MS)


@pytest.mark.parametrize("reason", ["workspace", "ik_limits", "execution_failed"])
def test_an_aborted_arm_motion_reports_the_backend_reason_as_its_error(store, clock, reason):
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        fake.abort(goal(c, task_id), reason)
        await c.reconcile()
        task = view(c, task_id)
        assert task["phase"] == "failed" and latched(c, "arm") and latched(c, "gripper")
        error = task["error"]
        assert (error["code"], error["detail"], error["task_id"], error["submission"]) == \
            ("BACKEND_ABORTED", reason, task_id, "accepted")
        clock.advance_ns(20 * MS)
        await c.reconcile()
        task = view(c, task_id)
        assert task["stop_status"] == "confirmed" and task["error"] == error       # settlement keeps the error
    asyncio.run(run())


def test_a_succeeded_arm_task_carries_no_error(store, clock):
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        fake.complete(goal(c, task_id))
        await c.reconcile()
        clock.advance_ns(20 * MS)
        await c.reconcile()
        task = view(c, task_id)
        assert (task["phase"], task["stop_status"], task["error"]) == ("succeeded", "confirmed", None)
    asyncio.run(run())


def retires(fake, task_id):
    return [p for op, p in fake.calls if op == "retire" and p["task_id"] == task_id]


async def retired_pending(c, fake):
    """A running arm task cancelled: its first settle pass retires it (a fence that stopped the motion, so it has a
    stop window to read) and saves the fence, and the window is still pending. In this fake a motion that ends by
    itself retires with NO_FENCE_STOP (the domain is revoked, Task 8), so the cancel stands in for C3's executed
    success, whose retire fence the real arm_command answers with a window."""
    s = await claimed(c, ["arm"])
    task_id, _ = await running(c, s, "arm", NAMED, fake)
    await c.cancel(ALICE, view(c, task_id)["handle"], "c1")
    assert (view(c, task_id)["phase"], view(c, task_id)["stop_status"]) == ("cancelling", "stopping")
    assert len(retires(fake, task_id)) == 1 and not latched(c, "arm")
    return task_id


def test_c3_41_a_later_settle_pass_reuses_the_retire_it_holds(store, clock):
    """C3 #41 (epyc-arm): after the first settle pass retired the task and saved its fence, arm_command evicts that
    retire from its bounded journal, revoked_by set, so a duplicate retire is FENCE_SUPERSEDED. The next pass reuses
    the retire and fence it holds instead of sending it again, which latched retirement_unknown after every
    executed success."""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        task_id = await retired_pending(c, fake)
        fake.evict_retire(task_id)
        clock.advance_ns(20 * MS)
        await c.reconcile()
        task = view(c, task_id)
        assert (task["phase"], task["stop_status"], task["error"]) == ("cancelled", "confirmed", None)
        assert not latched(c, "arm") and not latched(c, "gripper")
        assert len(retires(fake, task_id)) == 1                     # never sent again
    asyncio.run(run())


def test_c3_41_without_the_held_retire_the_task_retires_again_and_fails_closed(store, clock):
    """The reuse needs both the saved fence and the provider's acknowledgement of it (its evidence reads cite that
    fence). A provider that lost it (a gateway restart in the same boot) retires again, and a FENCE_SUPERSEDED
    answer still latches retirement_unknown: no settlement proceeds on a retire it cannot show. Green before the fix
    too: it guards the fail-closed side, it does not reproduce #41."""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        task_id = await retired_pending(c, fake)
        c._provider(("r1", "arm"))._retired.pop(task_id)
        fake.evict_retire(task_id)
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert len(retires(fake, task_id)) == 2
        # Latched for the operator; the domain's scope proof, not the retire, then settles the task (as in Q3).
        assert latched(c, "arm") and latched(c, "gripper")
        assert c.store.resource_status("r1", "arm")["reason"] == "retirement_unknown"
    asyncio.run(run())


def test_c3_41_without_a_saved_fence_the_held_retire_is_sent_again(store, clock):
    """The other half of the reuse condition: a provider holding the acknowledgement while the store has no fence
    for the task (its save failed) retires again, and settles on that retire's saved fence. Green before the fix too:
    it guards the condition, it does not reproduce #41."""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        task_id = await retired_pending(c, fake)
        c.store._db.execute("DELETE FROM task_fences WHERE task_id=?", (task_id,))
        assert c.store.task_fence_ns(task_id) is None
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert len(retires(fake, task_id)) == 2 and c.store.task_fence_ns(task_id) is not None
        assert (view(c, task_id)["phase"], view(c, task_id)["stop_status"]) == ("cancelled", "confirmed")
        assert not latched(c, "arm")
    asyncio.run(run())


def test_a_client_cancelled_arm_task_carries_no_error(store, clock):
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm"])
        task_id, _ = await running(c, s, "arm", NAMED, fake)
        await c.cancel(ALICE, view(c, task_id)["handle"], "c1")
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert (view(c, task_id)["phase"], view(c, task_id)["error"]) == ("cancelled", None)
    asyncio.run(run())


@pytest.mark.parametrize("end", ["release", "expiry"])
def test_the_latch_a_session_leaves_says_why(store, clock, end):
    """The latch a session's release or expiry leaves reads its reason (session_release, session_expired) in the
    binding's latch_reason, not "stop": the internal stop recorded with the release keeps the reason its revoke
    latched the domain with."""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm"])
        if end == "release":
            c.sessions.release(ALICE, s["session_id"])
        else:
            clock.advance_ns(10_000 * MS)
            c.sessions.expire(clock.monotonic_ns())
        reason = "session_release" if end == "release" else "session_expired"
        for resource in ("arm", "gripper"):
            bound = c.backend_binding(ALICE, "r1", resource)
            assert (bound["latched"], bound["latch_reason"]) == (True, reason)
    asyncio.run(run())


def test_the_arm_binding_is_readable_with_read_permission_only(store, clock):
    async def run():
        c, fake = await arm_only_robot(store, clock, grants=all_grants() + [
            Grant("reader", "r1", verb_allow=("execution.read",)), Grant("nobody", "r1", verb_allow=("telemetry.read",))])
        from robot_gateway.authz import Principal
        from robot_gateway.execution.sessions import ExecutionAuthContext
        reader, nobody = ExecutionAuthContext(Principal("reader")), ExecutionAuthContext(Principal("nobody"))
        def bound(resource):
            return c.backend_binding(reader, "r1", resource)

        def control(resource):
            return {k: bound(resource)[k] for k in ("latched", "control_epoch", "latch_reason")}
        epoch = {r: c.sessions.resource("r1", r).control_epoch for r in ("arm", "gripper")}
        for resource in ("arm", "gripper"):                     # armed (the helper rearmed it): no latch reason
            assert bound(resource) == dict(resource=resource, backend_instance=fake.binding["backend_instance"],
                                           boot_id=fake.binding["boot_id"], latched=False,
                                           control_epoch=str(epoch[resource]), latch_reason=None)
        await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=stop_id(c, 1))
        for resource in ("arm", "gripper"):                     # #29: one read gives the rearm's expected_epoch
            assert control(resource) == dict(latched=True, control_epoch=str(epoch[resource]), latch_reason="stop")
        clock.advance_ns(20 * MS)
        await c.reconcile()
        await c.rearm(OPERATOR, "r1", "arm", epoch["arm"], "binding test")
        for resource in ("arm", "gripper"):
            assert control(resource) == dict(latched=False, control_epoch=str(epoch[resource] + 1), latch_reason=None)
        with pytest.raises(SdkError) as denied:
            c.backend_binding(nobody, "r1", "arm")
        assert denied.value.code == "PERMISSION_DENIED"
        with pytest.raises(SdkError) as unknown:
            c.backend_binding(reader, "r1", "base")
        assert unknown.value.code == "RESOURCE_UNAVAILABLE"
        c.providers[("r1", "arm")]._invalidate()
        with pytest.raises(SdkError) as stale:                      # a stale binding is never handed out
            c.backend_binding(reader, "r1", "arm")
        assert stale.value.code == "BACKEND_IDENTITY"
    asyncio.run(run())


async def _silent_session(store, clock, *, lose_revoke):
    c, fake = await arm_only_robot(store, clock, settings=Q4_SETTINGS, execution=Q4_EXECUTION)
    s = await claimed(c, ["arm"])                     # no heartbeat after this: the session expires at +3 s
    opened = clock.monotonic_ns()
    task_id, motion = await running(c, s, "arm", NAMED, fake)
    if lose_revoke:
        fake.drop_request.add("revoke")
    timeline = []
    while clock.monotonic_ns() - opened < 5 * S:
        clock.advance_ns(250 * MS)
        await c.supervise()
        await c.reconcile()
        timeline.append((clock.monotonic_ns() - opened, view(c, task_id)["phase"], motion["record"]["phase"],
                         latched(c, "arm")))
    return c, fake, task_id, motion, timeline


def _first(timeline, predicate):
    return next(t for t, *rest in timeline if predicate(*rest))


def _check_silent_session(c, fake, task_id, motion, timeline):
    # Renewal kept it running while the session lived; no lease ever reached past the session's expiry.
    assert all(phase == "running" and arm == "ACTIVE" and not gate for t, phase, arm, gate in timeline if t < 3 * S)
    leases = [int(p["valid_until_ns"]) for op, p in fake.calls if op == "renew"]
    assert leases and max(leases) <= int(next(iter(c.sessions._sessions.values())).value["expires_at_ns"])
    # Bound M6: the arm motion ends and the gateway latches the domain within session_timeout + lease_ttl. The lease
    # is capped at the session's expiry, so the arm stops at the expiry itself, revoke or not.
    assert _first(timeline, lambda phase, arm, gate: arm != "ACTIVE") <= 3 * S + 1 * S
    assert _first(timeline, lambda phase, arm, gate: gate) <= 3 * S + 1 * S
    assert (motion["record"]["phase"], motion["record"]["reason"]) == ("ABORTED", "lease_expired")
    task = view(c, task_id)
    assert task["phase"] == "failed" and (task["error"]["code"], task["error"]["detail"]) == \
        ("BACKEND_ABORTED", "lease_expired")


def test_a_silent_session_ends_its_running_arm_task_and_latches_within_session_timeout(store, clock):
    async def run():
        c, fake, task_id, motion, timeline = await _silent_session(store, clock, lose_revoke=False)
        _check_silent_session(c, fake, task_id, motion, timeline)
        assert fake.latched                                   # the revoke at expiry latched the arm too
    asyncio.run(run())


def test_with_the_revoke_lost_the_arm_lease_still_ends_the_task_within_timeout_plus_lease(store, clock):
    async def run():
        c, fake, task_id, motion, timeline = await _silent_session(store, clock, lose_revoke=True)
        _check_silent_session(c, fake, task_id, motion, timeline)
        assert not fake.latched and latched(c, "arm")         # no revoke arrived: the lease alone stopped the arm
    asyncio.run(run())


@pytest.mark.parametrize("arm_phase,task_phase", [("ABORTED", "failed"), ("CANCELED", "cancelled")])
def test_q3_an_arm_side_stop_ends_the_task_and_a_following_sdk_stop_is_harmless(store, clock, arm_phase, task_phase):
    """Q3: the gate key stops arm_command through its operator port first, then the proxy sends SDK stop(arm)."""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm", "gripper"])
        task_id, motion = await running(c, s, "arm", NAMED, fake)
        fake.operator_stop(arm_phase, "operator_stop")
        await c.supervise()
        await c.reconcile()
        task = view(c, task_id)
        assert task["phase"] == task_phase and latched(c, "arm") and latched(c, "gripper")
        if arm_phase == "ABORTED":
            assert (task["error"]["code"], task["error"]["detail"]) == ("BACKEND_ABORTED", "operator_stop")
        else:
            assert task["error"] is None
        # The gateway latches the domain (backend_fault) on the ended record; its retire then meets the arm's own
        # latch (FENCE_SUPERSEDED), so the recorded latch reason is retirement_unknown and the domain scope proof,
        # not the retire, settles the task.
        assert c.store.resource_status("r1", "arm")["reason"] == "retirement_unknown"
        # The follow-up SDK stop: accepted, idempotent on retry, and it changes no settled decision.
        sid = stop_id(c, 1)
        first = await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=sid)
        again = await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=sid)
        assert again["stop_request_id"] == first["stop_request_id"] == sid
        assert set(first["per_resource"]) == {"arm", "gripper"}
        assert view(c, task_id)["phase"] == task_phase
        clock.advance_ns(20 * MS)
        await c.reconcile()
        assert view(c, task_id)["stop_status"] == "confirmed"
        assert c.get_stop_v2(ALICE.identity, "r1", sid)["stop_request_id"] == sid
        # Rearm stays the operator's (stop-proof) decision; after it the domain runs again.
        epoch = c.sessions.resource("r1", "arm").control_epoch
        await c.rearm(OPERATOR, "r1", "arm", epoch, "checked")
        assert not latched(c, "arm") and not fake.latched
    asyncio.run(run())


def test_s2_an_unproven_arm_window_says_which_check_failed(store, clock):
    """S2: short, gapped and not-still windows are told apart (same code, RECOVERY_UNPROVEN; verdicts unchanged)."""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        provider = c.providers[("r1", "arm")]
        await c.stop(ALICE, "r1", scope={"robot": True}, stop_request_id=stop_id(c, 1))
        clock.advance_ns(20 * MS)
        evidence = await provider.read_evidence("arm")
        target = c.sessions.resource("r1", "arm")
        now = clock.monotonic_ns()
        policy = c.sessions.evidence_policy("r1")
        check = lambda e: c.sessions._validate_component_evidence(target, target.control_epoch, e, now)
        assert check(evidence)["kind"] == "arm"                              # the clean window proves
        cases = {
            "short": dict(evidence, window_start=dict(evidence["window_start"],
                                                      value_ns=evidence["window_end"]["value_ns"] - 1)),
            "gapped": dict(evidence, max_gap_ns=policy["max_gap_ns"] + 1),
            "not still": dict(evidence, joint_position_range_rad={
                k: policy["stillness_rad"] * 2 for k in evidence["joint_position_range_rad"]}),
        }
        for word, bad in cases.items():
            with pytest.raises(SdkError) as error:
                check(bad)
            assert error.value.code == "RECOVERY_UNPROVEN" and word in error.value.detail, (word, error.value.detail)
            assert all(other not in error.value.detail for other in cases if other != word), error.value.detail
    asyncio.run(run())


@pytest.mark.parametrize("refusal", ["dispatch", "planning"])
def test_s3_a_refused_plan_only_motion_latches_and_rearms_with_the_stop_proof(store, clock, refusal):
    """S3 kept fail-closed: a plan_only motion the arm refuses (at dispatch, or a planning failure that ends its
    record ABORTED) faults its task with the arm's reason and latches the domain; nothing moved, so the stop window
    proves and the stop-proof rearm succeeds (Q2: the proxy may then rearm)."""
    async def run():
        c, fake = await arm_only_robot(store, clock)
        s = await claimed(c, ["arm"])
        if refusal == "dispatch":
            fake.refuse_dispatch = "limits"                     # arm-exec/2 refuses the dispatch: REFUSED limits
        else:
            fake.plan_failure = "ik_limits"
        reply = await c.submit_motion(ALICE, "r1", session_id=s["session_id"], control_epoch=epoch_of(s),
                                      request_id=dict(namespace_id=s["namespace_id"], sequence=1),
                                      definition_version=c.definitions_v2["r1"]["definition_version"],
                                      resource="arm", motion=dict(NAMED, plan_only=True))
        assert reply["kind"] == "accepted"
        await c.drain()
        await c.reconcile()
        task = view(c, reply["value"]["task_id"])
        assert task["phase"] == "failed" and latched(c, "arm") and latched(c, "gripper")
        if refusal == "dispatch":                               # the arm's own refusal reason reaches the client
            assert task["error"]["submission"] == "accepted" and "limits" in task["error"]["detail"], task["error"]
        else:
            assert (task["error"]["code"], task["error"]["detail"]) == ("BACKEND_ABORTED", "ik_limits")
        fake.refuse_dispatch = None
        clock.advance_ns(20 * MS)
        await c.reconcile()
        stopped = c.sessions.resource("r1", "arm").control_epoch
        await c.rearm(OPERATOR, "r1", "arm", stopped, "plan refused, nothing moved")
        assert not latched(c, "arm") and c.sessions.resource("r1", "arm").control_epoch == stopped + 1
    asyncio.run(run())


def epoch_of(s, resource="arm"):
    return next(int(x["control_epoch"]) for x in s["claims"] if x["resource"] == resource)
