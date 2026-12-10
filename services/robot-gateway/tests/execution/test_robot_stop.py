"""Whole-robot stop (spec §3.3): one transaction, parallel revokes, per-resource outcomes, stop domains."""
import asyncio

import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError

from .test_controller_slot import ALICE, BOB, claimed, code, robot

RESOURCES = ("base", "arm", "gripper")
ROBOT = {"robot": True}


def stop_id(c, n):
    return c.store.issue_namespace(ALICE.identity, "r1") + f":stop-{n}"


def revisions(c):
    return {r: int(c.store.resource_status("r1", r)["stop_revision"]) for r in RESOURCES}


def latched(c, resource):
    """Latched in memory and durably."""
    return c.sessions.resource("r1", resource).latched and bool(c.store.resource_status("r1", resource)["latched"])


def epoch(c, resource):
    return c.sessions.resource("r1", resource).control_epoch


def statuses(snapshot):
    return {r: part["stop_status"] for r, part in snapshot["per_resource"].items()}


def test_weakest_orders_unknown_stopping_confirmed():
    from robot_gateway.execution.coordinator import weakest
    assert weakest(["confirmed", "stopping", "unknown"]) == "unknown"
    assert weakest(["confirmed", "stopping"]) == "stopping"
    assert weakest(["confirmed", "confirmed"]) == "confirmed"
    for bad in ([], ["not_executed"], ["confirmed", "done"]):
        with pytest.raises(ValueError):
            weakest(bad)


def test_robot_stop_latches_every_resource_in_one_transaction(store, clock, tmp_path):
    from robot_gateway.execution.store import TaskStore

    def durable(c):
        """Read past the store, which refuses service after a database error (fail-stop)."""
        rows = c.store._db.execute("SELECT resource,latched,stop_revision FROM resources WHERE robot_id='r1'").fetchall()
        return {row["resource"]: (row["latched"], row["stop_revision"]) for row in rows}

    async def run():
        c, rpc, arm = await robot(store, clock)
        await claimed(c, list(RESOURCES))
        before = durable(c)
        c.store._db.execute("CREATE TEMP TRIGGER refuse_gripper BEFORE UPDATE ON resources "
                            "WHEN NEW.resource='gripper' AND NEW.latched=1 BEGIN SELECT RAISE(ABORT,'injected'); END")
        failed = stop_id(c, 1)
        with pytest.raises(SdkError) as error:
            await c.stop(ALICE, "r1", scope=ROBOT, stop_request_id=failed)
        assert code(error) == "STORE_UNAVAILABLE"
        assert durable(c) == before, "no resource latched or advanced: the stop is one transaction"
        assert c.store._db.execute("SELECT COUNT(*) FROM stop_parts").fetchone()[0] == 0
        assert c.store._db.execute("SELECT COUNT(*) FROM stops WHERE stop_id=?", (failed,)).fetchone()[0] == 0
        assert all(c.sessions.resource("r1", r).latched for r in RESOURCES), "the local revokes still latch"

        with TaskStore(tmp_path / "second.sqlite", clock=clock, namespace_ttl_ns=2_000_000_000,
                       history_ttl_ns=4_000_000_000, max_tasks=100) as second:
            c, rpc, arm = await robot(second, clock)
            s = await claimed(c, list(RESOURCES))
            before = revisions(c)
            snapshot = await c.stop(ALICE, "r1", scope=ROBOT, stop_request_id=stop_id(c, 2))
            _native.validate_model("StopSnapshotV2", snapshot)
            assert revisions(c) == {r: before[r] + 1 for r in RESOURCES}
            assert all(latched(c, r) for r in RESOURCES)
            assert statuses(snapshot) == dict.fromkeys(RESOURCES, "stopping") and snapshot["stop_status"] == "stopping"
            assert {r: part["control_epoch"] for r, part in snapshot["per_resource"].items()} == {
                r: epoch(c, r) for r in RESOURCES}
            assert c.sessions.get(ALICE, s["session_id"])["released"] and c.store.controller("r1") is None
    asyncio.run(run())


def test_robot_stop_sends_all_revokes_even_when_one_provider_hangs(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        hanging, released, seen = asyncio.Event(), asyncio.Event(), {}
        answered, sent = rpc.call, arm.revoke

        async def hang(op, params=None):
            if op == "revoke":
                hanging.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    released.set()
            return await answered(op, params)

        async def revoke(resource, control_epoch, **kw):
            seen[resource] = hanging.is_set() and not released.is_set()
            return await sent(resource, control_epoch, **kw)
        rpc.call, arm.revoke = hang, revoke
        snapshot = await c.stop(ALICE, "r1", scope=ROBOT, stop_request_id=stop_id(c, 1))
        assert seen == {"arm": True, "gripper": True}, "the arm revokes went out while the base revoke hung"
        assert statuses(snapshot) == dict(base="unknown", arm="stopping", gripper="stopping")
        assert snapshot["stop_status"] == "unknown"
        assert all(latched(c, r) for r in RESOURCES), "a timeout leaves the resource unknown and latched"
    asyncio.run(run())


def test_robot_status_is_weakest_and_never_confirmed_while_one_is_unknown(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        sent = arm.revoke

        async def lose_arm(resource, control_epoch, **kw):
            if resource == "arm":
                raise OSError("arm revoke reply lost")
            return await sent(resource, control_epoch, **kw)
        arm.revoke = lose_arm
        sid = stop_id(c, 1)
        snapshot = await c.stop(ALICE, "r1", scope=ROBOT, stop_request_id=sid)
        assert statuses(snapshot) == dict(base="stopping", arm="unknown", gripper="stopping")
        assert snapshot["stop_status"] == "unknown"
        await c.rearm(ALICE, "r1", "base", epoch(c, "base"), "base checked")
        snapshot = c.get_stop_v2(ALICE.identity, "r1", sid)
        assert statuses(snapshot) == dict(base="confirmed", arm="unknown", gripper="stopping")
        assert snapshot["stop_status"] == "unknown", "never confirmed while one resource is unknown"
        arm.revoke = sent
        await c.rearm(ALICE, "r1", "arm", epoch(c, "arm"), "arm checked")
        snapshot = c.get_stop_v2(ALICE.identity, "r1", sid)
        assert statuses(snapshot) == dict.fromkeys(RESOURCES, "confirmed") and snapshot["stop_status"] == "confirmed"
        _native.validate_model("StopSnapshotV2", snapshot)
    asyncio.run(run())


def test_rearm_stays_per_resource_with_its_own_evidence(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        sid = stop_id(c, 1)
        await c.stop(ALICE, "r1", scope=ROBOT, stop_request_id=sid)
        stopped = {r: epoch(c, r) for r in RESOURCES}
        await c.rearm(ALICE, "r1", "base", stopped["base"], "base checked")
        snapshot = c.get_stop_v2(ALICE.identity, "r1", sid)
        base = snapshot["per_resource"]["base"]
        assert base["stop_status"] == "confirmed"
        assert (base["evidence"]["kind"], base["evidence"]["resource"], base["evidence"]["control_epoch"]) == (
            "base", "base", stopped["base"])
        assert statuses(snapshot) == dict(base="confirmed", arm="stopping", gripper="stopping")
        assert snapshot["stop_status"] == "stopping"
        assert latched(c, "arm") and latched(c, "gripper") and not latched(c, "base")
        assert (epoch(c, "arm"), epoch(c, "gripper")) == (stopped["arm"], stopped["gripper"])

        own = arm.read_evidence

        async def swapped(resource):
            return await own("gripper" if resource == "arm" else "arm")
        arm.read_evidence = swapped
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", stopped["arm"], "evidence of the other resource")
        assert code(error) == "RECOVERY_UNPROVEN"
        assert latched(c, "arm") and latched(c, "gripper")

        async def other_clock(resource):
            value = await own(resource)
            for stamp in ("window_start", "window_end", "sampled_at"):
                if stamp in value:
                    value[stamp]["clock_domain"] = "another-boot"
            return value
        arm.read_evidence = other_clock
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", stopped["arm"], "evidence from another clock")
        assert code(error) == "RECOVERY_UNPROVEN"
        arm.read_evidence = own

        base_epoch = epoch(c, "base")
        await c.rearm(ALICE, "r1", "gripper", stopped["gripper"], "arm checked")
        snapshot = c.get_stop_v2(ALICE.identity, "r1", sid)
        for resource in ("arm", "gripper"):
            part = snapshot["per_resource"][resource]
            assert part["stop_status"] == "confirmed"
            assert (part["evidence"]["kind"], part["evidence"]["resource"], part["evidence"]["control_epoch"]) == (
                resource, resource, stopped[resource])
        assert snapshot["stop_status"] == "confirmed"
        assert epoch(c, "base") == base_epoch and not latched(c, "base"), "the base is its own stop domain"
    asyncio.run(run())


def test_resource_scope_stop_is_unchanged_v1_behavior(store, clock):
    from .test_coordinator import auth
    from .test_rpc_versions import V1, call, make_two_robots

    async def run():
        c, providers, rpc = make_two_robots(store, clock)
        clock.advance_ns(20_000_000)
        await c.rearm(auth(), "r1", "base", 1, "test startup")
        opened = await call(rpc, V1, "open_session", dict(resource="base"), robot="r1")
        sid = opened["value"]["namespace_id"] + ":stop-1"
        handle = await call(rpc, V1, "stop", dict(resource="base", stop_request_id=sid), robot="r1")
        current = str(c.sessions.resource("r1", "base").control_epoch)
        assert handle == dict(status="ok", value=dict(robot_id="r1", resource="base", stop_request_id=sid,
                                                      control_epoch=current))
        got = await call(rpc, V1, "get_stop", dict(stop_request_id=sid), robot="r1")
        assert got == dict(status="ok", value=dict(handle=handle["value"], stop_status="stopping", evidence=None))
        assert c.store.stop_parts(auth().identity, "r1", sid) == [], "a one-resource stop has no parts"
        assert ("revoke", int(current)) in providers[("r1", "base")].calls
        assert not any(p.calls for (robot_id, _), p in providers.items() if robot_id == "r2")
    asyncio.run(run())


def test_v2_resource_scope_stops_its_stop_domain_only(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        snapshot = await c.stop(ALICE, "r1", scope={"resource": "base"}, stop_request_id=stop_id(c, 1))
        assert statuses(snapshot) == dict(base="stopping") and snapshot["scope"] == {"resource": "base"}
        assert latched(c, "base") and not latched(c, "arm") and not latched(c, "gripper")
    asyncio.run(run())


def test_arm_and_gripper_are_one_stop_domain(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        await claimed(c, ["arm", "gripper"])
        for n, resource in enumerate(("gripper", "arm")):
            before, base_epoch = revisions(c), epoch(c, "base")
            arm.calls.clear()
            snapshot = await c.stop(ALICE, "r1", scope={"resource": resource}, stop_request_id=stop_id(c, n))
            assert statuses(snapshot) == dict(arm="stopping", gripper="stopping")
            assert revisions(c) == dict(before, arm=before["arm"] + 1, gripper=before["gripper"] + 1)
            assert latched(c, "arm") and latched(c, "gripper") and not latched(c, "base")
            assert epoch(c, "base") == base_epoch
            assert sorted(call for call in arm.calls if call[0] == "revoke") == [("revoke", epoch(c, "arm"))] * 2
            stopped = epoch(c, "arm")
            assert epoch(c, "gripper") == stopped
            await c.rearm(ALICE, "r1", resource, stopped, "checked")       # one rearm re-enables both
            assert not latched(c, "arm") and not latched(c, "gripper")
            assert (epoch(c, "arm"), epoch(c, "gripper")) == (stopped + 1, stopped + 1)
        before = revisions(c)
        c.sessions.queue_revoke(c.sessions.resource("r1", "gripper"), "renewal_failed")
        assert latched(c, "arm") and latched(c, "gripper") and not latched(c, "base")
        assert revisions(c) == dict(before, arm=before["arm"] + 1, gripper=before["gripper"] + 1)
    asyncio.run(run())


def test_confirmed_stops_with_parts_are_compacted(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        sid = stop_id(c, 1)
        await c.stop(ALICE, "r1", scope=ROBOT, stop_request_id=sid)
        await c.rearm(ALICE, "r1", "base", epoch(c, "base"), "base checked")
        assert c.store.get_stop(ALICE.identity, "r1", sid)["stop_status"] == "stopping", "the arm is still stopping"
        await c.rearm(ALICE, "r1", "arm", epoch(c, "arm"), "arm checked")
        row = c.store.get_stop(ALICE.identity, "r1", sid)
        assert row["stop_status"] == "confirmed" and row["evidence"]["resource"] == "base"
        clock.advance_ns(10_000_000_000)        # past the namespace (2 s) and history (4 s) windows
        c.store.compact(c.store.check_clock())
        with pytest.raises(SdkError) as error:
            c.store.get_stop(ALICE.identity, "r1", sid)
        assert code(error) == "STOP_UNAVAILABLE"
        assert c.store._db.execute("SELECT COUNT(*) FROM stop_parts").fetchone()[0] == 0
        assert c.store._db.execute("SELECT COUNT(*) FROM namespaces").fetchone()[0] == 0
    asyncio.run(run())


@pytest.mark.parametrize("scope,released", [(ROBOT, True), ({"resource": "arm"}, True), ({"resource": "base"}, False)])
def test_robot_stop_releases_the_slot_holder_even_without_owned_resources(store, clock, scope, released):
    """Any stop releases the owning session with its slot (spec §3.2), also after a rearm cleared the owner: a robot
    stop always, a stop-domain stop when the holder claimed one of its resources."""
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["arm"])
        c.sessions.queue_revoke(c.sessions.resource("r1", "arm"), "fault")
        await c._send_actions(c.supervisor.tick())
        await c.rearm(ALICE, "r1", "arm", epoch(c, "arm"), "checked")     # a rearm clears the owner, not the slot
        assert c.sessions.resource("r1", "arm").owner is None and c.store.controller("r1") == s["session_id"]
        stop = c.store.issue_namespace(BOB.identity, "r1") + ":stop-1"
        await c.stop(BOB, "r1", scope=scope, stop_request_id=stop)
        assert c.sessions.get(ALICE, s["session_id"])["released"] is released
        holder = None if released else s["session_id"]
        assert c.store.controller("r1") == holder and c.sessions.controller("r1") == holder
    asyncio.run(run())


def test_arm_rearm_refused_without_profile_evidence_policy(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock, stop_evidence=None)
        target = c.sessions.resource("r1", "arm")
        assert target.latched
        before = len(arm.calls)
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", target.control_epoch, "startup")
        assert code(error) == "EVIDENCE_POLICY_MISSING"
        assert latched(c, "arm") and latched(c, "gripper")
        assert arm.calls[before:] == [], "refused before any provider I/O"
    asyncio.run(run())


def test_arm_rearm_checks_the_profile_stillness_window_and_gap(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=stop_id(c, 1))
        stopped, own = epoch(c, "arm"), arm.read_evidence
        # The profile's thresholds (gateway); a gripper that is not stopped is refused by the model itself, which
        # reports malformed provider evidence as INVALID_ARGUMENT (as for base evidence).
        changes = [
            ("arm", lambda e: e["joint_position_range_rad"].update(j1=0.05), "RECOVERY_UNPROVEN"),   # > 0.01 rad
            ("arm", lambda e: e.update(max_gap_ns=50_000_000), "RECOVERY_UNPROVEN"),                 # gap > 10 ms
            ("arm", lambda e: e["window_start"].update(value_ns=e["window_end"]["value_ns"] - 1_000_000),
             "RECOVERY_UNPROVEN"),                                                                   # 1 ms window
            ("gripper", lambda e: e.update(state="moving"), "INVALID_ARGUMENT"),
            ("gripper", lambda e: e.update(state="failed", fault="overcurrent"), "INVALID_ARGUMENT"),
        ]
        for resource, change, expected in changes:
            async def changed(r, resource=resource, change=change):
                value = await own(r)
                if r == resource:
                    change(value)
                return value
            arm.read_evidence = changed
            with pytest.raises(SdkError) as error:
                await c.rearm(ALICE, "r1", "arm", stopped, "checked")
            assert code(error) == expected, resource
            assert latched(c, "arm") and latched(c, "gripper") and epoch(c, "arm") == stopped
        arm.read_evidence = own
        await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        assert not latched(c, "arm") and not latched(c, "gripper")
    asyncio.run(run())


def aged(own, clock, age_ns):
    """The arm provider's evidence, stamped when read (after the fence) and received ``age_ns`` later."""
    async def read(resource, **kw):
        value = await own(resource, **kw)
        clock.advance_ns(age_ns)
        return value
    return read


@pytest.mark.parametrize("arm_max_age_ns,age_ns,accepted", [
    # The domain proof reads the arm, then the gripper, then checks both: the arm's evidence is 2 * age_ns old.
    (200_000_000, 90_000_000, True),     # older than the base's recovery.max_age_ns (50 ms), within the arm's own
    (20_000_000, 15_000_000, False),     # 30 ms: within the base's 50 ms, older than the arm's own 20 ms
    (200_000_000, 210_000_000, False)])
def test_arm_and_gripper_evidence_age_is_the_arm_policy_not_the_base_recovery_age(store, clock, arm_max_age_ns,
                                                                                     age_ns, accepted):
    """F1 (EPYC loopback 2026-12-07): arm_status at ~10 Hz plus arm_command's 50 ms tick put the evidence 98 ms
    (joints) to 157 ms (gripper) old at receipt. The arm's stop_evidence.max_age_ns judges it, so the base's
    recovery.max_age_ns never has to be loosened for the arm, and is never loosened by it."""
    from .test_controller_slot import STOP_EVIDENCE

    async def run():
        policy = dict(STOP_EVIDENCE, max_age_ns=arm_max_age_ns)
        c, rpc, arm = await robot(store, clock, stop_evidence=policy)
        await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=stop_id(c, 1))
        stopped = epoch(c, "arm")
        arm.read_evidence = aged(arm.read_evidence, clock, age_ns)
        if accepted:
            await c.rearm(ALICE, "r1", "arm", stopped, "checked")
            assert not latched(c, "arm") and not latched(c, "gripper")
        else:
            with pytest.raises(SdkError) as error:
                await c.rearm(ALICE, "r1", "arm", stopped, "checked")
            assert code(error) == "RECOVERY_UNPROVEN"
            assert latched(c, "arm") and latched(c, "gripper") and epoch(c, "arm") == stopped
        assert c.sessions.recovery_limits.max_age_ns == 50_000_000, "the base's limit is untouched"
    asyncio.run(run())


@pytest.mark.parametrize("resource", ["arm", "gripper"])
def test_each_stop_domain_member_is_judged_by_the_arm_evidence_age(store, clock, resource):
    """Only the gripper's (or only the arm's) evidence too old: the whole domain stays latched."""
    from .test_controller_slot import STOP_EVIDENCE

    async def run():
        c, rpc, arm = await robot(store, clock, stop_evidence=dict(STOP_EVIDENCE, max_age_ns=100_000_000))
        await c.stop(ALICE, "r1", scope={"resource": "arm"}, stop_request_id=stop_id(c, 1))
        stopped, own = epoch(c, "arm"), arm.read_evidence
        old = aged(own, clock, 120_000_000)

        async def read(r, **kw):
            return await (old if r == resource else own)(r, **kw)
        arm.read_evidence = read
        with pytest.raises(SdkError) as error:
            await c.rearm(ALICE, "r1", "arm", stopped, "checked")
        assert code(error) == "RECOVERY_UNPROVEN"
        assert latched(c, "arm") and latched(c, "gripper")
    asyncio.run(run())
