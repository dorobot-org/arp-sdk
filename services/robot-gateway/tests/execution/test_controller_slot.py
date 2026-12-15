"""Whole-robot controller slot, atomic claims and the base-stillness policy (spec §3.2)."""
import asyncio
import copy
import json
from collections import defaultdict

import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import ExecutionAuthContext, Principal, StaticTokenVerifier
from robot_gateway.policy import Grant, Policy

from .fake_provider import FakeProvider
from .test_aggregation import ARM, NAV, SETTINGS, checked, robot_profile
from .test_nav_v2 import Rpc

ALICE, BOB = ExecutionAuthContext(Principal("alice")), ExecutionAuthContext(Principal("bob"))
ARM_NAMED = dict(kind="arm_named", name="home", plan_only=False, budget_ns=1_000_000_000, valid_until=None)
# Arm stop-evidence thresholds and execution TTLs are the user's safety values; these are explicit simulated test values.
STOP_EVIDENCE = dict(simulated=True, stillness_rad=0.01, window_ns=10_000_000, max_gap_ns=10_000_000,
                     max_age_ns=50_000_000)
EXECUTION = dict(simulated=True, health_ttl_ns=300_000_000, lease_ttl_ns=200_000_000, renewal_period_ns=50_000_000,
                 rearm_budgets_ns=dict(adapter=100_000_000, relay=200_000_000, provider=300_000_000))
GRIPPER = dict(kind="gripper", position=0.5, effort=None, plan_only=False, budget_ns=1_000_000_000, valid_until=None)


class FakeArm(FakeProvider):
    """A software stand-in for the arm-exec/2 provider's coordinator surface (stop domains, admission): fences and
    evidence like FakeProvider, plus capabilities and health. test_arm_tasks drives the real ArmProvider."""
    protocol = "arm-exec/2"

    def __init__(self, clock, capabilities, execution=None):
        super().__init__(clock, robot_id="r1", backend_instance=capabilities.instance_id)
        self.capabilities, self.invalid, self.execution = capabilities, False, execution

    async def revoke(self, resource, epoch, *, stop_revision=None):
        return await super().revoke(resource, epoch)

    async def health(self, now_ns):
        self.calls.append(("health", now_ns))

    def wire_motion(self, motion):
        return copy.deepcopy(motion)

    async def read_evidence(self, resource, *, task_id=None):
        """The arm component's own stop evidence per resource (StopEvidenceV2 arm or gripper)."""
        if not self.feedback_available:
            raise OSError("feedback unavailable")
        now = self.clock.monotonic_ns()

        def stamp(ns):
            return dict(value_ns=ns, clock_domain=self.clock.boot_id, uncertainty_ns=0)
        common = dict(robot_id=self.robot_id, resource=resource, control_epoch=self.evidence_epoch, source_id="arm")
        if resource == "arm":
            return dict(kind="arm", **common, adapter_stop=dict(id="stop-1", state="confirmed"),
                        window_start=stamp(now - 20_000_000), window_end=stamp(now), first_seq=1, last_seq=5,
                        samples=5, max_gap_ns=5_000_000, joint_position_range_rad={"j1": 0.0})
        return dict(kind="gripper", **common, sampled_at=stamp(now), state="idle", fault=None)


class GateRpc(Rpc):
    """The /2 fake gate. `evidence_for` decides per fence: None answers the window, else the error to raise."""

    def __init__(self, clock, store):
        super().__init__(clock, store)
        self.description["api_capabilities"] = copy.deepcopy(NAV["payload"])
        self.evidence_for = lambda request: None

    async def call(self, op, params=None):
        if op == "evidence":
            outcome = self.evidence_for(params["ack"]["request"])
            if outcome is not None:
                self.calls.append((op, copy.deepcopy(params)))
                if isinstance(outcome, BaseException):
                    raise outcome
                error = SdkError(outcome)
                error.code = outcome
                if outcome == "FENCE_SUPERSEDED":
                    r = params["ack"]["request"]
                    error.summary = dict(binding=self.binding, simulated=True, requested_operation_id=r["operation_id"],
                                         current_operation_id="newer", current_fence_seq="99", ack_pending=False)
                raise error
        return await super().call(op, params)


async def robot(store, clock, *, policies=None, rearm_base=True, stop_evidence=STOP_EVIDENCE, execution=EXECUTION):
    from robot_gateway.app import build_nav_execution
    profile = robot_profile()
    if policies is not None:
        profile["policies"] = policies
    if stop_evidence is not None:
        profile["components"][1]["stop_evidence"] = dict(stop_evidence)
    rpc, arms = GateRpc(clock, store), []

    async def arm_factory(component, *, robot_id, clock, **kw):
        arms.append(FakeArm(clock, checked(ARM), execution))
        return arms[-1]
    grants = [Grant(who, "r1", verb_allow=("execution.*",)) for who in ("alice", "bob")]
    c = await build_nav_execution([profile], store=store, clock=clock, policy=Policy(grants), settings=SETTINGS,
                                  rpc_factory=lambda p: rpc, arm_provider_factory=arm_factory)
    clock.advance_ns(20_000_000)
    if rearm_base:
        await c.rearm(ALICE, "r1", "base", 1, "startup")
    arm = c.sessions.resource("r1", "arm")
    if arm.latched and stop_evidence is not None:   # one rearm re-enables the arm and the gripper (Task 7)
        await c.rearm(ALICE, "r1", "arm", arm.control_epoch, "startup")
    return c, rpc, arms[0]


def code(error):
    return getattr(error.value, "code", None)


def session(c, auth=ALICE):
    return c.sessions.open_robot(auth, "r1")


async def claimed(c, resources, auth=ALICE):
    s = session(c, auth)
    return await c.claim(auth, "r1", s["session_id"], resources)


def epoch(s, resource):
    return next(int(x["control_epoch"]) for x in s["claims"] if x["resource"] == resource)


async def admit(c, s, resource, auth=ALICE):
    return await c.admit_motion(auth, "r1", session_id=s["session_id"], control_epoch=epoch(s, resource),
                                resource=resource)


SEQUENCE = iter(range(1, 10**6))


def _stamp(ns):
    return dict(value_ns=ns, clock_domain="test-boot", uncertainty_ns=0)


# A base task only succeeds with its arrival result (the coordinator's _arrival_result); a robot-exec/2 task view
# refuses a success without one.
ARRIVED = dict(goal=dict(frame="map", x=1.0, y=2.0, yaw=None),
               final_pose=dict(frame="map", x=1.0, y=2.0, yaw=0.0, source_id="loc", source_timestamp=_stamp(1)),
               tolerance=dict(position_m=0.1, yaw_rad=0.1), completed_at=_stamp(1), basis="arrival")


def reserve(c, resource, s=None, phase=None):
    """A task reserving the resource, as store.accept records any submission (resource-generic)."""
    ns = s["namespace_id"] if s else c.store.issue_namespace(ALICE.identity, "r1")
    target = c.sessions.resource("r1", resource)
    motion = dict(frame="map", x=1.0, y=2.0, yaw=None, mode="static_target", observation=None,
                  limits=dict(linear_speed_m_s=0.2, angular_speed_rad_s=0.1), budget_ns=1_000_000_000, valid_until=None)
    motion = {"base": motion, "arm": ARM_NAMED, "gripper": GRIPPER}[resource]
    intent = dict(resource=resource, backend_instance=target.backend_instance, control_epoch=target.control_epoch,
                  boot_id="test-boot", motion=motion, hard_deadline_ns=c.store.check_clock() + 1_000_000_000)
    record = c.store.accept(ALICE.identity, "r1", dict(namespace_id=ns, sequence=next(SEQUENCE)), b"reserve-" + resource.encode(), intent,
                            session_id=s["session_id"] if s else None).dispatch
    if phase:
        c.store.mark_dispatch_possible(record["task"]["task_id"])
        result = ARRIVED if (phase, resource) == ("succeeded", "base") else None
        c.store.update_task(record["task"]["task_id"], phase=phase, result=result)
    return record


def test_second_principal_gets_controller_busy_on_idle_resource(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        await claimed(c, ["base"])
        with pytest.raises(SdkError) as error:
            await claimed(c, ["arm"], auth=BOB)
        assert code(error) == "CONTROLLER_BUSY"
        assert c.sessions.resource("r1", "arm").owner is None
    asyncio.run(run())


def test_claim_set_is_all_or_nothing(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        c.sessions.resource("r1", "gripper").latched = True
        s = session(c)
        with pytest.raises(SdkError) as error:
            await c.claim(ALICE, "r1", s["session_id"], ["base", "arm", "gripper"])
        assert code(error) == "GATE_LATCHED"
        assert all(c.sessions.resource("r1", r).owner is None for r in ("base", "arm", "gripper"))
        assert c.store.controller("r1") is None and c.sessions.get(ALICE, s["session_id"])["session"]["claims"] == []

        def broken(*args, **kwargs):
            raise SdkError("disk full")
        original, c.store.save_session = c.store.save_session, broken
        with pytest.raises(SdkError):
            await c.claim(ALICE, "r1", s["session_id"], ["base", "arm"])
        c.store.save_session = original
        assert all(c.sessions.resource("r1", r).owner is None for r in ("base", "arm"))
        assert c.store.controller("r1") is None and c.sessions.get(ALICE, s["session_id"])["session"]["claims"] == []
        held = await claimed(c, ["base", "arm"], auth=BOB)
        assert [x["resource"] for x in held["claims"]] == ["base", "arm"]
        assert c.store.controller("r1") == held["session_id"]
    asyncio.run(run())


def test_concurrent_claims_one_winner(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        a, b = session(c), session(c, BOB)
        results = await asyncio.gather(c.claim(ALICE, "r1", a["session_id"], ["base"]),
                                       c.claim(BOB, "r1", b["session_id"], ["arm", "gripper"]),
                                       return_exceptions=True)
        winners = [r for r in results if isinstance(r, dict)]
        losers = [r for r in results if isinstance(r, SdkError)]
        assert len(winners) == 1 and len(losers) == 1 and losers[0].code == "CONTROLLER_BUSY"
        assert c.store.controller("r1") == winners[0]["session_id"]
    asyncio.run(run())


def test_locks_taken_in_fixed_order(store, clock):
    from robot_gateway.execution.coordinator import LOCK_ORDER
    assert LOCK_ORDER == ("base", "arm", "gripper")

    async def run():
        c, rpc, arm = await robot(store, clock)
        taken = []

        class Recording(asyncio.Lock):
            def __init__(self, key):
                super().__init__()
                self.key = key

            async def acquire(self):
                taken.append(self.key)
                return await super().acquire()
        c._locks = defaultdict(lambda: None)
        for resource in LOCK_ORDER:
            c._locks[("r1", resource)] = Recording(resource)
        s = session(c)
        await c.claim(ALICE, "r1", s["session_id"], ["gripper", "base", "arm"])
        assert taken == ["base", "arm", "gripper"]
    asyncio.run(run())


def test_arm_motion_refused_while_base_task_active(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm", "gripper"])
        await admit(c, s, "arm")
        reserve(c, "base", s, phase="running")
        for resource in ("arm", "gripper"):
            with pytest.raises(SdkError) as error:
                await admit(c, s, resource)
            assert code(error) == "BASE_NOT_STILL"
        with pytest.raises(SdkError) as error:
            await c.submit_motion(ALICE, "r1", session_id=s["session_id"], control_epoch=epoch(s, "arm"),
                                  request_id=dict(namespace_id=s["namespace_id"], sequence=900_001),
                                  definition_version="2", resource="arm", motion=ARM_NAMED)
        assert code(error) == "BASE_NOT_STILL"
    asyncio.run(run())


def test_policy_arm_requires_still_base_false_admits_arm_with_base_task(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock, policies=dict(arm_requires_still_base=False))
        s = await claimed(c, ["base", "arm"])
        reserve(c, "base", s, phase="running")
        await admit(c, s, "arm")
    asyncio.run(run())


def test_base_move_refused_while_arm_active(store, clock, motion):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm", "gripper"])
        await admit(c, s, "base")
        for resource in ("arm", "gripper"):
            record = reserve(c, resource, s, phase="running")
            with pytest.raises(SdkError) as error:
                await admit(c, s, "base")
            assert code(error) == "ARM_ACTIVE"
            with pytest.raises(SdkError) as error:
                await c.submit_motion(ALICE, "r1", session_id=s["session_id"], control_epoch=epoch(s, "base"),
                                      request_id=dict(namespace_id=s["namespace_id"], sequence=1),
                                      definition_version="2", resource="base", motion=dict(motion, kind="move_to"))
            assert code(error) == "ARM_ACTIVE"
            c.store._db.execute("UPDATE resources SET task_id=NULL WHERE task_id=?", (record["task"]["task_id"],))
    asyncio.run(run())


def test_gripper_allowed_during_arm_motion(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm", "gripper"])
        reserve(c, "arm", s, phase="running")
        await admit(c, s, "gripper")
        reply = await c.submit_motion(ALICE, "r1", session_id=s["session_id"], control_epoch=epoch(s, "gripper"),
                                      request_id=dict(namespace_id=s["namespace_id"], sequence=900_002),
                                      definition_version="2", resource="gripper", motion=GRIPPER)
        assert reply["kind"] == "accepted"
        await c.drain()
    asyncio.run(run())


def test_policy_gripper_during_arm_false_refuses_gripper_while_arm_moves(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock, policies=dict(gripper_during_arm=False))
        s = await claimed(c, ["base", "arm", "gripper"])
        reserve(c, "arm", s, phase="running")
        with pytest.raises(SdkError) as error:
            await admit(c, s, "gripper")
        assert code(error) == "ARM_ACTIVE"
    asyncio.run(run())


def test_release_frees_slot_and_resources(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm"])
        released = c.sessions.release(ALICE, s["session_id"])
        assert released["released"] and released["session"]["claims"] == []
        assert sorted(h["resource"] for h in released["stop_handles"]) == ["arm", "base"]
        assert c.store.controller("r1") is None
        assert all(c.sessions.resource("r1", r).owner is None for r in ("base", "arm"))
        assert c.sessions.resource("r1", "arm").latched, "releasing a claim revokes it, as in robot-exec/1"
        assert c.sessions.resource("r1", "gripper").latched, "the arm and the gripper are one stop domain"
        with pytest.raises(SdkError) as error:
            await claimed(c, ["gripper"], auth=BOB)
        assert code(error) == "GATE_LATCHED", "the slot is free; only the latch remains"
        await c.rearm(BOB, "r1", "gripper", c.sessions.resource("r1", "gripper").control_epoch, "checked")
        assert (await claimed(c, ["gripper"], auth=BOB))["claims"][0]["resource"] == "gripper"
    asyncio.run(run())


def test_second_session_of_same_principal_gets_controller_busy(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        await claimed(c, ["base"])
        with pytest.raises(SdkError) as error:
            await claimed(c, ["arm"])
        assert code(error) == "CONTROLLER_BUSY"
    asyncio.run(run())


@pytest.mark.parametrize("stopper", [ALICE, BOB], ids=["owner", "other_principal"])
def test_any_stop_force_releases_session_slot_and_claims(store, clock, stopper):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm", "gripper"])
        ns = c.store.issue_namespace(stopper.identity, "r1")
        await c.stop(stopper, "r1", "arm", ns + ":stop-1")
        snapshot = c.sessions.get(ALICE, s["session_id"])
        assert snapshot["released"] and snapshot["session"]["claims"] == []
        assert c.store.controller("r1") is None and c.sessions.controller("r1") is None
        assert all(c.sessions.resource("r1", r).owner is None for r in ("base", "arm", "gripper"))
        assert all(c.sessions.resource("r1", r).latched for r in ("base", "arm", "gripper"))
    asyncio.run(run())


def test_base_still_proof_is_retire_fence_plus_verified_evidence(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm"])
        record = reserve(c, "base", s, phase="succeeded")
        await c._settle_task(record["task"]["task_id"])
        assert c.store.resource_status("r1", "base")["task_id"] is None, "retired with a verified window"
        basis = c.still_basis("r1")
        assert basis.request.value["kind"] == "retire"
        await admit(c, s, "arm")
        evidence = [p for op, p in rpc.calls if op == "evidence"][-1]
        assert evidence["ack"]["request"] == basis.request.value, "the refresh asks for the retire fence"
        rpc.bad_start = True     # the window must start after the fence: the frozen base rules apply
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL"
        rpc.bad_start = False
        await admit(c, s, "arm")
        later = reserve(c, "base", s)
        c.supervisor.activate(later, s["session_id"], fresh_until_ns=c.store.check_clock() + 500_000_000)
        c.store.mark_dispatch_possible(later["task"]["task_id"])
        await c._send_actions(c.supervisor.tick())
        assert any(op == "renew" for op, _ in rpc.calls), "a base lease went out"
        assert c.still_basis("r1") is None
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL"
    asyncio.run(run())


def test_startup_rearm_window_is_the_initial_still_base_proof(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock, rearm_base=False)
        s = await claimed(c, ["arm"])
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL", "no verified window yet"
        await c.rearm(ALICE, "r1", "base", 1, "startup")
        assert c.still_basis("r1").request.value["kind"] == "revoke"
        await admit(c, s, "arm")
        assert not any(op == "dispatch" for op, _ in rpc.calls), "no base task ever ran"
        reply = await c.submit_motion(ALICE, "r1", session_id=s["session_id"], control_epoch=epoch(s, "arm"),
                                      request_id=dict(namespace_id=s["namespace_id"], sequence=900_003),
                                      definition_version="2", resource="arm", motion=ARM_NAMED)
        assert reply["kind"] == "accepted"
        await c.drain()
    asyncio.run(run())


def test_still_base_proof_void_after_base_dispatch_lease_or_newer_fence(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["arm"])
        startup = c.still_basis("r1")
        rpc.evidence_for = lambda r: None if r == startup.request.value else "STOP_PENDING"
        await admit(c, s, "arm")
        record = reserve(c, "base")
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL", "a base dispatch voids the proof, though the gate still answers"
        c.store._db.execute("UPDATE resources SET task_id=NULL WHERE task_id=?", (record["task"]["task_id"],))
        await admit(c, s, "arm")
        c.sessions.queue_revoke(c.sessions.resource("r1", "base"), "test")
        await c._send_actions(c.supervisor.tick())
        newer = c.still_basis("r1")
        assert newer is not None and newer.request.value["operation_id"] != startup.request.value["operation_id"]
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL"
        asked = [p["ack"]["request"]["operation_id"] for op, p in rpc.calls if op == "evidence"][-1]
        assert asked == newer.request.value["operation_id"], "never the older fence the gate still answers"
    asyncio.run(run())


def test_arm_admission_refresh_fails_closed(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["arm"])
        for outcome in ("FENCE_SUPERSEDED", "STOP_PENDING", TimeoutError("no reply")):
            rpc.evidence_for = lambda r, outcome=outcome: outcome
            with pytest.raises(SdkError) as error:
                await admit(c, s, "arm")
            assert code(error) == "BASE_NOT_STILL", outcome
        rpc.evidence_for = lambda r: None
        await admit(c, s, "arm")
    asyncio.run(run())


def test_arm_refused_when_nav_refuses_retire_evidence(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm"])
        rpc.evidence_for = lambda r: "BACKEND_UNCONFIRMED" if r["kind"] == "retire" else None
        record = reserve(c, "base", s, phase="succeeded")
        await c._settle_task(record["task"]["task_id"])
        assert c.store.resource_status("r1", "base")["task_id"] == record["task"]["task_id"]
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL"
    asyncio.run(run())


def test_v2_sessions_over_rpc_and_v1_never_takes_the_slot(store, clock):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        c, rpc, arm = await robot(store, clock)
        server = ExecutionRpc(c, StaticTokenVerifier({"a": Principal("alice"), "b": Principal("bob")}))

        async def call(token, schema, op, params=None):
            kind = "Request" if schema == "robot-exec/1" else "RequestV2"
            raw = _native.encode_model(kind, dict(schema=schema, call_id="t", robot_id="r1",
                                                  operation=dict(op=op, params=params or {})))
            return json.loads(await server.handle_bytes(token, raw, route_robot="r1", schema=schema))["outcome"]
        V2 = "robot-exec/2"
        opened = await call("a", V2, "open_session")
        sid = opened["value"]["session_id"]
        assert opened["status"] == "ok" and opened["value"]["claims"] == []
        held = await call("a", V2, "claim", dict(session_id=sid, resources=["base", "arm"]))
        assert [x["resource"] for x in held["value"]["claims"]] == ["base", "arm"]
        assert (await call("a", V2, "heartbeat", dict(session_id=sid, sequence=1)))["value"]["released"] is False
        other = (await call("b", V2, "open_session"))["value"]["session_id"]
        busy = await call("b", V2, "claim", dict(session_id=other, resources=["gripper"]))
        assert busy["error"]["code"] == "CONTROLLER_BUSY"
        refused = await call("b", "robot-exec/1", "open_session", dict(resource="gripper"))
        assert refused["error"]["code"] == "SCHEMA_TOO_OLD" and c.store.controller("r1") == sid
        arm_motion = await call("a", V2, "submit_motion", dict(
            session_id=sid, control_epoch=int(held["value"]["claims"][1]["control_epoch"]),
            request_id=dict(namespace_id=opened["value"]["namespace_id"], sequence=1), definition_version="2",
            resource="arm", motion=ARM_NAMED))
        assert arm_motion["status"] == "ok" and arm_motion["value"]["kind"] == "accepted", arm_motion
        await c.drain()
        released = await call("a", V2, "release_session", dict(session_id=sid))
        assert released["value"]["released"] and c.store.controller("r1") is None
        assert (await call("a", V2, "get_session", dict(session_id=sid)))["value"]["session"]["claims"] == []
    asyncio.run(run())


def test_expiry_frees_slot_and_claims(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm"])
        clock.advance_ns(int(s["expires_at_ns"]) - clock.monotonic_ns())
        c.sessions.expire(c.store.check_clock())
        snapshot = c.sessions.get(ALICE, s["session_id"])
        assert snapshot["released"] and snapshot["session"]["claims"] == []
        assert c.store.controller("r1") is None and c.sessions.controller("r1") is None
        with pytest.raises(SdkError) as error:
            await claimed(c, ["gripper"], auth=BOB)
        assert code(error) == "GATE_LATCHED", "the slot is free; the released arm latched its stop domain"
    asyncio.run(run())


def test_restart_releases_v2_sessions_and_frees_every_slot(tmp_path, clock):
    from robot_gateway.execution.store import TaskStore
    kwargs = dict(clock=clock, namespace_ttl_ns=2_000_000_000, history_ttl_ns=4_000_000_000, max_tasks=100)
    path = tmp_path / "restart.sqlite"

    async def run():
        with TaskStore(path, **kwargs) as first:
            c, rpc, arm = await robot(first, clock)
            s = await claimed(c, ["base", "arm", "gripper"])
            assert first.controller("r1") == s["session_id"]
        with TaskStore(path, **kwargs) as reopened:
            assert reopened.controller("r1") is None
            (saved,) = [x for x in reopened.saved_sessions() if x["snapshot"]["session"]["session_id"] == s["session_id"]]
            assert saved["schema"] == "robot-exec/2"
            assert saved["snapshot"]["released"] and saved["snapshot"]["session"]["claims"] == []
    asyncio.run(run())


def test_v4_store_migrates_and_keeps_v1_sessions(tmp_path, clock):
    import sqlite3
    from robot_gateway.execution import store as store_module
    path = tmp_path / "v4.sqlite"
    db = sqlite3.connect(path)
    db.executescript(store_module._SCHEMA + store_module._SCHEMA_V4)
    v1 = dict(session=dict(session_id="s-old", robot_id="r1", resource="base", namespace_id="ns-old",
                           heartbeat_interval_ns=1, expires_at_ns=5, claimed=True, control_epoch=3, boot_id="old-boot"),
              released=False, stop_handle=None)
    db.execute("INSERT INTO sessions VALUES (?,?,?,?)", ("s-old", ALICE.identity, _native.encode_model("SessionSnapshot", v1).decode(), "0"))
    db.commit()
    db.close()
    with store_module.TaskStore(path, clock=clock, namespace_ttl_ns=2_000_000_000, history_ttl_ns=4_000_000_000,
                                max_tasks=100) as migrated:
        assert migrated._db.execute("PRAGMA user_version").fetchone()[0] == 6
        assert migrated.controller("r1") is None
        (saved,) = migrated.saved_sessions()
        assert saved["schema"] == "robot-exec/1"
        assert saved["snapshot"]["released"] and saved["snapshot"]["session"]["claimed"] is False


def test_newer_base_fence_that_never_confirms_voids_the_proof(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["arm"])
        await admit(c, s, "arm")
        answered = rpc.call

        async def lost_revoke(op, params=None):
            if op in ("revoke", "retire"):
                raise TimeoutError("fence reply lost")
            return await answered(op, params)
        rpc.call = lost_revoke
        c.sessions.queue_revoke(c.sessions.resource("r1", "base"), "test")
        try:
            await c._send_actions(c.supervisor.tick())
        except Exception:
            pass
        assert c.still_basis("r1") is None, "the fence went out; the older window no longer proves anything"
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL"
    asyncio.run(run())


def test_base_task_accepted_during_the_refresh_refuses_arm(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base", "arm"])
        raced = []

        def evidence(request):
            if not raced:
                raced.append(reserve(c, "base", s))
            return None
        rpc.evidence_for = evidence
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert raced and code(error) == "BASE_NOT_STILL"
    asyncio.run(run())


def test_invalid_component_provider_blocks_new_claims_and_admission(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["arm"])
        arm.invalid = True          # its instance changed: a restart is required (Task 5)
        for attempt in (lambda: claimed(c, ["base"], auth=BOB), lambda: admit(c, s, "arm")):
            with pytest.raises(SdkError) as error:
                await attempt()
            assert code(error) == "ROBOT_UNAVAILABLE"
        assert c.sessions.resource("r1", "base").owner is None
    asyncio.run(run())


def test_v2_retry_of_an_accepted_move_returns_it_after_the_claim_is_lost(store, clock):
    """A lost submit reply: the retry finds the accepted request before any admission check, as robot-exec/1 does,
    so it is never told not_submitted for work that was accepted (and may be moving the robot)."""
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["base"])
        motion = dict(frame="map", x=1.0, y=2.0, yaw=None, mode="static_target", observation=None,
                      limits=dict(linear_speed_m_s=0.2, angular_speed_rad_s=0.1), budget_ns=1_000_000_000,
                      valid_until=None)
        request_id = dict(namespace_id=s["namespace_id"], sequence=1)
        # The first submit was accepted, exactly as submit records it; its reply was lost.
        semantic = _native.semantic_submission(dict(resource="base", definition_version="2",
                                                    motion=_native.validate_model("MoveTo", motion)))
        target = c.sessions.resource("r1", "base")
        intent = dict(resource="base", backend_instance=target.backend_instance, control_epoch=target.control_epoch,
                      boot_id="test-boot", motion=motion, hard_deadline_ns=c.store.check_clock() + 1_000_000_000)
        accepted = c.store.accept(ALICE.identity, "r1", request_id, semantic, intent, session_id=s["session_id"])
        assert accepted.created
        c.sessions.queue_revoke(target, "fault")      # the claim is lost before the retry arrives
        params = dict(session_id=s["session_id"], control_epoch=epoch(s, "base"), request_id=request_id,
                      definition_version="2", resource="base", motion=dict(motion, kind="move_to"))
        retry = await c.submit_motion(ALICE, "r1", **params)
        assert retry == {"kind": "accepted", "value": accepted.handle}
        with pytest.raises(SdkError) as error:
            await c.submit_motion(ALICE, "r1", **{**params, "motion": dict(params["motion"], x=9.0)})
        assert code(error) == "REQUEST_CONFLICT"
        with pytest.raises(SdkError) as error:      # a new request is still admitted normally: refused
            await c.submit_motion(ALICE, "r1", **{**params, "request_id": dict(request_id, sequence=2)})
        assert code(error) == "NO_CONTROL"
    asyncio.run(run())


def test_resending_the_proof_fence_keeps_the_still_base_proof(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["arm"])
        stop = c.store.issue_namespace(BOB.identity, "r1") + ":stop-base"
        await c.stop(BOB, "r1", scope={"resource": "base"}, stop_request_id=stop)
        basis = c.still_basis("r1")
        assert basis.request.value["kind"] == "revoke" and c.sessions.resource("r1", "base").latched
        await admit(c, s, "arm")
        answered, outcomes = rpc.call, []

        async def admit_during_resend(op, params=None):
            if op == "revoke" and not outcomes:
                try:
                    outcomes.append(await admit(c, s, "arm"))
                except SdkError as error:
                    outcomes.append(error.code)
            return await answered(op, params)
        rpc.call = admit_during_resend
        await c.reconcile()
        assert outcomes and outcomes[0] != "BASE_NOT_STILL", "a resend of the same fence never voids its proof"
        assert c.still_basis("r1").request.value["operation_id"] == basis.request.value["operation_id"]
        await admit(c, s, "arm")
        # A whole resend inside the admission's evidence read: the proof is the same fence, so admission holds.
        resent = []

        async def resend_during_evidence(op, params=None):
            if op == "evidence" and not resent:
                resent.append(True)
                await c.reconcile()
            return await answered(op, params)
        rpc.call = resend_during_evidence
        await admit(c, s, "arm")
        assert resent and c.still_basis("r1") is not basis, "the resend stored a new, equal proof"
    asyncio.run(run())


def test_a_failed_resend_of_the_proof_fence_voids_the_proof(store, clock):
    async def run():
        c, rpc, arm = await robot(store, clock)
        s = await claimed(c, ["arm"])
        stop = c.store.issue_namespace(BOB.identity, "r1") + ":stop-base"
        await c.stop(BOB, "r1", scope={"resource": "base"}, stop_request_id=stop)
        await admit(c, s, "arm")
        answered = rpc.call

        async def revoke_lost(op, params=None):
            if op == "revoke":
                raise OSError("no reply")
            return await answered(op, params)
        rpc.call = revoke_lost
        try:
            await c.reconcile()
        except Exception:
            pass
        rpc.call = answered
        assert c.still_basis("r1") is None, "a resend that fails no longer backs the proof"
        with pytest.raises(SdkError) as error:
            await admit(c, s, "arm")
        assert code(error) == "BASE_NOT_STILL"
    asyncio.run(run())


def test_a_session_answers_only_its_own_schema(store, clock):
    """A robot-exec/1 frame never acts on a robot-exec/2 session, nor the reverse: SCHEMA_MISMATCH before any change
    (no renewed expiry, no advanced sequence, no release that frees the slot or latches the robot)."""
    from robot_gateway.execution.rpc import ExecutionRpc
    V1, V2 = "robot-exec/1", "robot-exec/2"

    async def run():
        c, rpc, arm = await robot(store, clock)
        server = ExecutionRpc(c, StaticTokenVerifier({"a": Principal("alice")}))

        async def call(schema, op, params):
            kind = "Request" if schema == V1 else "RequestV2"
            raw = _native.encode_model(kind, dict(schema=schema, call_id="t", robot_id="r1",
                                                  operation=dict(op=op, params=params)))
            return json.loads(await server.handle_bytes("a", raw, route_robot="r1", schema=schema))["outcome"]

        def state(sid):
            return (c.sessions.get(ALICE, sid), c.sessions._sessions[sid].sequence, c.store.controller("r1"),
                    {r: (c.sessions.resource("r1", r).latched, c.sessions.resource("r1", r).owner)
                     for r in ("base", "arm", "gripper")})
        v2 = (await claimed(c, ["base", "arm"]))["session_id"]
        v1 = (await call(V1, "open_session", dict(resource="base")))["value"]["session_id"]
        assert c.store.controller("r1") == v2
        for schema, sid in [(V1, v2), (V2, v1)]:
            before = state(sid)
            for op, params in [("heartbeat", dict(session_id=sid, sequence=7)), ("get_session", dict(session_id=sid)),
                               ("release_session", dict(session_id=sid))]:
                outcome = await call(schema, op, params)
                assert outcome["status"] == "error", (schema, op)
                assert (outcome["error"]["code"], outcome["error"]["category"], outcome["error"]["retry_advice"]) == (
                    "SCHEMA_MISMATCH", "refused", "never"), (schema, op)
            for method, args in [(c.sessions.heartbeat, (sid, 9)), (c.sessions.get, (sid,)), (c.sessions.release, (sid,))]:
                with pytest.raises(SdkError) as error:
                    method(ALICE, *args, schema=schema)
                assert code(error) == "SCHEMA_MISMATCH", (schema, method.__name__)
            assert state(sid) == before, schema
    asyncio.run(run())


def test_should_withdraw_only_affected_claims_after_arm_health_loss(store, clock):
    async def run():
        # Given: the controller owns the arm and base, and a second session only observes.
        c, _, arm = await robot(store, clock)
        lease = await claimed(c, ["base", "arm"])
        sid = lease["session_id"]
        observer = session(c, BOB)["session_id"]

        async def unavailable(now):
            raise OSError("simulated arm health loss")

        # When: a health pulse fails while both connections are still live.
        arm.health = unavailable
        clock.advance_ns(110_000_000)
        await c.supervise()
        assert c.sessions.resource("r1", "arm").latched
        # Then: keep the session for observation, but never renew the arm claim.
        base = [claim for claim in lease["claims"] if claim["resource"] == "base"]
        assert c.sessions.get(ALICE, sid)["session"]["claims"] == base
        for sequence in (1, 2):
            snapshot = c.sessions.heartbeat(ALICE, sid, sequence)
            assert not snapshot["released"] and snapshot["session"]["claims"] == base
        assert c.sessions.claim_set(ALICE, sid, ["base"])["claims"] == base
        assert c.sessions.controller("r1") == store.controller("r1") == sid
        assert not c.sessions.heartbeat(BOB, observer, 1)["released"]
        with pytest.raises(SdkError) as error:
            await admit(c, lease, "arm")
        assert code(error) == "NO_CONTROL"

        # Release still reconciles the original claim set, including the latched arm.
        released = c.sessions.release(ALICE, sid)
        assert {handle["resource"] for handle in released["stop_handles"]} == {"base", "arm"}
        assert c.sessions.controller("r1") is None and store.controller("r1") is None
        with pytest.raises(SdkError) as error:
            c.sessions.claim_set(ALICE, sid, ["base"])
        assert code(error) == "SESSION_EXPIRED"

    asyncio.run(run())
