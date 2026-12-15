"""Admission quotas are shared by all callers of the execution authority."""

import asyncio
import json

import pytest

from open_robot_sdk.errors import SdkError
from open_robot_sdk.testing import FakeClock
from robot_gateway.app import build_nav_execution
from robot_gateway.authz import Principal, StaticTokenVerifier
from robot_gateway.execution.rpc import ExecutionRpc
from robot_gateway.execution.store import TaskStore
from robot_gateway.ratelimit import MotionRateLimits

from .test_arm_provider import GRIP
from .test_arm_tasks import SETTINGS, arm_robot, claimed, submit
from .test_coordinator import setup
from .test_rpc import request


LIMITS = dict(max_rps_per_principal=100, principal_burst=1, max_rps_per_robot=100, robot_burst=1)


def test_should_charge_only_new_submissions_and_preserve_control_traffic(store, clock, motion):
    async def run():
        # Given: independent connections belonging to the same principal share an authority.
        coordinator, provider, session = await setup(store, clock)
        coordinator.motion_rate_limits = MotionRateLimits(**LIMITS)
        rpc = ExecutionRpc(coordinator, StaticTokenVerifier({key: Principal("alice") for key in ("a", "b")}))

        async def call(token, op, **params):
            raw = await rpc.handle_bytes(token, request(op, params), route_robot="r1")
            return json.loads(raw)["outcome"]

        sid, ns = session["session_id"], session["namespace_id"]
        args = dict(session_id=sid, control_epoch=session["control_epoch"], definition_version="1",
                    motion=motion, resource="base", request_id=dict(namespace_id=ns, sequence=1))

        # When: the reply is lost, an identical request races a retry and a new request follows.
        first, retry = await asyncio.gather(*(call(token, "submit_move_to", **args) for token in ("a", "b")))
        await coordinator.drain()
        changed = await call("b", "submit_move_to", **dict(args, motion=dict(motion, x=4.0)))
        new_id = dict(namespace_id=ns, sequence=2)
        denied = await call("b", "submit_move_to", **dict(args, request_id=new_id))

        # Then: only a new motion is limited. Lookup, heartbeat, stop and release remain available.
        assert first == retry and first["value"]["kind"] == "accepted"
        assert provider.executions == 1
        assert changed["error"]["code"] == "REQUEST_CONFLICT"
        assert denied["error"]["code"] == "RATE_LIMITED"
        assert denied["error"]["submission"] == "not_submitted"
        assert (await call("b", "lookup_submission", request_id=new_id))["value"]["kind"] == "unknown"
        assert (await call("a", "heartbeat", session_id=sid, sequence=1))["status"] == "ok"
        assert (await call("a", "stop", resource="base", stop_request_id=ns + ":stop"))["status"] == "ok"
        assert (await call("a", "release_session", session_id=sid))["value"]["released"]
        assert await call("b", "submit_move_to", **args) == first

    asyncio.run(run())


def test_should_apply_configured_limits_to_v2_and_refill_after_interval(store, clock, monkeypatch):
    async def run():
        # Given: a v2 robot with the policy supplied through the regular gateway settings.
        monkeypatch.setitem(SETTINGS, "motion_rate_limits", LIMITS)
        coordinator, _, fake = await arm_robot(store, clock)
        session = await claimed(coordinator, ["gripper"])
        motion = dict(GRIP, plan_only=True)

        # When: the gripper completes a plan and another submission arrives before refill.
        first = await submit(coordinator, session, "gripper", motion, sequence=1)
        await coordinator.drain()
        await coordinator.reconcile()
        assert await submit(coordinator, session, "gripper", motion, sequence=1) == first
        with pytest.raises(SdkError) as denied:
            await submit(coordinator, session, "gripper", motion, sequence=2)

        # Then: refusal has no reservation. The same new request succeeds after one refill.
        assert denied.value.code == "RATE_LIMITED"
        assert len(fake.motions) == 1
        clock.advance_ns(10_000_000)
        second = await submit(coordinator, session, "gripper", motion, sequence=2)
        assert second["value"]["task_id"] != first["value"]["task_id"]
        await coordinator.drain()
        assert len(fake.motions) == 2

    asyncio.run(run())


def test_should_debit_both_buckets_or_neither_across_restarts(tmp_path, clock, intent):
    # Given: Alice consumes her own budget and robot one's budget.
    limits = MotionRateLimits(**LIMITS)
    options = dict(clock=clock, namespace_ttl_ns=10**9, history_ttl_ns=10**9, max_tasks=10)
    path = tmp_path / "rate.sqlite"

    def accept(store, principal, robot):
        rid = dict(namespace_id=store.issue_namespace(principal, robot), sequence=1)
        return store.accept(principal, robot, rid, b"motion", intent, motion_rate_limits=limits)

    with TaskStore(path, **options) as store:
        assert accept(store, "alice", "r1").created

    # When: a new session on a different robot and another caller on robot one are refused.
    with TaskStore(path, **options) as store:
        with pytest.raises(SdkError, match="principal") as principal:
            accept(store, "alice", "r2")
        with pytest.raises(SdkError, match="robot") as robot:
            accept(store, "bob", "r1")

        # Then: Bob can still use his own allowance on robot two.
        assert principal.value.code == robot.value.code == "RATE_LIMITED"
        assert accept(store, "bob", "r2").created


def test_should_discard_monotonic_bucket_timestamps_when_the_device_reboots(tmp_path, clock, intent):
    # Given: the previous boot consumed Alice's quota at a later monotonic time.
    path = tmp_path / "reboot.sqlite"
    options = dict(namespace_ttl_ns=10**9, history_ttl_ns=10**9, max_tasks=10)
    limits = MotionRateLimits(**LIMITS)
    clock.advance_ns(500_000_000)
    with TaskStore(path, clock=clock, **options) as store:
        rid = dict(namespace_id=store.issue_namespace("alice", "r1"), sequence=1)
        store.accept("alice", "r1", rid, b"one", intent, motion_rate_limits=limits)

    # When: a new boot starts its clock at zero.
    rebooted = FakeClock(boot_id="next-boot", now_ns=0)
    with TaskStore(path, clock=rebooted, **options) as store:
        rid = dict(namespace_id=store.issue_namespace("alice", "r2"), sequence=1)
        decision = store.accept("alice", "r2", rid, b"two", dict(intent, boot_id=rebooted.boot_id),
                                motion_rate_limits=limits)

        # Then: the old principal bucket cannot impose a negative time delta on this boot.
        assert decision.created


@pytest.mark.parametrize("limits", [
    None, {}, dict(LIMITS, extra=1), dict(LIMITS, principal_burst=True), dict(LIMITS, robot_burst=0),
    dict(LIMITS, max_rps_per_principal=float("nan")), dict(LIMITS, max_rps_per_robot=-1),
])
def test_should_fail_before_provider_setup_when_rate_configuration_is_invalid(limits):
    with pytest.raises(ValueError, match="motion_rate_limits"):
        asyncio.run(build_nav_execution([], store=None, clock=None, policy=None,
                                        settings={"motion_rate_limits": limits}))


def test_should_share_only_quota_state_when_two_services_use_one_ledger(tmp_path, clock, intent):
    # Given: independent service journals with one deployment-owned quota directory.
    limits = MotionRateLimits(**LIMITS, shared_directory=str(tmp_path))
    options = dict(clock=clock, namespace_ttl_ns=10**9, history_ttl_ns=10**9, max_tasks=10)

    def submit(store, user, robot):
        rid = dict(namespace_id=store.issue_namespace(user, robot), sequence=1)
        return store.accept(user, robot, rid, b"intent", intent, motion_rate_limits=limits)

    with TaskStore(tmp_path / "one.sqlite", **options) as first, TaskStore(tmp_path / "two.sqlite", **options) as second:
        # When: a motion consumes the principal and device budgets.
        assert submit(first, "alice", "r1").created
        # Then: changing either entry point alone cannot restore that allowance.
        with pytest.raises(SdkError, match="principal"):
            submit(second, "alice", "r2")
        with pytest.raises(SdkError, match="robot"):
            submit(second, "bob", "r1")
        assert submit(second, "bob", "r2").created
        clock.advance_ns(10_000_000)
        assert submit(second, "alice", "r1").created


def test_should_keep_supervision_available_when_quota_ledger_is_busy(tmp_path, store, intent):
    import sqlite3
    from contextlib import closing
    # Given: another service is updating the shared deployment ledger.
    limits = MotionRateLimits(**LIMITS, shared_directory=str(tmp_path))
    rid = dict(namespace_id=store.issue_namespace("alice", "r1"), sequence=1)
    with closing(sqlite3.connect(limits.ledger_path())) as external:
        external.execute("CREATE TABLE buckets_v1 (key TEXT PRIMARY KEY, balance REAL, stamp INTEGER, boot TEXT)")
        external.execute("BEGIN IMMEDIATE")
        # When: motion admission cannot acquire the shared ledger immediately.
        with pytest.raises(SdkError) as error:
            store.accept("alice", "r1", rid, b"intent", intent, motion_rate_limits=limits)
        # Then: other transactions remain available and no submission occurred.
        assert error.value.code == "STORE_UNAVAILABLE" and store.healthy
        assert store.issue_namespace("bob", "r1")
        assert store.lookup_submission("alice", "r1", rid)["kind"] == "unknown"
    assert store.accept("alice", "r1", rid, b"intent", intent, motion_rate_limits=limits).created
