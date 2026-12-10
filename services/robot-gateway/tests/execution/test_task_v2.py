"""robot-exec/2 tasks (user decision 2026-12-06): the task names its resource, carries a result of that resource's
kind once succeeded, and the stop evidence of its own resource; a robot-exec/1 client sees base tasks only."""
import asyncio
import copy
import json
import sqlite3
from pathlib import Path

import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import Principal, StaticTokenVerifier

from .test_controller_slot import ALICE, reserve, robot
from .test_robot_stop import ROBOT, epoch, stop_id

VECTORS = json.loads((Path(__file__).resolve().parents[4]
                      / "packages/arp-sdk/contracts/execution-v2/vectors.json").read_text())
V1, V2 = "robot-exec/1", "robot-exec/2"


def vector(name):
    """A model vector as Python values (u64 as int), the way the gateway holds it."""
    (found,) = [v for v in VECTORS["models"] if v["name"] == name]
    return _native.decode_model(found["kind"], json.dumps(found["value"]))


NAV_RESULT = {k: v for k, v in vector("task_snapshot_v2_base_succeeded")["result"].items() if k != "kind"}
ARM_RESULT = vector("result_arm_motion")
GRIPPER_RESULT = vector("result_gripper")
GRIPPER_PLAN_ONLY = vector("result_gripper_plan_only")


def rpc_for(c):
    from robot_gateway.execution.rpc import ExecutionRpc
    return ExecutionRpc(c, StaticTokenVerifier({"good": Principal("alice")}))


async def call(rpc, schema, op, params, *, events=False):
    kind = "Request" if schema == V1 else "RequestV2"
    raw = _native.encode_model(kind, dict(schema=schema, call_id="t", robot_id="r1",
                                          operation=dict(op=op, params=params)))
    reply = json.loads(await rpc.handle_bytes("good", raw, route_robot="r1", events=events, schema=schema))
    assert reply["schema"] == schema
    return reply["outcome"]


def test_v2_task_names_its_resource_and_the_base_result_is_navigation(store, clock):
    async def run():
        c, _, _ = await robot(store, clock)
        rpc = rpc_for(c)
        task_id = reserve(c, "base", phase="running")["task"]["task_id"]
        c.store.update_task(task_id, phase="succeeded", stop_status="stopping", result=NAV_RESULT)
        got = await call(rpc, V2, "get_task", dict(task_id=task_id))
        assert got["status"] == "ok", got
        value = _native.decode_model("TaskSnapshotV2", json.dumps(got["value"]))
        assert value["resource"] == "base" and value["result"] == dict(kind="navigation", **NAV_RESULT)
        old = await call(rpc, V1, "get_task", dict(task_id=task_id))
        assert "resource" not in old["value"], "robot-exec/1 is unchanged"
        assert _native.decode_model("TaskSnapshot", json.dumps(old["value"]))["result"] == NAV_RESULT
    asyncio.run(run())


def test_a_confirmed_stop_puts_each_resources_own_evidence_on_its_task(store, clock):
    async def run():
        c, _, _ = await robot(store, clock)
        rpc = rpc_for(c)
        tasks = {r: reserve(c, r, phase="running")["task"]["task_id"] for r in ("base", "arm", "gripper")}
        await c.stop(ALICE, "r1", scope=ROBOT, stop_request_id=stop_id(c, 1))
        stopped = {r: epoch(c, r) for r in tasks}
        await c.rearm(ALICE, "r1", "base", stopped["base"], "base checked")
        await c.rearm(ALICE, "r1", "arm", stopped["arm"], "arm checked")
        for resource, task_id in tasks.items():
            got = (await call(rpc, V2, "get_task", dict(task_id=task_id)))["value"]
            assert (got["resource"], got["phase"], got["stop_status"]) == (resource, "cancelled", "confirmed")
            assert got["evidence"]["kind"] == "stopped"
            evidence = got["evidence"]["evidence"]
            assert (evidence["kind"], evidence["resource"], evidence["control_epoch"]) == (
                resource, resource, str(stopped[resource])), resource
        arm = (await call(rpc, V2, "get_task", dict(task_id=tasks["arm"])))["value"]["evidence"]["evidence"]
        assert arm["adapter_stop"]["state"] == "confirmed" and int(arm["samples"]) > 0
    asyncio.run(run())


def test_a_component_task_keeps_a_result_of_its_own_kind_only_once_succeeded(store, clock):
    async def run():
        c, _, _ = await robot(store, clock)
        arm_task = reserve(c, "arm", phase="running")["task"]["task_id"]
        for changes in [dict(result_v2=ARM_RESULT),                                   # not succeeded yet
                        dict(phase="succeeded"),                                       # succeeded without a result
                        dict(phase="succeeded", result_v2=GRIPPER_RESULT),             # another resource's kind
                        dict(phase="succeeded", result_v2=dict(ARM_RESULT, executed=False))]:  # measured, not run
            with pytest.raises(SdkError):
                c.store.update_task(arm_task, **changes)
        assert c.store.get_task(ALICE.identity, "r1", arm_task)["phase"] == "running", "a refused update changes nothing"
        c.store.update_task(arm_task, phase="succeeded", stop_status="stopping", result_v2=ARM_RESULT)
        view = c.store.get_task_v2(ALICE.identity, "r1", arm_task)
        assert (view["resource"], view["result"]) == ("arm", ARM_RESULT)
        gripper_task = reserve(c, "gripper", phase="running")["task"]["task_id"]
        c.store.update_task(gripper_task, phase="succeeded", stop_status="stopping", result_v2=GRIPPER_RESULT)
        assert c.store.get_task_v2(ALICE.identity, "r1", gripper_task)["result"] == GRIPPER_RESULT
        base_task = reserve(c, "base", phase="running")["task"]["task_id"]
        with pytest.raises(SdkError):
            c.store.update_task(base_task, phase="succeeded")     # a base success always carries its arrival result
        with pytest.raises(SdkError) as error:
            c.store.update_task(base_task, phase="succeeded", result_v2=dict(kind="navigation", **NAV_RESULT))
        assert error.value.code == "INVALID_ARGUMENT", "the base's result is its robot-exec/1 navigation result"
        with pytest.raises(SdkError):
            c.store.update_task(gripper_task, evidence_v2=vector("stop_evidence_arm"))   # another resource's evidence
    asyncio.run(run())


def test_an_arm_task_never_takes_a_robot_exec_1_result_and_move_to_acts_on_the_base(store, clock):
    """Deferred minors (Task 8): update_task refuses a v1 result on an arm or gripper task as it refuses result_v2
    on the base; store.accept refuses a move_to intent for any resource but the base."""
    async def run():
        c, _, _ = await robot(store, clock)
        arm_task = reserve(c, "arm", phase="running")["task"]["task_id"]
        with pytest.raises(SdkError) as error:
            c.store.update_task(arm_task, phase="succeeded", result=NAV_RESULT, result_v2=ARM_RESULT)
        assert error.value.code == "INVALID_ARGUMENT"
        assert c.store.get_task(ALICE.identity, "r1", arm_task)["phase"] == "running"
        target = c.sessions.resource("r1", "arm")
        move = dict(frame="map", x=1.0, y=2.0, yaw=None, mode="static_target", observation=None,
                    limits=dict(linear_speed_m_s=0.2, angular_speed_rad_s=0.1), budget_ns=10**9, valid_until=None)
        intent = dict(resource="arm", backend_instance=target.backend_instance, control_epoch=target.control_epoch,
                      boot_id="test-boot", motion=move, hard_deadline_ns=c.store.check_clock() + 10**9)
        ns = c.store.issue_namespace(ALICE.identity, "r1")
        with pytest.raises(SdkError) as error:
            c.store.accept(ALICE.identity, "r1", dict(namespace_id=ns, sequence=1), b"move-on-arm", intent)
        assert error.value.code == "INVALID_ARGUMENT"
        assert c.store.resource_status("r1", "arm")["task_id"] == arm_task, "nothing recorded"
    asyncio.run(run())


def test_a_plan_only_gripper_success_has_a_result_without_measurement(store, clock):
    async def run():
        c, _, _ = await robot(store, clock)
        task_id = reserve(c, "gripper", phase="running")["task"]["task_id"]
        with pytest.raises(SdkError):
            c.store.update_task(task_id, phase="succeeded")          # a success always carries its result
        c.store.update_task(task_id, phase="succeeded", stop_status="stopping", result_v2=GRIPPER_PLAN_ONLY)
        view = c.store.get_task_v2(ALICE.identity, "r1", task_id)
        assert view["result"] == dict(kind="gripper", executed=False, measured=None)
    asyncio.run(run())


def test_v2_watch_and_cancel_answer_the_v2_task(store, clock):
    async def run():
        c, _, _ = await robot(store, clock)
        rpc = rpc_for(c)
        record = reserve(c, "arm")
        task_id, service_epoch = record["task"]["task_id"], record["task"]["service_epoch"]
        old = dict(service_epoch="old-service", event_seq=0)
        events = await call(rpc, V2, "watch_task", dict(task_id=task_id, cursor=old), events=True)
        assert [e["kind"] for e in events["value"]] == ["gap", "task"]
        assert events["value"][-1]["value"]["resource"] == "arm"
        _native.decode_model("WireEventV2", json.dumps(events["value"][-1]))
        namespace = c.store.issue_namespace(ALICE.identity, "r1")
        cancelled = await call(rpc, V2, "request_cancel", dict(task_id=task_id, service_epoch=service_epoch,
                                                               cancel_request_id=namespace + ":cancel-1"))
        assert cancelled["status"] == "ok", cancelled
        value = cancelled["value"]
        assert value["resource"] == "arm" and value["stop_status"] == "not_executed"
        assert value["evidence"]["kind"] == "not_executed"
    asyncio.run(run())


def test_v1_client_observes_and_cancels_base_tasks_only(store, clock):
    async def run():
        c, _, _ = await robot(store, clock)
        rpc = rpc_for(c)
        record = reserve(c, "arm")
        task_id, service_epoch = record["task"]["task_id"], record["task"]["service_epoch"]
        namespace = c.store.issue_namespace(ALICE.identity, "r1")
        for op, params, events in [
            ("get_task", dict(task_id=task_id), False),
            ("watch_task", dict(task_id=task_id, cursor=None), True),
            ("request_cancel", dict(task_id=task_id, service_epoch=service_epoch,
                                    cancel_request_id=namespace + ":cancel-1"), False),
        ]:
            outcome = await call(rpc, V1, op, params, events=events)
            assert outcome["status"] == "error" and outcome["error"]["code"] == "SCHEMA_TOO_OLD", op
        assert c.store.get_task(ALICE.identity, "r1", task_id)["phase"] == "accepted", "never cancelled"
        base = reserve(c, "base")["task"]["task_id"]
        assert (await call(rpc, V1, "get_task", dict(task_id=base)))["status"] == "ok"
    asyncio.run(run())


def test_v5_store_migrates_to_v6_and_keeps_its_tasks(tmp_path, clock):
    from robot_gateway.execution import store as store_module
    from .test_controller_slot import robot as build
    path = tmp_path / "v5.sqlite"

    def open_store():
        return store_module.TaskStore(path, clock=clock, namespace_ttl_ns=2_000_000_000,
                                      history_ttl_ns=4_000_000_000, max_tasks=100)

    async def run(s):
        c, _, _ = await build(s, clock)
        return reserve(c, "arm", phase="running")["task"]["task_id"]
    with open_store() as s:
        task_id = asyncio.run(run(s))
    db = sqlite3.connect(path)
    db.executescript("ALTER TABLE tasks DROP COLUMN result_v2; ALTER TABLE tasks DROP COLUMN evidence_v2;"
                     "PRAGMA user_version=5;")
    db.close()
    with open_store() as migrated:
        assert migrated._db.execute("PRAGMA user_version").fetchone()[0] == 6
        view = migrated.get_task_v2(ALICE.identity, "r1", task_id)
        assert (view["resource"], view["result"]) == ("arm", None)


def test_only_the_base_says_whether_it_reports_rc():
    from .test_aggregation import ARM, NAV, assemble, checked, robot_profile
    for rc, expected in [(True, True), (False, False), (None, False)]:
        nav = checked(NAV, lambda payload, rc=rc: payload.update(rc=rc))
        assert nav.rc is rc
        components = assemble(robot_profile(), nav=nav)["components"]
        assert components[0]["reports_rc"] is expected, rc
        assert all("reports_rc" not in c for c in components[1:])
    assert checked(ARM).rc is None
    from robot_gateway.providers.capabilities import CapabilityError
    with pytest.raises(CapabilityError) as error:
        checked(NAV, lambda payload: payload.update(rc="yes"))
    assert error.value.code == "BACKEND_IDENTITY"


def test_not_executed_releases_only_after_a_fence(store, clock):
    """A not_executed gripper task (a plan-only success) gives its resource back only once its retire fenced it."""
    async def run():
        c, _, _ = await robot(store, clock)
        record = reserve(c, "gripper", phase="running")
        task_id = record["task"]["task_id"]
        c.store.update_task(task_id, phase="succeeded", result_v2=dict(kind="gripper", executed=False, measured=None),
                            stop_status="not_executed",
                            evidence=dict(kind="not_executed", evidence=dict(task_id=task_id, control_epoch=record["control_epoch"],
                                                                             dispatch_fenced=False)))
        with pytest.raises(SdkError) as error:
            c.store.release_reservation(task_id)
        assert error.value.code == "RESOURCE_BUSY" and c.store.resource_status("r1", "gripper")["task_id"] == task_id
        c.store.save_task_fence(task_id, dict(robot_id="r1", resource="gripper", backend_goal_id=record["backend_goal_id"],
                                              backend_instance=record["backend_instance"],
                                              control_epoch=record["control_epoch"], retired=True))
        c.store.release_reservation(task_id)
        assert c.store.resource_status("r1", "gripper")["task_id"] is None
    asyncio.run(run())
