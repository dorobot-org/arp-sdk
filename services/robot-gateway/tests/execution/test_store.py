import copy
import json
import os
import sqlite3
import subprocess
import sys
import pytest
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError


def test_reconnect_same_id_one_task(store, request_id, intent):
    first = store.accept("alice", "r1", request_id, b"same", intent, session_id="s1")
    again = store.accept("alice", "r1", request_id, b"same", intent, session_id="s2")
    assert first.created and not again.created
    assert first.dispatch == again.dispatch
    assert store.lookup_submission("alice", "r1", request_id) == {"kind":"accepted", "value":first.dispatch["task"]}
    assert first.dispatch["request_id"]["sequence"] == 2**64-1


def test_conflicting_payload_rejected(store, request_id, intent):
    store.accept("alice", "r1", request_id, b"a", intent)
    with pytest.raises(SdkError) as e:
        store.accept("alice", "r1", request_id, b"b", intent)
    assert e.value.code == "REQUEST_CONFLICT"


def test_namespace_tombstone_blocks_replay(store, clock, request_id, intent):
    first = store.accept("alice", "r1", request_id, b"a", intent)
    # Terminal alone is not eligible for history compaction: still owns resource.
    store.update_task(first.dispatch["task"]["task_id"], phase="cancelled", stop_status="unknown")
    clock.advance_ns(1_000_000_000)
    store.compact(clock.monotonic_ns())
    assert store.get_task("alice", "r1", first.dispatch["task"]["task_id"])["phase"] == "cancelled"
    # Namespace expires while its task record remains auditable.
    clock.advance_ns(2_000_000_000)
    store.compact(clock.monotonic_ns())
    assert not store.accept("alice", "r1", request_id, b"a", intent).created
    fresh_id = dict(request_id, sequence=1)
    with pytest.raises(SdkError) as e:
        store.accept("alice", "r1", fresh_id, b"a", intent)
    assert e.value.code == "NAMESPACE_EXPIRED"
    assert store.lookup_submission("bob", "r1", request_id)["kind"] == "unknown"


def test_duplicate_stop_does_not_touch_new_epoch(store, request_id):
    stop_id = request_id["namespace_id"] + ":stop1"
    first = store.record_stop("alice", "r1", stop_id, "base", 1)
    again = store.record_stop("alice", "r1", stop_id, "base", 9)
    assert first.created and not again.created
    assert again.snapshot["handle"]["control_epoch"] == 1
    with pytest.raises(SdkError):
        store.record_stop("alice", "r1", stop_id, "arm", 9)


def test_robot_partition(store, request_id, intent):
    first = store.accept("alice", "r1", request_id, b"a", intent)
    assert store.lookup_submission("alice", "r2", request_id)["kind"] == "unknown"
    assert store.lookup_submission("bob", "r1", request_id)["kind"] == "unknown"
    for principal, robot in [("bob", "r1"), ("alice", "r2")]:
        with pytest.raises(SdkError):
            store.accept(principal, robot, request_id, b"a", intent)
        with pytest.raises(SdkError):
            store.get_task(principal, robot, first.dispatch["task"]["task_id"])


def test_store_reopen_has_preallocated_backend_id(tmp_path, clock, intent):
    from robot_gateway.execution.store import TaskStore
    kwargs = dict(clock=clock, namespace_ttl_ns=2_000_000_000, history_ttl_ns=4_000_000_000, max_tasks=100)
    path = tmp_path / "reopen.sqlite"
    with TaskStore(path, **kwargs) as first:
        rid = {"namespace_id":first.issue_namespace("alice","r1"),"sequence":1}
        accepted = first.accept("alice","r1",rid,b"a",intent)
        task_id = accepted.dispatch["task"]["task_id"]
        assert accepted.dispatch["backend_goal_id"]
        assert first.mark_dispatch_possible(task_id)
    with TaskStore(path, **kwargs) as reopened:
        assert reopened.get_dispatch(task_id) == accepted.dispatch
        assert reopened.service_epoch != accepted.dispatch["task"]["service_epoch"]
        assert reopened.dispatch_state(task_id) == "possible"
        # Restart revokes namespaces; duplicate lookup remains, fresh acceptance fails.
        assert not reopened.accept("alice","r1",rid,b"a",intent).created
        with pytest.raises(SdkError):
            reopened.accept("alice","r1",dict(rid,sequence=2),b"a",intent)


def test_clock_rollback_revokes_namespace_permanently(store, clock, request_id, intent):
    clock.advance_ns(100)
    store.compact(clock.monotonic_ns())
    clock._now_ns = 1
    with pytest.raises(SdkError):
        store.accept("alice","r1",request_id,b"a",intent)
    clock.advance_ns(101)
    with pytest.raises(SdkError):
        store.accept("alice","r1",request_id,b"a",intent)


def test_dispatch_fence_is_not_stop_evidence(store, request_id, intent):
    accepted = store.accept("alice","r1",request_id,b"a",intent)
    task_id = accepted.dispatch["task"]["task_id"]
    assert store.fence_dispatch(task_id)
    assert not store.mark_dispatch_possible(task_id)
    assert store.dispatch_state(task_id) == "fenced"
    assert store.get_task("alice","r1",task_id)["stop_status"] == "unknown"


def test_schema_validation_before_accept(store, request_id, intent):
    intent["motion"]["x"] = float("nan")
    with pytest.raises(SdkError):
        store.accept("alice","r1",request_id,b"a",intent)
    assert store.lookup_submission("alice","r1",request_id)["kind"] == "unknown"


def test_capacity_and_transaction_failures_do_not_partially_accept(tmp_path, clock, intent):
    from robot_gateway.execution.store import TaskStore
    with TaskStore(tmp_path/"capacity.sqlite", clock=clock, namespace_ttl_ns=1000, history_ttl_ns=2000, max_tasks=1) as s:
        rid = {"namespace_id":s.issue_namespace("alice","r1"),"sequence":1}
        s.accept("alice","r1",rid,b"a",intent)
        other={"namespace_id":s.issue_namespace("alice","r2"),"sequence":1}
        with pytest.raises(SdkError) as e:
            s.accept("alice","r2",other,b"b",intent)
        assert e.value.code == "STORE_CAPACITY"
        assert s.lookup_submission("alice","r2",other)["kind"] == "unknown"


def test_model_gateway_records_use_native_types(intent):
    normalized = _native.validate_model("DispatchIntent", intent)
    assert normalized["control_epoch"] == 1
    with pytest.raises(SdkError):
        _native.validate_model("DispatchIntent", dict(intent, control_epoch=True))


@pytest.mark.parametrize("boundary", ["before", "after"])
def test_process_exit_at_commit_is_atomic(tmp_path, intent, boundary):
    path = tmp_path / "crash.sqlite"
    manifest = tmp_path / "request.json"
    script = r'''
import json, os, sys
from robot_gateway.execution.store import TaskStore
from open_robot_sdk.testing import FakeClock
s = TaskStore(sys.argv[1], clock=FakeClock(boot_id="test-boot"), namespace_ttl_ns=2000000000, history_ttl_ns=4000000000, max_tasks=100)
rid = {"namespace_id":s.issue_namespace("alice","r1"), "sequence":1}
with open(sys.argv[2],"w") as f:
    json.dump(rid,f)
if sys.argv[3] == "before":
    s._db.set_trace_callback(lambda sql: os._exit(17) if sql == "COMMIT" else None)
s.accept("alice","r1",rid,b"a",json.loads(sys.argv[4]))
os._exit(18)
'''
    result = subprocess.run([sys.executable, "-c", script, str(path), str(manifest), boundary, json.dumps(intent)], timeout=5)
    assert result.returncode == (17 if boundary == "before" else 18)
    from robot_gateway.execution.store import TaskStore
    from open_robot_sdk.testing import FakeClock
    with TaskStore(path, clock=FakeClock(boot_id="test-boot"), namespace_ttl_ns=2_000_000_000,
                   history_ttl_ns=4_000_000_000, max_tasks=100) as s:
        outcome = s.lookup_submission("alice","r1",json.loads(manifest.read_text()))
        assert outcome["kind"] == ("unknown" if boundary == "before" else "accepted")
        if boundary == "after":
            record = s.get_dispatch(outcome["value"]["task_id"])
            assert record["backend_goal_id"]
            assert record["task"] == outcome["value"]
        else:
            assert s._db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0
            assert s._db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0


def test_compaction_retains_live_namespace_tombstone(tmp_path, clock, intent):
    from robot_gateway.execution.store import TaskStore
    with TaskStore(tmp_path/"tombstone.sqlite", clock=clock, namespace_ttl_ns=2000, history_ttl_ns=100, max_tasks=10) as s:
        rid={"namespace_id":s.issue_namespace("alice","r1"),"sequence":1}
        first=s.accept("alice","r1",rid,b"a",intent)
        task=first.handle["task_id"]
        s.fence_dispatch(task)
        s.update_task(task,phase="cancelled",stop_status="not_executed",evidence={"kind":"not_executed","evidence":{"task_id":task,"control_epoch":1,"dispatch_fenced":True}})
        # Fixture represents a coordinator-retired resource; phase alone is not enough.
        with s._tx() as db:
            db.execute("UPDATE tasks SET released=1 WHERE task_id=?",(task,))
            db.execute("UPDATE resources SET task_id=NULL WHERE task_id=?",(task,))
        clock.advance_ns(101)
        s.compact(clock.monotonic_ns())
        duplicate=s.accept("alice","r1",rid,b"a",intent)
        assert not duplicate.created and duplicate.archived
        assert duplicate.handle == first.handle
        assert duplicate.dispatch is None
        with pytest.raises(SdkError):
            s.accept("alice","r1",rid,b"changed",intent)
        clock.advance_ns(2000)
        s.compact(clock.monotonic_ns())
        with pytest.raises(SdkError):
            s.accept("alice","r1",rid,b"a",intent)


def test_sqlite_failure_rolls_back_acceptance_and_marks_unhealthy(store, request_id, intent):
    store._db.execute("CREATE TRIGGER reject_insert BEFORE INSERT ON requests BEGIN SELECT RAISE(ABORT,'injected disk failure'); END")
    with pytest.raises(SdkError) as e:
        store.accept("alice","r1",request_id,b"a",intent)
    assert e.value.code == "STORE_UNAVAILABLE"
    assert not store.healthy
    assert store.lookup_submission("alice","r1",request_id)["kind"] == "unknown"
    assert store._db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0
    assert store._db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0


def test_second_writer_cannot_revoke_live_writer(tmp_path, clock, intent):
    from robot_gateway.execution.store import TaskStore
    kwargs = dict(clock=clock, namespace_ttl_ns=2000, history_ttl_ns=4000, max_tasks=10)
    path = tmp_path/"single.sqlite"
    with TaskStore(path, **kwargs) as s:
        rid={"namespace_id":s.issue_namespace("alice","r1"),"sequence":1}
        with pytest.raises(SdkError) as e:
            with TaskStore(path, **kwargs):
                pass
        assert e.value.code == "STORE_LOCKED"
        assert s.accept("alice","r1",rid,b"a",intent).created


def test_compaction_bounds_cancel_fence_and_reconciliation_history(store,clock,request_id,intent):
    accepted=store.accept("alice","r1",request_id,b"a",intent)
    task_id=accepted.handle["task_id"]
    goal=accepted.dispatch["backend_goal_id"]
    store.mark_dispatch_possible(task_id)
    store.record_cancel("alice",accepted.handle,"cancel-history")
    store.save_task_fence(task_id,dict(robot_id="r1",resource="base",backend_goal_id=goal,
        backend_instance="fake-nav",control_epoch=1,retired=True))
    fence=dict(robot_id="r1",resource="base",backend_instance="fake-nav",control_epoch=1,revoked=True)
    store.save_resource_fence(fence)
    store.record_reconciliation(task_id,dict(backend_goal_id=goal,backend_instance="fake-nav",control_epoch=1,phase="cancelled"),"test confirmed")
    evidence=dict(robot_id="r1",resource="base",control_epoch=1,source_id="fake-odom",
        sampled_at=dict(value_ns=0,clock_domain="test-boot",uncertainty_ns=0),
        confirmed_at=dict(value_ns=0,clock_domain="test-boot",uncertainty_ns=0),linear_speed_m_s=0.0,angular_speed_rad_s=0.0)
    # This low-level fixture represents an already-verified coordinator result.
    store.update_task(task_id,phase="cancelled",stop_status="confirmed",evidence=dict(kind="stopped",evidence=evidence))
    store.release_reservation(task_id)
    store.rearm_resource("r1","base",1)
    clock.advance_ns(5_000_000_000)
    store.compact(clock.monotonic_ns())
    for table in ("tasks","requests","cancels","task_fences","reconciliation","resource_fences"):
        assert store._db.execute("SELECT COUNT(*) FROM "+table).fetchone()[0]==0,table


def test_task_fence_ns_is_the_first_saved_retire_fence_of_this_boot(store, clock, request_id, intent):
    """C3 #41: a later settle pass reuses the task's saved retire fence (the time save_task_fence returned); a task
    never retired has none, and one saved in another boot is never reused."""
    accepted = store.accept("alice", "r1", request_id, b"a", intent)
    task_id = accepted.handle["task_id"]
    store.mark_dispatch_possible(task_id)
    assert store.task_fence_ns(task_id) is None
    receipt = dict(robot_id="r1", resource="base", backend_goal_id=accepted.dispatch["backend_goal_id"],
                   backend_instance="fake-nav", control_epoch=1, retired=True)
    first = store.save_task_fence(task_id, receipt)
    clock.advance_ns(1_000_000)
    assert store.task_fence_ns(task_id) == first == store.save_task_fence(task_id, receipt)
    store._db.execute("UPDATE task_fences SET boot_id='an-earlier-boot' WHERE task_id=?", (task_id,))
    assert store.task_fence_ns(task_id) is None
