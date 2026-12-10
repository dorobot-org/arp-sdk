"""Real SQLite durability tests for private /2 operations."""
import copy
import json
import os
import sqlite3
import subprocess
import sys

import pytest
from open_robot_sdk.errors import SdkError
from open_robot_sdk.testing import FakeClock
from robot_gateway.execution.fences import FenceRequest, FenceContext, RearmAttempt
from robot_gateway.execution.store import TaskStore

BINDING = dict(robot_id='r1', resource='base', boot_id='test-boot', backend_instance='nav',
               gate_instance='gate', driver_instance='driver', graph_id='graph')
SCOPE = dict(binding=BINDING, simulated=True, control_epoch='1')
KW = dict(namespace_ttl_ns=2000, history_ttl_ns=4000, max_tasks=100)


def ack(request, seq=1):
    r = request.value
    receipt = dict(robot_id=r['binding']['robot_id'], resource=r['binding']['resource'],
                   backend_instance=r['binding']['backend_instance'], control_epoch=r['control_epoch'])
    if r['kind'] == 'revoke':
        receipt['revoked'] = True
    else:
        receipt.update(backend_goal_id=r['backend_goal_id'], retired=True)
    return dict(request=r, fence_seq=str(seq), applied_fence_seq=str(seq), ack_at_ns='0', receipt=receipt)


def reserve(store, scope=SCOPE, revision=0):
    store.ensure_resource(scope['binding']['robot_id'], scope['binding']['resource'])
    return store.reserve_fence('revoke', scope, None, revision)


def attempt(store):
    store.ensure_resource('r1', 'base')
    return store.reserve_rearm(BINDING, simulated=True, expected_epoch=1, stop_revision=0,
        reason='offline', deadlines=dict(D_driver='100', D_gate='200', D_relay='300', D_provider='400'))


def test_same_operation_keeps_first_receipt(store, clock):
    r = reserve(store)
    assert isinstance(r, FenceRequest)
    context = store.confirm_fence(r, ack(r))
    clock.advance_ns(10)
    assert reserve(store) == r
    assert store.confirm_fence(r, ack(r)) == context
    assert context.value['receipt_ns'] == '0'
    value = r.value
    value['binding']['robot_id'] = 'changed'
    assert r.value['binding']['robot_id'] == 'r1'
    with pytest.raises((ValueError, SdkError)):
        store.confirm_fence(r, ack(r, 2))


def test_crash_after_ack_before_commit(tmp_path):
    path = tmp_path/'crash.sqlite'
    with TaskStore(path, clock=FakeClock(boot_id='test-boot'), **KW) as s:
        r = reserve(s)
    script = '''
import json,os,sys
from open_robot_sdk.testing import FakeClock
from robot_gateway.execution.store import TaskStore
from robot_gateway.execution.fences import FenceRequest
s=TaskStore(sys.argv[1],clock=FakeClock(boot_id='test-boot'),namespace_ttl_ns=2000,history_ttl_ns=4000,max_tasks=100)
s._db.set_trace_callback(lambda sql: os._exit(17) if sql == 'COMMIT' else None)
s.confirm_fence(FenceRequest(json.loads(sys.argv[2])),json.loads(sys.argv[3]))
'''
    child = subprocess.run([sys.executable, '-c', script, str(path), json.dumps(r.value), json.dumps(ack(r))], timeout=10)
    assert child.returncode == 17
    with TaskStore(path, clock=FakeClock(boot_id='test-boot', now_ns=20), **KW) as s:
        assert s.get_fence(r.value['operation_id']) is None
        assert reserve(s) == r
        context = s.confirm_fence(r, ack(r))
        assert context.value['receipt_ns'] == '20'
    with TaskStore(path, clock=FakeClock(boot_id='test-boot', now_ns=21), **KW) as s:
        assert s.get_fence(r.value['operation_id']) == context
        assert s.resource_status('r1', 'base')['latched']


def test_resources_partitioned(store):
    first = reserve(store)
    for robot, resource in [('r2', 'base'), ('r1', 'arm')]:
        scope = copy.deepcopy(SCOPE)
        scope['binding'].update(robot_id=robot, resource=resource)
        assert reserve(store, scope) != first
    assert store.allocate_health_sequence(BINDING) == 1
    assert store.allocate_health_sequence(BINDING) == 2
    assert store.allocate_health_sequence(dict(BINDING, resource='arm')) == 1


def test_restart_attempt_and_epoch_atomic(tmp_path, clock):
    path = tmp_path/'atomic.sqlite'
    with TaskStore(path, clock=clock, **KW) as s:
        a = attempt(s)
        assert a.value['new_epoch'] == '2'
        assert s.resource_status('r1', 'base')['control_epoch'] == '2'
        assert attempt(s) == a
        assert s.allocate_health_sequence(BINDING) == 1
    with TaskStore(path, clock=clock, **KW) as s:
        assert s.get_rearm(a.value['attempt_id']) == a
        assert s.rearm_status(a.value['attempt_id']) == 'aborted'
        assert s.resource_status('r1', 'base')['latched']
        assert s.allocate_health_sequence(BINDING) == 2
    with TaskStore(tmp_path/'fail.sqlite', clock=clock, **KW) as s:
        s.ensure_resource('r1', 'base')
        s._db.execute("CREATE TRIGGER reject_attempt BEFORE INSERT ON private_rearms BEGIN SELECT RAISE(ABORT,'disk full'); END")
        with pytest.raises(SdkError):
            attempt(s)
        assert s.resource_status('r1', 'base')['control_epoch'] == '1'
        assert s._db.execute('SELECT COUNT(*) FROM private_rearms').fetchone()[0] == 0


def test_old_boot_receipt_rejected(tmp_path):
    path = tmp_path/'boot.sqlite'
    with TaskStore(path, clock=FakeClock(boot_id='test-boot'), **KW) as s:
        r = reserve(s)
        s.confirm_fence(r, ack(r))
    with TaskStore(path, clock=FakeClock(boot_id='new-boot'), **KW) as s:
        with pytest.raises(SdkError):
            s.get_fence(r.value['operation_id'])
        with pytest.raises(SdkError):
            s.confirm_fence(r, ack(r))


def test_migrate_v3_latches_unproven_fences(tmp_path, clock):
    from robot_gateway.execution.store import _SCHEMA
    path = tmp_path/'v3.sqlite'
    db = sqlite3.connect(path)
    db.executescript(_SCHEMA)
    db.execute("INSERT INTO resources VALUES ('r1','base','1',NULL,0,'','0')")
    db.execute("INSERT INTO resource_fences VALUES ('r1','base','1',?, '0')", (json.dumps(dict(
        robot_id='r1', resource='base', backend_instance='nav', control_epoch=1, revoked=True)),))
    db.commit()
    db.close()
    with TaskStore(path, clock=clock, **KW) as s:
        assert s._db.execute('PRAGMA user_version').fetchone()[0] == 6   # v3 -> v4 (fences) -> v5 (controller slot) -> v6 (task v2)
        assert s.resource_status('r1','base')['latched']
        assert s._db.execute('SELECT COUNT(*) FROM resource_fences').fetchone()[0] == 1
        assert s._db.execute('SELECT COUNT(*) FROM private_fences').fetchone()[0] == 0


def test_superseded_notification_advances_revision_once(store):
    r = reserve(store)
    context = store.confirm_fence(r, ack(r))
    a = attempt(store)
    summary = dict(binding=BINDING, simulated=True, requested_operation_id=r.value['operation_id'],
                   current_operation_id='local-stop', current_fence_seq='2', ack_pending=True)
    replacement = store.supersede_fence(context, summary)
    assert replacement.value['kind'] == 'revoke'
    assert replacement.value['control_epoch'] == '2'
    assert replacement.value['stop_revision'] == '1'
    assert store.resource_status('r1','base')['latched']
    assert store.rearm_status(a.value['attempt_id']) == 'aborted'
    assert store.supersede_fence(context, summary) == replacement
    assert store.resource_status('r1','base')['stop_revision'] == '1'
    assert store.get_fence(r.value['operation_id']) == context
    with pytest.raises((ValueError, SdkError)):
        store.supersede_fence(context, dict(summary, current_fence_seq='1'))


def test_retry_keeps_attempt_deadlines_and_stop_blocks_completion(store):
    a = attempt(store)
    retry = store.reserve_rearm(BINDING, simulated=True, expected_epoch=1, stop_revision=0,
        reason='offline', deadlines=dict(D_driver='500',D_gate='600',D_relay='700',D_provider='800'))
    assert retry == a
    store.latch_resource('r1', 'base', 'stop')
    with pytest.raises(SdkError):
        store.complete_rearm(a)
    assert store.resource_status('r1', 'base')['latched']


def test_complete_rearm_requires_exact_pending_attempt(store):
    a = attempt(store)
    store.complete_rearm(a)
    assert store.rearm_status(a.value['attempt_id']) == 'completed'
    assert not store.resource_status('r1','base')['latched']
    with pytest.raises(SdkError):
        store.complete_rearm(a)


def test_capacity_does_not_evict_safety_history(store):
    store.max_tasks = 1
    first = reserve(store)
    for i in range(1,8):
        scope = copy.deepcopy(SCOPE)
        scope['binding']['resource'] = f'base-{i}'
        reserve(store, scope)
    scope = copy.deepcopy(SCOPE)
    scope['binding']['resource'] = 'overflow'
    with pytest.raises(SdkError) as error:
        reserve(store, scope)
    assert error.value.code == 'STORE_CAPACITY'
    assert reserve(store) == first


def test_superseded_transaction_failure_preserves_revision_and_attempt(store):
    r = reserve(store)
    context = store.confirm_fence(r, ack(r))
    a = attempt(store)
    store._db.execute("CREATE TRIGGER reject_superseded BEFORE INSERT ON private_superseded BEGIN SELECT RAISE(ABORT,'disk full'); END")
    with pytest.raises(SdkError):
        store.supersede_fence(context, dict(binding=BINDING,simulated=True,
            requested_operation_id=r.value['operation_id'],current_operation_id='local',current_fence_seq='2',ack_pending=True))
    assert store.resource_status('r1','base')['stop_revision'] == '0'
    assert store.rearm_status(a.value['attempt_id']) == 'pending'
    assert store._db.execute('SELECT COUNT(*) FROM private_fences').fetchone()[0] == 1


def test_unconfirmed_operation_can_be_superseded_without_inventing_ack(store):
    r=reserve(store)
    summary=dict(binding=BINDING,simulated=True,requested_operation_id=r.value['operation_id'],
                 current_operation_id='local-after-lost-ack',current_fence_seq='2',ack_pending=True)
    replacement=store.supersede_fence(r,summary)
    assert replacement.value['operation_id']!=r.value['operation_id']
    assert store.get_fence(r.value['operation_id']) is None
    assert store.supersede_fence(r,summary)==replacement
