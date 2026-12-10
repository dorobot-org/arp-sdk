"""The actual SDK coordinator/store with the pipe-composed /2 provider."""
import asyncio
import json
import os
from pathlib import Path
import sys
import pytest
NAV=Path(os.environ['DORA_NAV_ROOT'])
sys.path[:0]=[str(NAV/'tests/execution_v2'),str(Path(__file__).resolve().parents[2])]
from composed import Composed
from finalize_manifest import validate

@pytest.fixture(scope="session",autouse=True)
def pinned_inputs():
    validate()
from robot_gateway.providers.nav import NavProvider
from robot_gateway.providers.nav_execution import raise_reply_error
from robot_gateway.execution.store import TaskStore
from robot_gateway.execution.sessions import ExecutionSessions,RecoveryLimits
from robot_gateway.execution.supervisor import Supervisor
from robot_gateway.execution.coordinator import ExecutionCoordinator
from robot_gateway.policy import Policy,Grant
from robot_gateway.authz import ExecutionAuthContext,Principal
from open_robot_sdk.errors import SdkError

class Rpc:
    def __init__(self,system):self.system=system
    async def call(self,op,params=None):
        reply=self.system.rpc(op,params)
        if not reply['ok']:raise_reply_error(reply)
        return reply['value']

def auth():return ExecutionAuthContext(Principal('alice'))

def coordinator(store,s,p):
    sessions=ExecutionSessions(store,clock=s,policy=Policy([Grant('alice','r',verb_allow=('execution.*',))]),resources={('r','base'):s.instances['navcmd']},session_timeout_ns=300_000_000,heartbeat_interval_ns=80_000_000,recovery_limits=RecoveryLimits(.01,.01,20_000_000,100_000_000))
    definition=dict(robot_id='r',definition_version='offline-v2',backend_versions={'nav':'offline'},operations=[dict(name='move_to',description='Map waypoint',input_schema={},result_schema={},observation_policy='static_target',required_permissions=['execution.move_to'])],frames=['map'],units={'position':'m','angle':'rad'},static_limits=dict(linear_speed_m_s=.4,angular_speed_rad_s=.16))
    return ExecutionCoordinator(sessions,Supervisor(sessions,gate_lease_ns=80_000_000,renewal_period_ns=30_000_000),providers={('r','base'):p},definitions={'r':definition},max_state_age_ns=100_000_000,provider_timeout_s=2.)

async def recover(c,s):
    # Each pending result remains latched. Retry the same durable operation;
    # only virtual sensors advance, never fabrication of a fence/stop reply.
    for _ in range(8):
        epoch=int(c.store.resource_status('r','base')['control_epoch'])
        try:return await c.rearm(auth(),'r','base',epoch,'offline recovery')
        except SdkError as e:
            assert e.code in ('STOP_PENDING','RECOVERY_UNPROVEN'),e
            assert c.store.resource_status('r','base')['latched']
            s.advance()
    raise AssertionError('recovery did not converge')

def test_durable_coordinator_uses_actual_driver_ack_and_window(tmp_path):
    async def run():
        with Composed() as s:
            s.start()
            with TaskStore(tmp_path/'tasks.sqlite',clock=s,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
                p=await NavProvider.connect(s.overlay['gateway'],clock=s,rpc=Rpc(s));c=coordinator(store,s,p)
                await recover(c,s)
                assert not store.resource_status('r','base')['latched']
                assert s.state['armed']
                row=store._db.execute('SELECT context FROM private_fences WHERE context IS NOT NULL').fetchone()
                context=json.loads(row[0]);assert context['ack']['request']['binding']['driver_instance']==s.instances['chassis']
                assert int(context['ack']['ack_at_ns'])<=int(context['receipt_ns'])
                state=await p.read_verified_state();assert state.state['frame']=='map'
                session=c.sessions.claim(auth(),c.sessions.open(auth(),'r','base')['session_id'])
                motion=dict(frame='map',x=1.,y=0.,yaw=None,mode='static_target',observation=None,limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.15),budget_ns=1_000_000_000,valid_until=None)
                accepted=await c.submit(auth(),'r',session_id=session['session_id'],control_epoch=session['control_epoch'],request_id=dict(namespace_id=session['namespace_id'],sequence=1),definition_version='offline-v2',resource='base',motion=motion)
                assert accepted['kind']=='accepted';await c.drain()
                await c.cancel(auth(),accepted['value'],'cancel')
                for _ in range(6):s.advance();await c.poll()
                assert c.get_task(auth(),accepted['value'])['phase']=='cancelled'
                assert c.get_task(auth(),accepted['value'])['stop_status']=='confirmed'
                old_lease=next(e['event'][2]['params'] for e in s.trace if e.get('event',[None])[0]=='gate' and len(e['event'])>2 and isinstance(e['event'][2],dict) and e['event'][2].get('op')=='renew')
                second=await c.submit(auth(),'r',session_id=session['session_id'],control_epoch=session['control_epoch'],request_id=dict(namespace_id=session['namespace_id'],sequence=2),definition_version='offline-v2',resource='base',motion=motion)
                await c.drain()
                assert s.state['armed'] and s.state['reason']=='lease'
                delayed=dict(old_lease,sequence=str(int(old_lease['sequence'])+1),valid_until_ns=str(s.now+20_000_000))
                assert not s.rpc('renew',delayed)['ok']
                assert s.state['armed'] and s.state['reason']=='lease'

    asyncio.run(run())


def test_backend_supersession_converges_with_durable_replacement(tmp_path):
    async def run():
        with Composed() as s:
            s.start()
            with TaskStore(tmp_path/'tasks.sqlite',clock=s,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
                p=await NavProvider.connect(s.overlay['gateway'],clock=s,rpc=Rpc(s));c=coordinator(store,s,p);key=('r','base')
                a=c._reserve_private(key,1);await c._private_fence(key,a)
                s.fence('backend-B');s.advance(4)
                with pytest.raises(SdkError):await c._private_stop(key,a)
                assert store.resource_status(*key)['latched']
                count=store._db.execute('SELECT count(*) FROM private_superseded').fetchone()[0]
                revision=store.resource_status(*key)['stop_revision']
                s.advance(4)
                verified,stopped=await c._private_stop(key,a)
                assert verified.context.request.value['operation_id']!=a.value['operation_id']
                assert stopped.context==verified.context
                assert store._db.execute('SELECT count(*) FROM private_superseded').fetchone()[0]==count
                assert store.resource_status(*key)['stop_revision']==revision
                # A late failed withdrawal for A must not leave health held once
                # this exact request's already-durable replacement C is proven.
                with pytest.raises(SdkError):await c._private_fence(key,a)
                await c._private_stop(key,a)
                assert not c._health_holds[key]

    asyncio.run(run())


def test_gateway_restart_stays_latched_until_new_stop_window(tmp_path):
    async def run():
        with Composed() as s:
            s.start();path=tmp_path/'tasks.sqlite'
            def open_store():return TaskStore(path,clock=s,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100)
            with open_store() as store:
                p=await NavProvider.connect(s.overlay['gateway'],clock=s,rpc=Rpc(s));c=coordinator(store,s,p)
                await recover(c,s);assert s.state['armed']
                old_epoch=store.resource_status('r','base')['control_epoch']
            with open_store() as store:
                assert store.resource_status('r','base')['latched']
                p=await NavProvider.connect(s.overlay['gateway'],clock=s,rpc=Rpc(s));c=coordinator(store,s,p)
                await c.poll();assert store.resource_status('r','base')['latched']
                s.advance(4);await c.poll()
                assert store.resource_status('r','base')['latched']
                assert not s.state['armed']
                assert int(store.resource_status('r','base')['control_epoch'])>=int(old_epoch)
    asyncio.run(run())


def test_selective_withdrawal_loss_cannot_keep_real_idle_backend_armed(tmp_path):
    async def run():
        with Composed() as s:
            s.start()
            with TaskStore(tmp_path/'tasks.sqlite',clock=s,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
                rpc=Rpc(s);p=await NavProvider.connect(s.overlay['gateway'],clock=s,rpc=rpc);c=coordinator(store,s,p)
                await recover(c,s);assert s.state['armed']
                original=rpc.call;health=[]
                async def selective(op,params=None):
                    if op=='revoke':raise TimeoutError('lost withdrawal')
                    if op=='health':health.append(params)
                    return await original(op,params)
                rpc.call=selective
                namespace=c.sessions.open(auth(),'r','base')['namespace_id']
                await c.stop(auth(),'r','base',namespace+':stop')
                for _ in range(40):s.advance();await c.poll()
                assert not health and not s.state['armed']
                assert store.resource_status('r','base')['latched']
    asyncio.run(run())


class InterleavedRpc(Rpc):
    """Each call yields between hops, so concurrent coordinator requests reach the gate in turn, as datagrams do.
    hold_driver: driver events are lost until that many fence requests have been sent (retries recover them)."""
    def __init__(self,system,hold_driver=0):super().__init__(system);self.hold_driver=hold_driver;self.fences=0
    async def call(self,op,params=None):
        s=self.system
        if op in ('revoke','retire'):
            self.fences+=1
            if self.fences>self.hold_driver:s.blocked.discard('chassis')
        rid=s.begin(op,params or {})
        for _ in range(30):
            if rid in s.replies:
                reply=s.replies.pop(rid)
                if not reply['ok']:raise_reply_error(reply)
                return reply['value']
            await asyncio.sleep(0);s.advance()
        raise AssertionError('no RPC reply')


@pytest.mark.parametrize('hold_driver',[0,2])
def test_retirement_crossed_by_a_concurrent_revoke_releases_health(tmp_path,hold_driver):
    # Orin P4B shakedown 9 relocalization_reset: the task retirement was pending at the gate when the supervisor's
    # revoke replaced it. The gate never answered the retirement, the provider timed out and its health hold never
    # cleared, so health expired and the recovery rearm was refused. hold_driver=2: the crossing revoke is itself
    # still pending when the coordinator's replacement for the retirement reaches the gate.
    async def run():
        with Composed() as s:
            s.start()
            with TaskStore(tmp_path/'tasks.sqlite',clock=s,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
                rpc=Rpc(s);p=await NavProvider.connect(s.overlay['gateway'],clock=s,rpc=rpc);c=coordinator(store,s,p);key=('r','base')
                await recover(c,s);assert s.state['armed']
                session=c.sessions.claim(auth(),c.sessions.open(auth(),'r','base')['session_id'])
                motion=dict(frame='map',x=1.,y=0.,yaw=None,mode='static_target',observation=None,limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.15),budget_ns=1_000_000_000,valid_until=None)
                accepted=await c.submit(auth(),'r',session_id=session['session_id'],control_epoch=session['control_epoch'],request_id=dict(namespace_id=session['namespace_id'],sequence=1),definition_version='offline-v2',resource='base',motion=motion)
                assert accepted['kind']=='accepted';await c.drain()
                task_id=accepted['value']['task_id']
                with c.sessions.lock:c.sessions.queue_revoke(c.sessions.resource(*key),'localization_invalid')
                actions=c.supervisor.tick();assert any(a['kind']=='revoke' for a in actions)
                record=store.internal_task(task_id)['dispatch']
                retire=c._reserve_private(key,record['control_epoch'],record);s.drop_command=retire.value['operation_id']
                if hold_driver:s.blocked.add('chassis')
                rpc.call=InterleavedRpc(s,hold_driver).call
                await asyncio.gather(c._settle_task(task_id),c._send_actions(actions))
                assert ('command',retire.value['operation_id']) in s.lost
                s.blocked.discard('chassis');rpc.call=Rpc(s).call
                await recover(c,s);assert s.state['armed']
                assert not c._health_holds[key]
                health=[];original=rpc.call
                async def watch(op,params=None):
                    if op=='health':health.append(params)
                    return await original(op,params)
                rpc.call=watch
                for _ in range(12):s.advance();await c.poll()
                assert health
    asyncio.run(run())
