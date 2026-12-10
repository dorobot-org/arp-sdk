"""/2 provider and real coordinator/store with only an in-process RPC fake."""
import asyncio
import copy
import hashlib
import json
import pytest
from open_robot_sdk.errors import SdkError
from robot_gateway.providers.nav import NavProvider
from robot_gateway.execution.fences import FenceContext
from .test_fence_store import BINDING, SCOPE, ack
from .test_nav_source import source_profile
from .test_coordinator import make_service, auth

CAPS=['execution.feedback/2','execution.arm_ack/2','execution.command_fence/2','execution.mode/1']
ROSTER=dict(gate='gate',driver='driver',navcmd='nav',**{'simulated-localization':'f1','odom':'odom1','correction':'correction1'})
MANIFEST=dict(v=1,simulated=True,timeout_ns='1000',nodes={},edges=[])

def digest(x):return hashlib.sha256(json.dumps(x,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def profile_v2():
    p=source_profile();p['versions']['nav_api']='nav-exec/2'
    for policy in p['source_validation']['policy'].values():policy['bindings']['navcmd']='nav'
    p['execution']=dict(manifest_sha256=digest(MANIFEST),capabilities=CAPS,gate_source='gate',driver_source='driver',backend_source='navcmd',
        health_ttl_ns=100_000_000,rearm_budgets_ns=dict(driver=50_000_000,gate=70_000_000,relay=90_000_000,provider=110_000_000),
        window=dict(window_ns=20_000_000,stop_linear=.01,stop_angular=.01,sources={role:dict(source_id=role,source_instance='driver' if role!='yaw_motion' else 'imu',max_age_ns=50_000_000,max_gap_ns=30_000_000,error_bound=0.) for role in ['system','linear_motion','yaw_motion']}))
    return p


def stamp(t):return dict(value_ns=str(t),uncertainty_ns='0',clock_domain='test-boot')

class Rpc:
    def __init__(self,clock,store):
        self.clock,self.store=clock,store;self.calls=[];self.binding=copy.deepcopy(BINDING)
        self.description=dict(protocol='nav-exec/2',binding=self.binding,simulated=True,source_ready=True,ready=True,restart_required=False,
            source_protocol='nav-source/1',manifest=MANIFEST,roster=ROSTER,roster_sha256=digest(ROSTER),capabilities=CAPS,control_epoch='1',armed=False)
        self.acks={};self.bad_start=False;self.unknown_arm=False;self.wait_arm=False;self.arm_received=asyncio.Event();self.superseded=None
    async def call(self,op,params=None):
        p=params or {};self.calls.append((op,copy.deepcopy(p)))
        if op=='describe':return copy.deepcopy(self.description)
        if op in ('revoke','retire'):
            from robot_gateway.execution.fences import FenceRequest
            # Persistence must precede sending any fence.
            row=self.store._db.execute('SELECT request FROM private_fences WHERE operation_id=?',(p['operation_id'],)).fetchone()
            assert row and json.loads(row[0])==p
            if p['operation_id'] not in self.acks:
                self.acks[p['operation_id']]=ack(FenceRequest(p),len(self.acks)+1)
                self.acks[p['operation_id']]['ack_at_ns']=str(self.clock.monotonic_ns())
            return copy.deepcopy(self.acks[p['operation_id']])
        if op=='evidence':
            if self.superseded:
                e=SdkError('superseded');e.code='FENCE_SUPERSEDED';e.summary=self.superseded;raise e
            start=int(p['receipt_ns']) + (0 if self.bad_start else 1)
            end=start+20_000_000
            self.clock._now_ns=max(self.clock.monotonic_ns(),end)
            r=p['ack']['request'];roles={}
            for role in ('system','linear_motion','yaw_motion'):
                roles[role]=dict(source_id=role,source_instance='driver' if role!='yaw_motion' else 'imu',first_seq='1',last_seq='2',first_timestamp=stamp(start),last_timestamp=stamp(end),max_gap_ns='20000000',max_speed=0.)
            return dict(v=2,binding=self.binding,simulated=True,fence=p,roles=roles,
                evidence=dict(robot_id='r1',resource='base',control_epoch=r['control_epoch'],source_id='simulated-encoder',sampled_at=stamp(start),confirmed_at=stamp(end),linear_speed_m_s=0.,angular_speed_rad_s=0.))
        if op=='rearm':
            a=p['attempt'];assert self.store.get_rearm(a['attempt_id']).value==a
            assert self.store.resource_status('r1','base')['control_epoch']==a['new_epoch']
            self.arm_received.set()
            if self.wait_arm:await asyncio.Event().wait()
            if self.unknown_arm:raise TimeoutError('lost final reply')
            return dict(binding=self.binding,simulated=True,bound=True,armed=True,control_epoch=a['new_epoch'],attempt_id=a['attempt_id'])
        if op=='state':return dict(binding=self.binding,simulated=True,bound=True,armed=False,control_epoch='1')
        if op in ('health','renew'):return None
        if op=='cancel':return None  # legacy planner cleanup; its reply is not a fence
        raise AssertionError(op)

async def service(store,clock):
    rpc=Rpc(clock,store);p=await NavProvider.connect(profile_v2(),clock=clock,rpc=rpc)
    c,_=make_service(store,clock,p)
    # Fixture's backend matches the /2 negotiated identity.
    c.sessions.resource('r1','base').backend_instance='nav'
    return c,p,rpc


def test_no_release_with_old_window_start(store,clock):
    async def run():
        c,p,rpc=await service(store,clock);rpc.bad_start=True
        with pytest.raises(SdkError):await c.rearm(auth(),'r1','base',1,'test')
        assert store.resource_status('r1','base')['latched']
        assert not any(op=='rearm' for op,_ in rpc.calls)
    asyncio.run(run())


def test_rearm_unknown_revokes_reserved_epoch(store,clock):
    async def run():
        c,p,rpc=await service(store,clock);rpc.unknown_arm=True
        with pytest.raises(SdkError):await c.rearm(auth(),'r1','base',1,'test')
        assert store.resource_status('r1','base')['control_epoch']=='2'
        assert store.resource_status('r1','base')['latched']
        assert any(op=='revoke' and x['control_epoch']=='2' for op,x in rpc.calls)
    asyncio.run(run())


def test_cancelled_rearm_revokes_reserved_epoch(store,clock):
    async def run():
        c,p,rpc=await service(store,clock);rpc.wait_arm=True
        task=asyncio.create_task(c.rearm(auth(),'r1','base',1,'test'))
        await asyncio.wait_for(rpc.arm_received.wait(),2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
        assert any(op=='revoke' and x['control_epoch']=='2' for op,x in rpc.calls)
        assert store.resource_status('r1','base')['latched']
    asyncio.run(run())


def test_changed_roster_requires_restart(store,clock):
    async def run():
        c,p,rpc=await service(store,clock)
        rpc.description['roster']=dict(ROSTER,driver='changed')
        rpc.description['roster_sha256']=digest(rpc.description['roster'])
        with pytest.raises(SdkError):await p.health(dict(binding=BINDING,simulated=True,sequence='1',issued_at_ns='0',valid_until_ns='100'))
    asyncio.run(run())


def test_source_startup_is_not_ready_until_all_peers_active(store,clock):
    async def run():
        rpc=Rpc(clock,store);rpc.description['source_ready']=False
        with pytest.raises(SdkError) as e:await NavProvider.connect(profile_v2(),clock=clock,rpc=rpc)
        assert e.value.code=='BACKEND_NOT_READY'
    asyncio.run(run())


def test_two_resources_do_not_share_latest_fence(store,clock):
    async def run():
        c,p,rpc=await service(store,clock)
        store.ensure_resource('r1','base')
        r=store.reserve_fence('revoke',SCOPE,None,0)
        verified=await p.revoke('base',1,fence_request=r)
        context=store.confirm_fence(r,verified.context.value['ack'])
        bad=context.value;bad['ack']['request']['binding']['resource']='arm';bad['ack']['receipt']['resource']='arm'
        with pytest.raises(SdkError):await p.read_evidence('base',fence=FenceContext(bad))
        assert not any(op=='evidence' for op,_ in rpc.calls)
    asyncio.run(run())


def test_gateway_restart_reuses_operation_not_authority(tmp_path,clock):
    from robot_gateway.execution.store import TaskStore
    from .test_fence_store import KW
    async def run():
        path=tmp_path/'restart.sqlite'
        with TaskStore(path,clock=clock,**KW) as store:
            c,p,rpc=await service(store,clock)
            proof=await c._scope_proof(('r1','base'),1)
            operation=proof['context'].request.value['operation_id']
            context=proof['context']
        with TaskStore(path,clock=clock,**KW) as store:
            c,p,rpc=await service(store,clock)
            rpc.acks[operation]=context.value['ack']
            proof=await c._scope_proof(('r1','base'),1)
            assert proof['context']==context
            assert store.resource_status('r1','base')['latched']
            assert not any(op=='rearm' for op,_ in rpc.calls)
    asyncio.run(run())


def test_local_fence_supersedes_task_retire_then_recovers(store,clock,intent):
    async def run():
        c,p,rpc=await service(store,clock)
        intent['backend_instance']='nav'
        ns=store.issue_namespace('alice','r1')
        record=store.accept('alice','r1',dict(namespace_id=ns,sequence=1),b'test',intent).dispatch
        task=record['task']['task_id']
        store.mark_dispatch_possible(task)
        store.update_task(task,phase='cancelled',stop_status='stopping')
        old=rpc.call
        notification=None
        async def call(op,params=None):
            nonlocal notification
            if op=='evidence' and params['ack']['request']['kind']=='retire':
                r=params['ack']['request']
                notification=dict(binding=BINDING,simulated=True,requested_operation_id=r['operation_id'],current_operation_id='local-fault',current_fence_seq='2',ack_pending=True)
                e=SdkError('superseded');e.code='FENCE_SUPERSEDED';e.summary=notification;raise e
            return await old(op,params)
        rpc.call=call
        await c._settle_task(task)
        assert notification
        assert store.resource_status('r1','base')['stop_revision']=='1'
        assert store.resource_status('r1','base')['latched']
        assert store.internal_task(task)['snapshot']['stop_status']=='confirmed'
        assert store.resource_status('r1','base')['task_id']==task
        assert any(op=='revoke' for op,_ in rpc.calls)
    asyncio.run(run())


def test_rearm_issues_health_before_prepare(store,clock):
    async def run():
        c,p,rpc=await service(store,clock)
        await c.rearm(auth(),'r1','base',1,'test')
        operations=[op for op,_ in rpc.calls]
        assert 'health' in operations and operations.index('health')<operations.index('rearm')
    asyncio.run(run())


def test_roster_must_bind_all_selected_source_policies(store,clock):
    async def run():
        rpc=Rpc(clock,store)
        cfg=profile_v2();cfg['source_validation']['policy']['pose']['bindings']['odom']='wrong-instance'
        with pytest.raises((ValueError,SdkError)):await NavProvider.connect(cfg,clock=clock,rpc=rpc)
    asyncio.run(run())


def test_rearm_query_cannot_treat_recorded_success_as_current_authority(store,clock):
    from .test_fence_store import attempt
    async def run():
        c,p,rpc=await service(store,clock);a=attempt(store)
        old=rpc.call
        async def call(op,params=None):
            if op=='state':
                return dict(attempt_id=a.value['attempt_id'],pending=False,
                    recorded=dict(binding=BINDING,simulated=True,armed=True,control_epoch='2'),
                    current=dict(binding=BINDING,simulated=True,armed=False,control_epoch='2'))
            return await old(op,params)
        rpc.call=call
        result=await p.query_rearm(a)
        assert result['recorded']['armed'] and not result['current']['armed']
        assert store.resource_status('r1','base')['latched']
    asyncio.run(run())


def test_new_stop_revision_during_evidence_cannot_borrow_old_proof(store,clock):
    async def run():
        c,p,rpc=await service(store,clock);old=rpc.call
        async def call(op,params=None):
            result=await old(op,params)
            if op=='evidence':
                with store._tx() as db:db.execute("UPDATE resources SET stop_revision='1'")
            return result
        rpc.call=call
        proof=await c._scope_proof(('r1','base'),1)
        with pytest.raises(SdkError):c._confirm_scope(('r1','base'),1,proof)
    asyncio.run(run())


def test_health_failure_does_not_send_prepare(store,clock):
    async def run():
        c,p,rpc=await service(store,clock);old=rpc.call
        async def call(op,params=None):
            if op=='health':raise TimeoutError('health unknown')
            return await old(op,params)
        rpc.call=call
        with pytest.raises(SdkError):await c.rearm(auth(),'r1','base',1,'test')
        assert not any(op=='rearm' for op,_ in rpc.calls)
    asyncio.run(run())


def test_rendered_templates_bind_only_declared_sources_from_roster(store,clock):
    async def run():
        rpc=Rpc(clock,store);cfg=profile_v2()
        rpc.description['roster']=dict(ROSTER,system='driver',linear_motion='driver',yaw_motion='imu')
        rpc.description['roster_sha256']=digest(rpc.description['roster'])
        for policy in cfg['source_validation']['policy'].values():
            policy['bindings']={key:None for key in policy['bindings']}
        for role in cfg['execution']['window']['sources'].values():role['source_instance']=None
        p=await NavProvider.connect(cfg,clock=clock,rpc=rpc)
        assert p.source_validation['policy']['pose']['bindings']['odom']=='odom1'
        assert p.profile['execution']['window']['sources']['system']['source_instance']=='driver'
        assert 'gate' not in p.source_validation['policy']['pose']['bindings']
    asyncio.run(run())


def test_failed_withdrawal_suppresses_only_that_resources_health(store,clock):
    async def run():
        c,p,rpc=await service(store,clock)
        await c.rearm(auth(),'r1','base',1,'test')
        original=rpc.call
        async def selective(op,params=None):
            if op=='revoke':raise TimeoutError('withdrawal lost')
            return await original(op,params)
        rpc.call=selective;rpc.calls.clear()
        namespace=c.sessions.open(auth(),'r1','base')['namespace_id']
        await c.stop(auth(),'r1','base',namespace+':explicit-stop')
        for _ in range(5):clock.advance_ns(100_000_000);await c.poll()
        assert not any(op=='health' for op,_ in rpc.calls)
        # Unrelated providers remain healthy; the hold is keyed by resource.
        import types
        sent=[]
        c.providers[('other','base')]=types.SimpleNamespace(protocol='nav-exec/2',profile={'simulation':True,'execution':{'health_ttl_ns':100_000_000}},binding=dict(BINDING,robot_id='other'))
        async def health(value):sent.append(value)
        c.providers[('other','base')].health=health
        await c._send_health();assert sent
        del c.providers[('other','base')]
        rpc.call=original
        await c.poll();clock.advance_ns(100_000_000);await c.poll()
        assert any(op=='health' for op,_ in rpc.calls)
    asyncio.run(run())


def test_cancel_retires_before_the_legacy_planner_cancel_and_stays_armed(store,clock,intent):
    # Orin P4A shakedown old_task_after_successor; user decision 2026-12-04. The legacy cancel
    # sent first made the gate retire the target under its own fence, so this retire got
    # STALE_TARGET, then FENCE_SUPERSEDED, and the resource latched (successor: NO_CONTROL).
    async def run():
        c,p,rpc=await service(store,clock)
        await c.rearm(auth(),'r1','base',1,'test');assert not store.resource_status('r1','base')['latched'];mark=len(rpc.calls)
        intent['backend_instance']='nav';intent['control_epoch']=2
        who=auth().identity;ns=store.issue_namespace(who,'r1')
        accepted=store.accept(who,'r1',dict(namespace_id=ns,sequence=1),b'test',intent)
        task=accepted.dispatch['task']['task_id'];store.mark_dispatch_possible(task)
        result=await c.cancel(auth(),accepted.handle,'cancel-1')
        order=[op for op,_ in rpc.calls[mark:] if op in ('retire','revoke','cancel')]
        assert order==['retire','cancel'],order
        retire=next(x for op,x in rpc.calls[mark:] if op=='retire')
        assert (retire['task_id'],retire['backend_goal_id'])==(task,accepted.dispatch['backend_goal_id'])
        assert not store.resource_status('r1','base')['latched']
        assert (result['phase'],result['stop_status'])==('cancelled','confirmed'),result
    asyncio.run(run())


def test_superseded_withdrawal_hold_waits_for_a_later_confirmed_revoke(store,clock):
    # Orin P4B shakedown 9 relocalization_reset: a fence the gate reports superseded is never acknowledged. Its health
    # hold waits for a confirmed revoke at or after the fence that superseded it, in either arrival order; an earlier
    # revoke, a retire, or a revoke of another gate binding (whose fence_seq restarted) is not enough.
    from robot_gateway.execution.fences import FenceContext as Context,VerifiedFence
    async def run():
        c,p,rpc=await service(store,clock);key=('r1','base');original=rpc.call;superseded={}
        async def call(op,params=None):
            if op in ('revoke','retire') and params['operation_id'] in superseded:
                e=SdkError('superseded');e.code='FENCE_SUPERSEDED'
                e.summary=dict(binding=rpc.binding,simulated=True,requested_operation_id=params['operation_id'],current_operation_id='newer',
                               current_fence_seq=str(superseded[params['operation_id']]),ack_pending=True)
                raise e
            return await original(op,params)
        rpc.call=call
        def revoke(revision,seq):
            with store._tx() as db:db.execute("UPDATE resources SET stop_revision=? WHERE robot_id='r1' AND resource='base'",(str(revision),))
            r=store.reserve_fence('revoke',p.fence_scope(1),None,revision)
            rpc.acks[r.value['operation_id']]=dict(ack(r,seq),ack_at_ns=str(clock.monotonic_ns()));return r
        x=c._reserve_private(key,1);superseded[x.value['operation_id']]=5
        with pytest.raises(SdkError) as error:await c._private_fence(key,x)
        assert error.value.code=='FENCE_SUPERSEDED' and c._health_holds[key]=={x.value['operation_id']}
        retire=store.reserve_fence('retire',p.fence_scope(1),dict(task_id='t',backend_goal_id='g'),0)
        async def confirmed_retire(record,*,fence_request):
            return VerifiedFence(Context(dict(ack=dict(ack(fence_request,6),ack_at_ns='0'),receipt_ns='0',receipt_boot_id='test-boot')))
        p.retire=confirmed_retire
        await c._private_fence(key,retire)
        assert c._health_holds[key]=={x.value['operation_id']}
        await c._private_fence(key,revoke(1,4))
        assert c._health_holds[key]=={x.value['operation_id']}
        await c._private_fence(key,revoke(2,5))
        assert not c._health_holds[key]
        late=revoke(3,7);superseded[late.value['operation_id']]=6
        await c._private_fence(key,revoke(4,8))
        with pytest.raises(SdkError):await c._private_fence(key,late)
        assert not c._health_holds[key]
        restarted=dict(rpc.binding,gate_instance='gate-2')
        c._health_holds[key].add('after-restart');c._hold_until_revoked(key,'after-restart',restarted,3)
        assert c._health_holds[key]=={'after-restart'}
        c._revoked(key,restarted,2);assert c._health_holds[key]=={'after-restart'}
        c._revoked(key,restarted,3);assert not c._health_holds[key]
    asyncio.run(run())
