import asyncio
import copy
import json
import pytest
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import ExecutionAuthContext,Principal,StaticTokenVerifier
from robot_gateway.policy import Grant,Policy
from robot_gateway.execution.rpc import ExecutionRpc
from .test_coordinator import setup,make_service,submit,auth


def test_execution_grants_are_tenant_qualified(store,clock):
    async def run():
        c,_=make_service(store,clock)
        c.sessions.policy=Policy([Grant('alice','r1',verb_allow=('execution.*',),tenant='team-a')])
        rpc=ExecutionRpc(c,StaticTokenVerifier({'a':Principal('alice',tenant='team-a'),'b':Principal('alice',tenant='team-b')}))
        a,b=rpc.authenticate('a'),rpc.authenticate('b')
        assert c.sessions.open(a,'r1','base')
        for operation in ('read','move_to','stop','rearm'):
            with pytest.raises(SdkError,match='authorization'):c.sessions.authorize(b,'r1',operation)
        with pytest.raises(SdkError):c.sessions.open(b,'r1','base')
        request=dict(schema='robot-exec/1',call_id='discover1',robot_id=None,operation=dict(op='discover',params={}))
        assert json.loads(await rpc.handle(b,request,route_robot=None))['outcome']['value']==[]
        assert len(json.loads(await rpc.handle(a,request,route_robot=None))['outcome']['value'])==1
    asyncio.run(run())


@pytest.mark.parametrize('case',['expired_source','future_source'])
def test_observation_trust_bounds_cannot_be_relaxed(store,clock,motion,case):
    async def run():
        c,p,s=await setup(store,clock)
        stamp=dict(value_ns=1_000_000 if case=='expired_source' else 20_000_000,clock_domain='test-boot',uncertainty_ns=0 if case=='expired_source' else 1)
        actual=dict(source_id='camera',sample_id='sample1',source_timestamp=stamp,max_age_ns=1_000_000)
        async def resolve(ref):return actual
        c.observation_source=resolve
        requested=dict(actual,max_age_ns=1_000_000_000)
        with pytest.raises(SdkError):await submit(c,s,dict(motion,mode='observation_bound',observation=requested))
        await c.drain();assert p.executions==0
    asyncio.run(run())


def test_late_dispatch_exception_preserves_cancellation(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        original=p.dispatch;release=asyncio.Event()
        async def lost(record):
            await original(record);await release.wait();raise OSError('reply lost after acceptance')
        p.dispatch=lost
        h=(await submit(c,s,motion))['value'];await p.received.wait()
        assert (await c.cancel(auth(),h,'cancel1'))['phase']=='cancelling'
        release.set();await c.drain();p.stationary();await c.poll()
        snapshot=c.get_task(auth(),h)
        assert snapshot['phase']=='cancelled' and snapshot['stop_status']=='confirmed'
        assert p.executions==1
    asyncio.run(run())


def test_operator_stop_visible_to_each_legitimate_recipient(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        c.sessions.policy=Policy([Grant('alice','r1',verb_allow=('execution.*',)),Grant('bob','r1',verb_allow=('execution.stop',)),Grant('eve','r1',verb_allow=('execution.read','execution.stop'))])
        await submit(c,s,motion);await c.drain()
        bob=ExecutionAuthContext(Principal('bob'));eve=ExecutionAuthContext(Principal('eve'))
        operator=c.sessions.open(bob,'r1','base')
        stopper=await c.stop(bob,'r1','base',operator['namespace_id']+':stop1')
        linked=c.sessions.get(auth(),s['session_id'])['stop_handle']
        p.stationary();await c.poll()
        rpc=ExecutionRpc(c,None)
        for identity,handle in [(auth(),linked),(bob,stopper)]:
            request=dict(schema='robot-exec/1',call_id='get1',robot_id='r1',operation=dict(op='get_stop',params=dict(stop_request_id=handle['stop_request_id'])))
            outcome=json.loads(await rpc.handle(identity,request,route_robot='r1'))['outcome']
            assert outcome['status']=='ok',outcome
            assert outcome['value']['stop_status']=='confirmed'
            denied=json.loads(await rpc.handle(eve,request,route_robot='r1'))['outcome']
            assert denied['status']=='error' and denied['error']['code']=='STOP_UNAVAILABLE'
    asyncio.run(run())


def test_confirmed_scope_is_historical_not_rewritten_by_poll(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        h=(await submit(c,s,motion))['value'];await c.drain()
        stop=await c.stop(auth(),'r1','base',s['namespace_id']+':stop1')
        p.stationary();await c.poll()
        before=c.get_task(auth(),h);stopped=store.get_stop(auth().identity,'r1',stop['stop_request_id'])
        count=store._db.execute('select count(*) from events').fetchone()[0]
        for _ in range(4):
            clock.advance_ns(1_000_000);await c.poll()
        assert c.get_task(auth(),h)==before
        assert store.get_stop(auth().identity,'r1',stop['stop_request_id'])==stopped
        assert store._db.execute('select count(*) from events').fetchone()[0]==count
    asyncio.run(run())


def test_goal_bound_arrival_result_survives_later_robot_state(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        h=(await submit(c,s,motion))['value'];await c.drain()
        goal=store.get_dispatch(h['task_id'])['backend_goal_id']
        p.complete(goal);p.stationary();await c.poll()
        result=c.get_task(auth(),h)['result']
        assert result['goal']=={k:motion[k] for k in ('frame','x','y','yaw')}
        assert result['final_pose']['x']==motion['x'] and result['tolerance']['position_m']>0
        assert result['final_pose']['source_id']=='fake-controller'
        assert result['basis']=='simulated-controller-arrival'
        original=copy.deepcopy(result)
        clock.advance_ns(1_000_000)
        p.goals[goal]['result']['final_pose']['x']=999.
        await c.poll()
        assert c.get_task(auth(),h)['result']==original
    asyncio.run(run())

@pytest.mark.parametrize('damage',['missing','wrong_goal','outside_tolerance','future','stale','wrong_clock'])
def test_unproven_arrival_never_becomes_success(store,clock,motion,damage):
    async def run():
        c,p,s=await setup(store,clock)
        h=(await submit(c,s,motion))['value'];await c.drain()
        goal=store.get_dispatch(h['task_id'])['backend_goal_id']
        p.complete(goal);r=p.goals[goal]['result']
        if damage=='missing':p.goals[goal]['result']=None
        elif damage=='wrong_goal':r['goal']['x']+=.01
        elif damage=='outside_tolerance':r['final_pose']['x']+=1.
        elif damage=='future':r['completed_at']=dict(r['completed_at'],value_ns=clock.monotonic_ns()+1)
        elif damage=='stale':r['final_pose']['source_timestamp']=dict(r['completed_at'],value_ns=0);c.max_state_age_ns=1
        elif damage=='wrong_clock':r['completed_at']=dict(r['completed_at'],clock_domain='other-boot')
        p.stationary();await c.poll()
        snapshot=c.get_task(auth(),h)
        assert snapshot['phase']=='failed' and snapshot['result'] is None
        assert c.sessions.resource('r1','base').latched
    asyncio.run(run())
