import asyncio
import pytest
from open_robot_sdk.errors import SdkError
from .test_coordinator import make_service,auth


def test_rearm_reserves_latched_epoch_before_backend_io(store,clock):
    async def run():
        c,p=make_service(store,clock);clock.advance_ns(20_000_000)
        called=[]
        async def reset(resource,old,new,reason):
            row=store.resource_status('r1','base')
            assert int(row['control_epoch'])==new and row['latched']
            assert c.sessions.resource('r1','base').latched
            called.append((old,new))
            return dict(robot_id='r1',resource=resource,control_epoch=new)
        p.rearm=reset
        result=await c.rearm(auth(),'r1','base',1,'test')
        assert called==[(1,2)] and result['control_epoch']==2
        assert not c.sessions.resource('r1','base').latched
    asyncio.run(run())


def test_rearm_reply_loss_keeps_reserved_epoch_latched(store,clock):
    async def run():
        c,p=make_service(store,clock);clock.advance_ns(20_000_000)
        async def reset(*args):raise TimeoutError('reply lost after gate reset')
        p.rearm=reset
        with pytest.raises(SdkError):await c.rearm(auth(),'r1','base',1,'test')
        row=store.resource_status('r1','base')
        assert int(row['control_epoch'])==2 and row['latched']
        assert ('revoke',2) in p.calls
    asyncio.run(run())


def test_stop_during_backend_reset_wins(store,clock):
    async def run():
        c,p=make_service(store,clock);clock.advance_ns(20_000_000)
        observer=c.sessions.open(auth(),'r1','base')
        entered=asyncio.Event();release=asyncio.Event()
        async def reset(resource,old,new,reason):
            entered.set();await release.wait()
            return dict(robot_id='r1',resource=resource,control_epoch=new)
        p.rearm=reset
        task=asyncio.create_task(c.rearm(auth(),'r1','base',1,'test'))
        # Explicit synchronization, no timing-based race.
        await asyncio.wait_for(entered.wait(),.5)
        stop=await c.stop(auth(),'r1','base',observer['namespace_id']+':new-stop')
        release.set()
        with pytest.raises(SdkError):await task
        assert stop['control_epoch']==2 and ('revoke',2) in p.calls
        assert store.resource_status('r1','base')['latched']
    asyncio.run(run())


def test_compaction_accepts_prior_clock_read_but_not_future(store,clock):
    observed=store.check_clock()
    clock.advance_ns(1)
    store.compact(observed)
    with pytest.raises(SdkError):store.compact(clock.monotonic_ns()+1)


def test_cancelled_reset_keeps_new_epoch_fenced(store,clock):
    async def run():
        c,p=make_service(store,clock);clock.advance_ns(20_000_000)
        entered=asyncio.Event()
        async def reset(*args):
            entered.set();await asyncio.Event().wait()
        p.rearm=reset
        task=asyncio.create_task(c.rearm(auth(),'r1','base',1,'test'))
        await asyncio.wait_for(entered.wait(),.5);task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
        row=store.resource_status('r1','base')
        assert row['control_epoch']=='2' and row['latched'] and row['reason']!='rearm_pending'
        assert ('revoke',2) in p.calls
    asyncio.run(run())
