import asyncio
from .test_nav_v2 import service


def test_health_during_idle_never_renews_task(store,clock):
    async def run():
        c,p,rpc=await service(store,clock)
        await c.poll()
        health=[v for op,v in rpc.calls if op=='health']
        assert len(health)==1
        assert int(health[0]['valid_until_ns'])-int(health[0]['issued_at_ns'])==100_000_000
        assert not any(op=='renew' for op,_ in rpc.calls)
        clock.advance_ns(40_000_000)
        await c.poll()
        assert [v['sequence'] for op,v in rpc.calls if op=='health']==['1','2']
    asyncio.run(run())


def test_unhealthy_store_stops_health(store,clock):
    async def run():
        c,p,rpc=await service(store,clock)
        store._failed=True
        await c.poll()
        assert not any(op in ('health','renew') for op,_ in rpc.calls)
    asyncio.run(run())
