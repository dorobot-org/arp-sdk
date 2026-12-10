"""Repository-only isolated test process. STDIN controls synthetic evidence.

Never installed as a gateway command and never imports hardware drivers.
"""
import argparse
import asyncio
import copy
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'services/robot-gateway/tests'))
from execution.fake_provider import FakeProvider
from execution.test_coordinator import definition,auth
from arp_sdk.testing import FakeClock
from robot_gateway.execution.store import TaskStore
from robot_gateway.execution.sessions import ExecutionSessions,RecoveryLimits
from robot_gateway.execution.supervisor import Supervisor
from robot_gateway.execution.coordinator import ExecutionCoordinator
from robot_gateway.execution.rpc import ExecutionRpc
from robot_gateway.authz import Principal,StaticTokenVerifier
from robot_gateway.policy import Policy,Grant

async def main(args):
    if args.backend=='fake':
        clock=FakeClock(boot_id='test-boot',now_ns=1_000_000_000)
    else:
        from robot_gateway.execution.clock import SystemClock
        clock=SystemClock(suspend_tolerance_ns=100_000_000)
    with TaskStore(Path(args.directory)/'tasks.sqlite',clock=clock,namespace_ttl_ns=30_000_000_000,history_ttl_ns=1_000_000_000,max_tasks=100) as store:
        if args.backend=='fake':
            providers={(r,'base'):FakeProvider(clock,robot_id=r,backend_instance='fake-nav-'+r) for r in ['r1','r2']}
            definitions={r:dict(definition(),robot_id=r) for r in ['r1','r2']}
            sessions=ExecutionSessions(store,clock=clock,policy=Policy([Grant('alice','*',verb_allow=('execution.*',))]),
                resources={key:p.backend_instance for key,p in providers.items()},session_timeout_ns=10_000_000_000,heartbeat_interval_ns=100_000_000,
                recovery_limits=RecoveryLimits(.01,.01,20_000_000,50_000_000))
            supervisor=Supervisor(sessions,gate_lease_ns=100_000_000,renewal_period_ns=40_000_000)
            c=ExecutionCoordinator(sessions,supervisor,providers=providers,definitions=definitions,max_state_age_ns=100_000_000,provider_timeout_s=1.)
            for r in definitions:await c.rearm(auth(),r,'base',1,'synthetic startup')
        else:
            from robot_gateway.app import build_nav_execution
            from arp_sdk.errors import SdkError
            profile=json.loads((Path(args.directory)/'nav-profile.json').read_text())
            settings=dict(session_timeout_ns=2_000_000_000,heartbeat_interval_ns=100_000_000,gate_lease_ns=300_000_000,renewal_period_ns=50_000_000,
                provider_timeout_s=.8,recovery=dict(max_linear_speed=.01,max_angular_speed=.02,window_ns=10_000_000,max_age_ns=500_000_000))
            c=await build_nav_execution([profile],store=store,clock=clock,policy=Policy([Grant('alice','sdk-sim-base',verb_allow=('execution.*',))]),settings=settings)
            sessions=c.sessions;providers=c.providers;definitions=c.definitions
            await c.recover()
            async with asyncio.timeout(10):
                while True:
                    try:
                        await c.rearm(auth(),'sdk-sim-base','base',1,'synthetic startup');break
                    except SdkError:
                        if sessions.resource('sdk-sim-base','base').control_epoch!=1:raise
                        await asyncio.sleep(.02)
            for p in providers.values():
                p.dispatch_calls=0;original=p.dispatch
                async def counted(record,p=p,original=original):
                    p.dispatch_calls+=1;return await original(record)
                p.dispatch=counted
        ticker=None
        if args.backend=='nav-sim':
            async def supervise():
                while True:
                    await c.poll();await asyncio.sleep(.02)
            ticker=asyncio.create_task(supervise())
        rpc=ExecutionRpc(c,StaticTokenVerifier({'test':Principal('alice')}))
        if args.transport=='ws':
            from robot_gateway.transports.ws import WsExecutionServer
            server=await WsExecutionServer.start(rpc,host='127.0.0.1',port=0);endpoint=server.url
        else:
            from robot_gateway.transports.zenoh import ZenohExecutionServer
            server=await ZenohExecutionServer.start(rpc,listen='tcp/127.0.0.1:0');endpoint=server.endpoint
        print(json.dumps(dict(endpoint=endpoint,feedback_origin='simulated')),flush=True)
        try:
            while line:=await asyncio.to_thread(sys.stdin.readline):
                if ticker and ticker.done():ticker.result()
                req=json.loads(line);op=req['op'];p=providers.get((req.get('robot','r1'),'base'))
                if args.backend!='fake' and op not in {'snapshot','poll','shutdown'}:raise ValueError('fake control unavailable for Nav')
                await c.drain()
                if op=='stationary':p.stationary()
                elif op=='complete':
                    for goal in p.goals:p.complete(goal)
                elif op=='advance':clock.advance_ns(req['ns'])
                elif op=='compact':store.compact(clock.monotonic_ns())
                elif op=='poll':await c.poll()
                elif op=='shutdown':break
                elif op!='snapshot':raise ValueError('unsupported fixture operation')
                snapshot=dict(feedback_origin='simulated',robots={r:dict(executions=getattr(p,'executions',None),dispatch_calls=getattr(p,'dispatch_calls',None),calls=getattr(p,'calls',[]),
                    resource=store.resource_status(r,'base'),moving=getattr(p,'moving',None)) for (r,_),p in providers.items()})
                print(json.dumps(snapshot),flush=True)
        finally:
            if ticker:
                ticker.cancel();await asyncio.gather(ticker,return_exceptions=True)
            sessions.invalidate('fixture_shutdown');await c.poll()
            await server.close();await c.drain()

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--directory',required=True);parser.add_argument('--transport',choices=['ws','zenoh'],required=True)
    parser.add_argument('--backend',choices=['fake','nav-sim'],default='fake')
    asyncio.run(main(parser.parse_args()))
