"""Actual Dora gate + Python gateway; synthetic chassis only, no robot drivers."""
import asyncio
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import time
import pytest
from open_robot_sdk.errors import SdkError
from .test_nav_provider import profile
from .test_coordinator import auth


@pytest.mark.skipif(not os.environ.get('DORA_SDK_ROOT'),reason='explicit isolated Dora runtime required')
def test_gateway_nav_cancel_stop_reset_new_task(tmp_path,monkeypatch):
    from robot_gateway.app import build_nav_execution,build_execution_rpc
    from robot_gateway.authz import StaticTokenVerifier,Principal
    from robot_gateway.execution.clock import SystemClock
    from robot_gateway.execution.store import TaskStore
    from robot_gateway.policy import Policy,Grant
    from robot_gateway.providers.nav import NavDatagramRpc
    root=Path(os.environ['DORA_SDK_ROOT'])
    spec=importlib.util.spec_from_file_location('sdk_nav_runtime',root/'tests/sdk_execution/test_runtime.py')
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    flow,navcfg=mod.prepare(tmp_path,os.environ['DORA_SDK_PYTHON'])
    monkeypatch.setenv('SDK_NAV_TEST_TOKEN',navcfg['token'])
    log=(tmp_path/'dora.log').open('w')
    process=subprocess.Popen([os.environ['DORA_SDK_CLI'],'run',str(flow),'--stop-after','45s'],cwd=tmp_path,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
    async def eventually(fn,timeout=10):
        async with asyncio.timeout(timeout):
            while True:
                assert process.poll() is None,(tmp_path/'dora.log').read_text()
                try:
                    result=await fn()
                    if result:return result
                except (SdkError,TimeoutError,ConnectionRefusedError):pass
                await asyncio.sleep(.02)
    async def run():
        cfg=profile('sdk-sim-base');cfg['endpoint']['port']=navcfg['port'];cfg['endpoint']['timeout_s']=.5;cfg['max_state_age_ns']=500_000_000
        rpc=NavDatagramRpc(cfg['endpoint'])
        await eventually(lambda:rpc.call('describe'),20)
        clock=SystemClock(suspend_tolerance_ns=100_000_000)
        settings=dict(session_timeout_ns=2_000_000_000,heartbeat_interval_ns=100_000_000,gate_lease_ns=300_000_000,renewal_period_ns=50_000_000,
            provider_timeout_s=.8,recovery=dict(max_linear_speed=.01,max_angular_speed=.02,window_ns=10_000_000,max_age_ns=500_000_000))
        with TaskStore(tmp_path/'tasks.sqlite',clock=clock,namespace_ttl_ns=30_000_000_000,history_ttl_ns=60_000_000_000,max_tasks=100) as store:
            c=await build_nav_execution([cfg],store=store,clock=clock,policy=Policy([Grant('alice','sdk-sim-base',verb_allow=('execution.*',))]),settings=settings)
            p=c.providers['sdk-sim-base','base']
            await eventually(p.read_state)
            await c.recover()
            transport=build_execution_rpc(c,verifier=StaticTokenVerifier({'test':Principal('alice')}))
            from open_robot_sdk import _native
            discovery=json.loads(await transport.handle(auth(),dict(schema='robot-exec/1',call_id='discover',robot_id=None,operation=dict(op='discover',params={})),route_robot=None))
            assert discovery['outcome']['status']=='ok'
            assert discovery['outcome']['value'][0]['backend_versions']['feedback']=='simulated'
            first_epoch=(await eventually(lambda:c.rearm(auth(),'sdk-sim-base','base',1,'synthetic startup')))['control_epoch']
            session=c.sessions.claim(auth(),c.sessions.open(auth(),'sdk-sim-base','base')['session_id'])
            motion=dict(frame='map',x=1.,y=0.,yaw=None,mode='static_target',observation=None,limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.3),budget_ns=10_000_000_000,valid_until=None)
            async def submit(s):
                result=await c.submit(auth(),'sdk-sim-base',session_id=s['session_id'],control_epoch=s['control_epoch'],request_id=dict(namespace_id=s['namespace_id'],sequence=1),definition_version=cfg['definition_version'],resource='base',motion=motion)
                await c.drain();return result['value']
            heartbeat=0
            async def tick():
                nonlocal heartbeat
                heartbeat+=1
                c.sessions.heartbeat(auth(),session['session_id'],heartbeat)
                await c.poll()
            first=await submit(session)
            async def moving():
                await tick()
                path=tmp_path/'velocity.jsonl'
                return path.exists() and any(json.loads(x)['linear']>0 for x in path.read_text().splitlines())
            await eventually(moving)
            await c.cancel(auth(),first,'cancel-runtime')
            async def stopped():
                await tick()
                result=c.get_task(auth(),first)
                return result if result['stop_status']=='confirmed' else None
            result=await eventually(stopped)
            assert result['phase']=='cancelled'
            assert result['evidence']['evidence']['source_id']=='simulated-encoder'
            stop=await c.stop(auth(),'sdk-sim-base','base',session['namespace_id']+':stop-runtime')
            async def confirmed():
                await c.poll()
                return c.get_stop(auth(),stop)['stop_status']=='confirmed'
            await eventually(confirmed)
            next_epoch=(await eventually(lambda:c.rearm(auth(),'sdk-sim-base','base',first_epoch,'synthetic reset')))['control_epoch']
            assert next_epoch==first_epoch+1
            session=c.sessions.claim(auth(),c.sessions.open(auth(),'sdk-sim-base','base')['session_id']);heartbeat=0
            second=await submit(session)
            assert second['task_id']!=first['task_id']
            assert c.get_task(auth(),second)['phase']=='running'
            # End by fencing the second execution; no lease keeper remains.
            await c.stop(auth(),'sdk-sim-base','base',session['namespace_id']+':shutdown')
            (tmp_path/'result.json').write_text(json.dumps(dict(simulated=True,first=first,second=second,first_epoch=first_epoch,next_epoch=next_epoch,stop_source=result['evidence']['evidence']['source_id'])))
    try:asyncio.run(run())
    finally:
        if process.poll() is None:
            os.killpg(process.pid,signal.SIGTERM)
            try:process.wait(timeout=8)
            except subprocess.TimeoutExpired:os.killpg(process.pid,signal.SIGKILL);process.wait(timeout=3)
        log.close()
