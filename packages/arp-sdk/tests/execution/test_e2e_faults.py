"""Real native clients crossing a process/socket boundary to a synthetic backend."""
import asyncio
from pathlib import Path
import pytest
from arp_sdk import Client
from arp_sdk.handles import TaskHandle
from arp_sdk.errors import SdkError

ROOT=Path(__file__).resolve().parents[4]

@pytest.mark.parametrize('transport',['ws','zenoh'])
@pytest.mark.parametrize('case',['reconnect','cancel_complete','feedback_delay','gc_replay','two_robots','slow_gap','async_cancel','sync_timeout','stop_reset'])
def test_process_fault_matrix(tmp_path,transport,case,motion):
    from arp_sdk.conformance.execution import GatewayProcess
    motion=dict(motion,budget_ns=10_000_000_000)
    with GatewayProcess(ROOT,tmp_path,transport=transport) as gateway:
        c=gateway.client();other=None
        try:
            session=c.claim(c.open_session('r1','base'))
            rid=dict(namespace_id=session.namespace_id,sequence=1)
            outcome=c.submit_move_to(session,rid,'1',motion)
            handle=TaskHandle(**outcome['value'])
            expected_executions=1
            initial=gateway.control('snapshot')
            assert initial['robots']['r1']['executions']==1
            assert initial['robots']['r1']['resource']['task_id']==handle.task_id
            assert initial['robots']['r1']['resource']['control_epoch']==str(session.control_epoch)
            if case=='reconnect':
                other=gateway.client()
                c.close()
                gateway.control('stationary',robot='r1');gateway.control('poll')
                other.rearm('r1','base',session.control_epoch,'new authorized session')
                fresh=other.claim(other.open_session('r1','base'))
                assert fresh.control_epoch>session.control_epoch
                assert other.submit_move_to(fresh,rid,'1',motion)==outcome
                assert other.lookup_submission('r1',rid)==outcome
            elif case=='cancel_complete':
                c.request_cancel(handle,'cancel1');gateway.control('complete',robot='r1')
                gateway.control('stationary',robot='r1');gateway.control('poll')
                result=c.wait_stopped(handle,timeout_s=1)
                assert result['kind']=='confirmed' and result['evidence']['source_id']=='odom'
                assert c.get_task(handle)['phase']=='cancelled'
            elif case=='feedback_delay':
                c.request_cancel(handle,'cancel1');gateway.control('poll')
                assert c.get_task(handle)['stop_status']!='confirmed'
                with pytest.raises(SdkError):c.submit_move_to(session,dict(rid,sequence=2),'1',motion)
                gateway.control('stationary',robot='r1');gateway.control('poll')
                assert c.wait_stopped(handle,timeout_s=1)['kind']=='confirmed'
            elif case=='gc_replay':
                c.request_cancel(handle,'cancel1');gateway.control('stationary',robot='r1');gateway.control('poll')
                gateway.control('advance',ns=2_000_000_000);gateway.control('compact')
                assert c.submit_move_to(session,rid,'1',motion)==outcome
                with pytest.raises(SdkError):c.get_task(handle)
            elif case=='two_robots':
                second=c.claim(c.open_session('r2','base'))
                # A namespace issued for r1 cannot authorize r2. Same opaque
                # sequence in r2's own namespace is independent and succeeds.
                with pytest.raises(SdkError):c.submit_move_to(second,rid,'1',motion)
                result=c.submit_move_to(second,dict(namespace_id=second.namespace_id,sequence=1),'1',motion)
                assert result['value']['robot_id']=='r2' and result['value']!=outcome['value']
                assert gateway.control('snapshot')['robots']['r2']['executions']==1
            elif case=='slow_gap':
                gateway.control('complete',robot='r1');gateway.control('stationary',robot='r1');gateway.control('poll')
                stream=c.watch_task(handle,cursor=dict(service_epoch='obsolete',event_seq=0))
                try:
                    assert next(stream)['kind']=='gap'
                    assert next(stream)['value']['phase']=='succeeded'
                finally:stream.close()
            elif case=='stop_reset':
                stop_id=session.namespace_id+':stop1'
                stop=c.stop('r1','base',stop_id)
                gateway.control('stationary',robot='r1');gateway.control('poll')
                assert c.wait_stopped(stop,timeout_s=1)['kind']=='confirmed'
                epoch=c.rearm('r1','base',session.control_epoch,'fresh explicit reset')
                fresh=c.claim(c.open_session('r1','base'))
                second=c.submit_move_to(fresh,dict(namespace_id=fresh.namespace_id,sequence=1),'1',motion)
                assert c.stop('r1','base',stop_id)==stop
                with pytest.raises(SdkError):c.rearm('r1','base',session.control_epoch,'stale reset')
                latest=gateway.control('snapshot')['robots']['r1']
                assert latest['resource']['control_epoch']==str(epoch) and not latest['resource']['latched']
                assert latest['resource']['task_id']==second['value']['task_id']
                expected_executions=2
            elif case=='sync_timeout':
                with pytest.raises(SdkError):c.wait_task(handle,timeout_s=.03)
                assert c.get_task(handle)['phase']=='running'
                assert not [x for x in gateway.control('snapshot')['robots']['r1']['calls'] if x[0]=='cancel']
            elif case=='async_cancel':
                async def wait():
                    waiting=asyncio.create_task(c.asyncio.wait_task(handle,timeout_s=5))
                    await asyncio.sleep(0) # schedule local wait, not a remote deadline
                    waiting.cancel()
                    with pytest.raises(asyncio.CancelledError):await waiting
                asyncio.run(wait())
                assert c.get_task(handle)['phase']=='running'
                assert not [x for x in gateway.control('snapshot')['robots']['r1']['calls'] if x[0]=='cancel']
            final=gateway.control('snapshot')
            assert final['robots']['r1']['executions']==expected_executions
            assert final['feedback_origin']=='simulated'
        finally:
            if other:other.close()
            c.close()
    assert gateway.process.poll() is not None
    assert gateway.ports_released()


@pytest.mark.skipif(not __import__('os').environ.get('DORA_SDK_ROOT'),reason='explicit isolated Dora runtime required')
@pytest.mark.parametrize('case',['arrival','gateway_exit'])
def test_native_zenoh_nav_process_chain(tmp_path,case,motion):
    import json,time
    from arp_sdk.conformance.execution import GatewayProcess
    with GatewayProcess(ROOT,tmp_path,transport='zenoh',backend='nav-sim',planner=case=='arrival') as gateway:
        c=gateway.client()
        try:
            definition=c.describe('sdk-sim-base')
            assert definition['backend_versions']['feedback']=='simulated'
            session=c.claim(c.open_session('sdk-sim-base','base'))
            goal=dict(motion,x=.5,y=0.,budget_ns=10_000_000_000)
            result=c.submit_move_to(session,dict(namespace_id=session.namespace_id,sequence=1),definition['definition_version'],goal)
            handle=TaskHandle(**result['value'])
            if case=='arrival':
                task=c.wait_task(handle,timeout_s=10)
                assert task['phase']=='succeeded'
                result=task['result']
                assert result['goal']==dict(frame='map',x=.5,y=0.,yaw=None)
                assert result['basis']=='dora-nav/rpp-controller'
                assert result['final_pose']['source_id']=='simulated-localization'
                from math import hypot
                assert hypot(result['final_pose']['x']-.5,result['final_pose']['y'])<=result['tolerance']['position_m']
                assert result['final_pose']['source_timestamp']['value_ns']<=result['completed_at']['value_ns']
                evidence=c.wait_stopped(handle,timeout_s=3)
                assert evidence['kind']=='confirmed' and evidence['evidence']['source_id']=='simulated-encoder'
                snapshot=gateway.control('snapshot')['robots']['sdk-sim-base']
                assert snapshot['dispatch_calls']==1 and snapshot['resource']['task_id'] is None
            else:
                def velocities():
                    path=tmp_path/'nav/velocity.jsonl'
                    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
                end=time.monotonic()+5
                while not any(v['linear']>0 for v in velocities()):
                    assert time.monotonic()<end;time.sleep(.01)
                killed_at=time.monotonic_ns();gateway.process.kill();gateway.process.wait(timeout=3)
                end=time.monotonic()+3
                while True:
                    values=velocities()
                    if values and values[-1]['at_ns']>killed_at and values[-1]['linear']==0 and values[-1]['angular']==0:break
                    assert time.monotonic()<end;time.sleep(.01)
                assert gateway.nav_process.poll() is None
                assert gateway.nav_rpc.call('state')['value']['armed'] is False
                # Faulty tracker remains in that live graph, ignoring cancel.
                (tmp_path/'death-result.json').write_text(json.dumps(dict(simulated=True,gateway_exited=True,nav_alive=True,final_zero=True)))
        finally:c.close(timeout_s=.2)
    assert gateway.process.poll() is not None and gateway.nav_process.poll() is not None
    assert gateway.ports_released()
