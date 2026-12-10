"""Loopback WS + real native Client/RPC; only the provider is a declared offline fake."""
import asyncio
import copy
import json
import sys
from pathlib import Path
import pytest
ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'services/robot-gateway'),str(ROOT/'services/robot-gateway/tests'),str(Path(__file__).parent)]
from gateway_peer import GatewayPeer,coordinator_budgets,validate_endpoint_proof
from execution.test_coordinator import make_service,auth
from open_robot_sdk import Client,TaskHandle
from open_robot_sdk.transports import WsTransport
from open_robot_sdk.testing import FakeClock
from robot_gateway.execution.store import TaskStore


def test_peer_rejects_unverified_endpoint():
    with pytest.raises(ValueError,match='verified'):validate_endpoint_proof(dict(verified=False))
    with pytest.raises(ValueError):validate_endpoint_proof(dict(verified=True,endpoint=dict(host='127.0.0.1',port=9998)))


def store_at(tmp,clock):return TaskStore(tmp/'tasks.sqlite',clock=clock,namespace_ttl_ns=20_000_000_000,history_ttl_ns=40_000_000_000,max_tasks=100)


def test_public_client_requests_use_real_rpc(tmp_path):
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with store_at(tmp_path,clock) as store:
            c,p=make_service(store,clock);peer=GatewayPeer(c,token='unit',poll_ns=50_000_000);await peer.start(port=0)
            client=Client(transport=WsTransport(peer.url,'unit'))
            try:
                definition=await client.asyncio.describe('r1');assert definition['definition_version']=='1'
                clock.advance_ns(20_000_000);await c.rearm(auth(),'r1','base',1,'offline fixture')
                session=await client.asyncio.claim(await client.asyncio.open_session('r1','base'))
                request=dict(namespace_id=session.namespace_id,sequence=1)
                motion=dict(frame='map',x=1.,y=0.,yaw=None,mode='static_target',observation=None,limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.3),budget_ns=1_000_000_000,valid_until=None)
                accepted=await client.asyncio.submit_move_to(session,request,'1',motion);await c.drain();assert p.executions==1
                assert await client.asyncio.lookup_submission('r1',request)==accepted
                handle=TaskHandle(**accepted['value']);await client.asyncio.request_cancel(handle,'cancel-unit')
                p.stationary();await c.poll();assert (await client.asyncio.get_task(handle))['phase']=='cancelled'
            finally:await client.asyncio.close();await peer.close()
    asyncio.run(run())


def test_gateway_restart_reuses_store_without_resubmit(tmp_path):
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with store_at(tmp_path,clock) as store:
            c,p=make_service(store,clock);clock.advance_ns(20_000_000);await c.rearm(auth(),'r1','base',1,'offline fixture')
            session=c.sessions.claim(auth(),c.sessions.open(auth(),'r1','base')['session_id']);request=dict(namespace_id=session['namespace_id'],sequence=1)
            motion=dict(frame='map',x=1.,y=0.,yaw=None,mode='static_target',observation=None,limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.3),budget_ns=1_000_000_000,valid_until=None)
            accepted=await c.submit(auth(),'r1',session_id=session['session_id'],control_epoch=session['control_epoch'],request_id=request,definition_version='1',resource='base',motion=motion);await c.drain();assert p.executions==1
        with store_at(tmp_path,clock) as store:
            c,_=make_service(store,clock,provider=p);peer=GatewayPeer(c,token='unit',poll_ns=50_000_000)
            await c.recover();await peer.start(port=0);client=Client(transport=WsTransport(peer.url,'unit'))
            try:
                found=await client.asyncio.lookup_submission('r1',request)
                assert found['kind']=='accepted' and found['value']['task_id']==accepted['value']['task_id']
                assert p.executions==1 and peer.status()['resources'][0]['latched']
            finally:await client.asyncio.close();await peer.close()
    asyncio.run(run())


def test_ready_does_not_mean_localized_or_armed(tmp_path):
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with store_at(tmp_path,clock) as store:
            c,p=make_service(store,clock);peer=GatewayPeer(c,token='unit',poll_ns=50_000_000);await peer.start(port=0)
            try:
                status=peer.status();assert status['service_ready'] and status['resources'][0]['latched']
                assert status['localization_verified'] is False and p.executions==0
                with pytest.raises(ValueError):await peer.command(dict(op='set_phase',phase='succeeded'))
            finally:await peer.close()
    asyncio.run(run())


def test_peer_checks_both_transport_hosts_and_reserved_ws_port():
    from gateway_peer import digest
    manifest={'v':1,'simulated':True};sha=digest(manifest)
    config=dict(verified=True,run_id='r',endpoint=dict(host='127.0.0.1',port=22101),websocket_port=22103,
      description=dict(protocol='nav-exec/2',simulated=True,binding=dict(graph_id='g'),manifest=manifest),
      owned_challenge=dict(run_id='r',graph_id='g',manifest_sha256=sha),
      profile=dict(endpoint=dict(host='127.0.0.1',port=22101),execution=dict(manifest_sha256=sha)))
    validate_endpoint_proof(config)
    bad=copy.deepcopy(config);bad['profile']['endpoint']['host']='192.0.2.1'
    with pytest.raises(ValueError):validate_endpoint_proof(bad)
    bad=copy.deepcopy(config);bad['websocket_port']=9999
    with pytest.raises(ValueError):validate_endpoint_proof(bad)


def test_native_cases_lost_reply_looks_up_same_request(tmp_path):
    from client_cases import NativeCases
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with store_at(tmp_path,clock) as store:
            c,p=make_service(store,clock);clock.advance_ns(20_000_000);await c.rearm(auth(),'r1','base',1,'offline fixture')
            peer=GatewayPeer(c,token='unit',poll_ns=50_000_000,drop_submission_reply=True);await peer.start(port=0)
            cases=NativeCases(dict(verified=True,url=peer.url,token='unit',robot_id='r1',definition_version='1'))
            try:
                await cases.command(dict(op='open'))
                motion=dict(frame='map',x=1.,y=0.,yaw=None,mode='static_target',observation=None,limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.3),budget_ns=1_000_000_000,valid_until=None)
                lost=await cases.command(dict(op='submit',motion=motion))
                assert lost['submission']==dict(kind='unknown',value=lost['request_id'])
                await c.drain();assert p.executions==1
                result=await cases.command(dict(op='lookup',sequence=1))
                assert result['submission']['kind']=='accepted' and p.executions==1
                assert result['request_id']==cases.requests['1'] and len(peer.fault_events)==1
                with pytest.raises(ValueError):await cases.command(dict(op='set_phase'))
            finally:await cases.command(dict(op='close'));await peer.close()
    asyncio.run(run())


def test_provider_recorder_preserves_verified_stop_and_failure():
    from gateway_peer import ProviderRecorder
    from robot_gateway.execution.fences import VerifiedStop
    # This stub tests forwarding only; it is not accepted as stop evidence.
    class Provider:
        robot_id='r1'
        async def read_evidence(self,*args,**kwargs):raise ValueError('unverified')
        async def dispatch(self,record):return record
    async def run():
        events=[];p=ProviderRecorder(Provider(),events.append)
        assert p.robot_id=='r1' and await p.dispatch({'task':'one'})=={'task':'one'}
        with pytest.raises(ValueError):await p.read_evidence('base',fence={})
        assert events[0]['operation']=='dispatch' and not any(e['kind']=='verified_stop' for e in events)
    asyncio.run(run())


def test_owned_rpc_rejects_rebound_listener_before_recovery_send(monkeypatch):
    from gateway_peer import OwnedNavRpc
    from types import SimpleNamespace
    identity=SimpleNamespace(pid=11,start_ticks=7)
    snapshots=[SimpleNamespace(complete=True,ports={22101:(11,)}),SimpleNamespace(complete=True,ports={22101:(22,)})]
    rpc=OwnedNavRpc(dict(host='127.0.0.1',port=22101,timeout_s=1),token='unit',identity=identity,
        inspect=lambda:snapshots.pop(0),read_identity=lambda pid:identity)
    async def run():
        rpc.check_owner()
        with pytest.raises(ValueError,match='ownership'):await rpc.call('revoke',{})
        assert rpc.invalid
        with pytest.raises(ValueError):await rpc.call('describe',{})
    asyncio.run(run())


def test_session_expiry_audit_is_from_real_session_release(tmp_path):
    from gateway_peer import observe_session_releases
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with store_at(tmp_path,clock) as store:
            c,p=make_service(store,clock);clock.advance_ns(20_000_000);await c.rearm(auth(),'r1','base',1,'fixture')
            s=c.sessions.claim(auth(),c.sessions.open(auth(),'r1','base')['session_id'])
            events=[];observe_session_releases(c.sessions,events.append)
            c.sessions.expire(clock.monotonic_ns());assert not events
            clock.advance_ns(c.sessions.session_timeout_ns+1);c.sessions.expire(clock.monotonic_ns())
            assert len(events)==1 and events[0]['kind']=='session_expired' and events[0]['owned']
            assert events[0]['session_id']==s['session_id']
    asyncio.run(run())


def test_coordinator_budgets_take_the_explicit_global_state_age_cap():
    # User decision 2026-12-04: the cap bounds the whole localization envelope, map
    # corrections included, so it is its own frozen budget, never one role's age.
    fixture=dict(budgets_ns=dict(lease_max_ttl=500_000_000,state_max_age=1_000_000_000,provider_timeout=2_500_000_000),
                 periods_ns=dict(lease_renew=100_000_000),source_roles=dict(odom=dict(max_age_ns=500_000_000)))
    assert coordinator_budgets(fixture)==dict(gate_lease_ns=500_000_000,renewal_period_ns=100_000_000,max_state_age_ns=1_000_000_000,provider_timeout_s=2.5)
    del fixture['budgets_ns']['state_max_age']
    with pytest.raises(KeyError):coordinator_budgets(fixture)


def test_native_cases_stop_only_session_scopes_stop_ids_while_latched(tmp_path):
    # Orin P4A diagnostic 3: the harness sent a bare stop ID, which the store
    # rejects before recording any stop. Stop IDs need namespace_id:opaque_id from
    # the running gateway; while latched (e.g. after a restart) nothing can claim,
    # so a stop-only caller takes the namespace from an unclaimed session.
    from client_cases import NativeCases
    from open_robot_sdk.errors import SdkError
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with store_at(tmp_path,clock) as store:
            c,p=make_service(store,clock);peer=GatewayPeer(c,token='unit',poll_ns=50_000_000);await c.recover();await peer.start(port=0)
            cases=NativeCases(dict(verified=True,url=peer.url,token='unit',robot_id='r1',definition_version='1'))
            try:
                assert peer.status()['resources'][0]['latched']
                with pytest.raises(SdkError):await cases.command(dict(op='open'))
                scope=await cases.command(dict(op='open_unclaimed'))
                assert cases.session is None and scope['claimed'] is False
                with pytest.raises(SdkError) as bare:await cases.command(dict(op='stop',request_id='fault-stop'))
                assert bare.value.code=='INVALID_ARGUMENT'
                stop_id=scope['namespace_id']+':fault-stop'
                assert (await cases.command(dict(op='stop',request_id=stop_id)))['stop_request_id']==stop_id
            finally:await cases.command(dict(op='close'));await peer.close()
    asyncio.run(run())


def test_peer_supervises_on_a_fixed_cadence_independent_of_reconcile(tmp_path):
    # Orin P4A diagnostic 3: one serial poll plus a 50 ms sleep after it spaced
    # renewals 120-237 ms apart. Supervision (refresh, renew, health) now runs on
    # its own 50 ms start-to-start schedule and never waits for reconciliation.
    import time
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with store_at(tmp_path,clock) as store:
            c,_=make_service(store,clock);peer=GatewayPeer(c,token='unit',poll_ns=50_000_000)
            starts=[];blocked=asyncio.Event();never=asyncio.Event()
            async def supervise():
                starts.append(time.monotonic());await asyncio.sleep(.035)
            async def reconcile():blocked.set();await never.wait()
            c.supervise=supervise;c.reconcile=reconcile
            await peer.start(port=0)
            try:
                await asyncio.wait_for(blocked.wait(),2);await asyncio.sleep(.6)
                gaps=sorted(b-a for a,b in zip(starts,starts[1:]))
                assert len(starts)>=8 and gaps[len(gaps)//2]<.07 and not peer.errors
            finally:await peer.close()
            spans=peer.timing.summary()
            assert spans['supervise']['n']>=8 and spans['loop_lag']['n']>=20 and spans['reconcile']['n']==1  # cancelled in flight
    asyncio.run(run())


def test_owned_rpc_keeps_concurrent_calls_in_flight_and_checks_every_send():
    # Orin P4A diagnostic 5: one lock held across each whole round trip serialized
    # lease refresh/renewal behind reconcile lookups (and navcmd's 20 ms tick wait),
    # so the supervise/reconcile split could not shorten the renewal cadence. Each
    # call has its own connected socket; ownership is checked right before every
    # send and after every reply, with no await in between.
    from gateway_peer import OwnedNavRpc
    from types import SimpleNamespace
    async def run():
        loop=asyncio.get_running_loop();held=[];both=asyncio.Event()
        class Nav(asyncio.DatagramProtocol):
            def connection_made(self,transport):self.transport=transport
            def datagram_received(self,data,addr):
                held.append((json.loads(data)['id'],addr))
                if len(held)==2:
                    for rid,a in held:self.transport.sendto(json.dumps(dict(v='nav-exec/2',id=rid,ok=True,value=dict(rid=rid))).encode(),a)
        transport,_=await loop.create_datagram_endpoint(Nav,local_addr=('127.0.0.1',0))
        port=transport.get_extra_info('sockname')[1];identity=SimpleNamespace(pid=11,start_ticks=7);checks=[]
        def inspect():checks.append(len(held));return SimpleNamespace(complete=True,ports={port:(11,)})
        rpc=OwnedNavRpc(dict(host='127.0.0.1',port=port,timeout_s=1),token='unit',identity=identity,inspect=inspect,read_identity=lambda pid:identity)
        try:
            from gateway_peer import Timing
            rpc.timing=Timing()
            first,second=await asyncio.gather(rpc.call('read_state',{}),rpc.call('lookup',{'goal_id':'g'}))
            assert set(rpc.timing.summary())=={'rpc:read_state','rpc:lookup'}
            assert first['rid']!=second['rid'] and not rpc.invalid
            assert checks==[0,0,2,2]  # a check before each send (both before any reply), then after each reply
        finally:transport.close()
    asyncio.run(run())
