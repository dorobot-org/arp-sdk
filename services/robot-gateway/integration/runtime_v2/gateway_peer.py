"""Independent, opt-in P4A gateway process; production service classes only."""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import signal
import sys

SDK=Path(__file__).resolve().parents[4]
sys.path.insert(0,str(SDK/'services/robot-gateway'))
from robot_gateway.authz import StaticTokenVerifier,Principal
from robot_gateway.execution.rpc import ExecutionRpc
from robot_gateway.transports.ws import WsExecutionServer


def digest(value):return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()


def coordinator_budgets(fixture):
    """Frozen P4A gateway budgets. The global state-age cap bounds the whole
    localization envelope, map corrections included, so it is its own budget
    (user decision 2026-12-04), never borrowed from one role."""
    b=fixture['budgets_ns']
    return dict(gate_lease_ns=b['lease_max_ttl'],renewal_period_ns=fixture['periods_ns']['lease_renew'],
                max_state_age_ns=b['state_max_age'],provider_timeout_s=b['provider_timeout']/1e9)


def validate_endpoint_proof(config):
    if config.get('verified') is not True:raise ValueError('verified run-owned endpoint required')
    try:
        e=config['endpoint'];d=config['description'];q=config['owned_challenge']
        if e['host']!='127.0.0.1' or type(e['port']) is not int or not 1024<=e['port']<=65535 or e['port'] in (6013,9998,9999):raise ValueError('isolated endpoint')
        if q['run_id']!=config['run_id'] or d['protocol']!='nav-exec/2' or d['simulated'] is not True or d['binding']['graph_id']!=q['graph_id'] or digest(d['manifest'])!=q['manifest_sha256']:raise ValueError('graph proof mismatch')
        ws=config['websocket_port']
        if type(ws) is not int or not 1024<=ws<=65535 or ws in (6013,9998,9999,e['port']):raise ValueError('isolated websocket port')
        if config['profile']['endpoint']['host']!=e['host'] or config['profile']['endpoint']['port']!=e['port'] or config['profile']['execution']['manifest_sha256']!=q['manifest_sha256']:raise ValueError('profile mismatch')
    except (KeyError,TypeError) as error:raise ValueError('incomplete verified endpoint') from error


class Timing:
    """Test-only duration summary, printed to the gateway's stderr log on close.

    Not an acceptance artifact: it locates renewal latency (provider round trips,
    supervise/reconcile iterations, event-loop lag) when a diagnostic fails.
    """
    def __init__(self):self.spans={}
    def add(self,kind,ns):self.spans.setdefault(kind,[]).append(ns)
    def summary(self):
        out={}
        for kind,values in sorted(self.spans.items()):
            v=sorted(values);n=len(v)
            out[kind]=dict(n=n,p50_ms=round(v[n//2]/1e6,2),p90_ms=round(v[int(.9*(n-1))]/1e6,2),max_ms=round(v[-1]/1e6,2))
        return out


class OwnedNavRpc:
    """Run-only transport: revalidate the pinned PID/start and listener before EVERY send."""
    def __init__(self,endpoint,*,token,identity,inspect,read_identity):
        self.endpoint=endpoint;self.token=token;self.identity=identity;self.inspect=inspect;self.read_identity=read_identity
        self.invalid=False;self.timing=None
    def check_owner(self):
        if self.invalid:raise ValueError('Nav ownership permanently invalidated')
        try:snapshot=self.inspect();current=self.read_identity(self.identity.pid)
        except (OSError,ValueError) as error:
            self.invalid=True;raise ValueError('Nav ownership unreadable') from error
        if not snapshot.complete or current is None or current!=self.identity or snapshot.ports.get(self.endpoint['port'])!=(self.identity.pid,):
            self.invalid=True;raise ValueError('Nav ownership changed')
    async def call(self,op,params=None):
        import time
        import uuid
        from robot_gateway.providers.nav_execution_wire import encode_message
        rid=str(uuid.uuid4());request=dict(v='nav-exec/2',id=rid,token=self.token,op=op,params=params or {})
        raw=encode_message('NavRequest',request)
        if len(raw)>65507:raise ValueError('UDP frame capacity')
        # Calls run concurrently, each on its own connected socket, so lease renewal
        # never queues behind another round trip (Orin P4A diagnostic 5).
        started=time.monotonic_ns()
        try:return await self._call(op,raw,rid)
        finally:
            if self.timing is not None:self.timing.add('rpc:'+op,time.monotonic_ns()-started)
    async def _call(self,op,raw,rid):
        import socket
        from robot_gateway.providers.nav_execution_wire import parse_message
        from robot_gateway.providers.nav_execution import raise_reply_error
        async with asyncio.timeout(self.endpoint['timeout_s']):
            loop=asyncio.get_running_loop()
            with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
                sock.setblocking(False);sock.connect((self.endpoint['host'],self.endpoint['port']))
                self.check_owner()  # no await/scheduling gap between guard and send
                sock.send(raw)
                while True:
                    reply=parse_message('NavReply',await loop.sock_recv(sock,65536)).value
                    self.check_owner()
                    if reply['id']!=rid:continue
                    if not reply['ok']:raise_reply_error(reply)
                    return reply['value']


class ProviderRecorder:
    """Transparent test-side audit of actual provider results; no fabricated replies."""
    def __init__(self,provider,record):self.provider=provider;self.record=record
    def __getattr__(self,name):
        target=getattr(self.provider,name)
        if name not in ('dispatch','retire','revoke','read_evidence','rearm'):return target
        async def call(*args,**kwargs):
            import time
            from robot_gateway.execution.fences import VerifiedStop,VerifiedFence
            result=await target(*args,**kwargs)
            event=dict(kind='provider_result',operation=name,at_ns=time.monotonic_ns())
            if isinstance(result,VerifiedStop):event.update(kind='verified_stop',window=result.window)
            elif isinstance(result,VerifiedFence):event['fence']=result.context.value
            self.record(event)
            return result
        return call


class DropAcceptedReply:
    """Test-only fault after durable real RPC acceptance; never resubmits."""
    def __init__(self,rpc,events):self.rpc=rpc;self.events=events;self.used=False
    def authenticate(self,token):return self.rpc.authenticate(token)
    async def handle(self,auth,request,**kwargs):
        raw=await self.rpc.handle(auth,request,**kwargs)
        outcome=json.loads(raw)['outcome']
        if not self.used and request['operation']['op']=='submit_move_to' and outcome['status']=='ok' and outcome['value']['kind']=='accepted':
            self.used=True;self.events.append(dict(kind='dropped_submission_reply',request_id=request['operation']['params']['request_id']))
            raise ConnectionError('injected accepted reply loss')
        return raw


def observe_session_releases(sessions,record):
    original=sessions._release
    def release(session,reason,**kwargs):
        target=sessions.resource(session.value['robot_id'],session.value['resource'])
        owned=not session.released and session.value['claimed'] and target.owner==session.value['session_id']
        result=original(session,reason,**kwargs)
        if reason=='session_expired' and owned and session.released:
            record(dict(kind='session_expired',owned=True,at_ns=sessions.clock.monotonic_ns(),session_id=session.value['session_id'],control_epoch=session.value['control_epoch']))
        return result
    sessions._release=release


class GatewayPeer:
    def __init__(self,coordinator,*,token,poll_ns,drop_submission_reply=False):
        if type(poll_ns) is not int or poll_ns!=50_000_000:raise ValueError('frozen 50ms gateway poll required')
        self.c=coordinator;self.rpc=ExecutionRpc(coordinator,StaticTokenVerifier({token:Principal('alice')}));self.poll_ns=poll_ns
        self.fault_events=[]
        if drop_submission_reply:self.rpc=DropAcceptedReply(self.rpc,self.fault_events)
        self.server=None;self.workers=[];self.done=asyncio.Event();self.errors=[];self.timing=Timing()
    async def start(self,*,port):
        self.server=await WsExecutionServer.start(self.rpc,host='127.0.0.1',port=port);self.url=self.server.url
        # Supervision (refresh, renew, health) runs on a fixed start-to-start
        # cadence and never waits for reconciliation I/O (Orin P4A diagnostic 3).
        self.workers=[asyncio.create_task(self._loop(self._supervise)),asyncio.create_task(self._loop(self._reconcile)),asyncio.create_task(self._lag())]
        return self
    async def _timed(self,kind,body):
        import time
        started=time.monotonic_ns()
        try:await body()
        finally:self.timing.add(kind,time.monotonic_ns()-started)
    async def _supervise(self):
        period=self.poll_ns/1e9;loop=asyncio.get_running_loop();due=loop.time()
        while not self.done.is_set():
            await self._timed('supervise',self.c.supervise)
            due=max(due+period,loop.time());await asyncio.sleep(due-loop.time())
    async def _reconcile(self):
        while not self.done.is_set():
            await self._timed('reconcile',self.c.reconcile);await asyncio.sleep(self.poll_ns/1e9)
    async def _lag(self):
        loop=asyncio.get_running_loop()
        while not self.done.is_set():
            started=loop.time();await asyncio.sleep(.01)
            self.timing.add('loop_lag',max(0,int((loop.time()-started-.01)*1e9)))
    async def _loop(self,body):
        try:await body()
        except asyncio.CancelledError:raise
        except Exception as error:
            self.errors.append(type(error).__name__);self.done.set()
    def status(self):
        resources=[]
        for robot,resource in self.c.providers:
            state=self.c.store.resource_status(robot,resource)
            resources.append(dict(robot_id=robot,resource=resource,control_epoch=state['control_epoch'],latched=state['latched']))
        return dict(service_ready=self.server is not None and not self.done.is_set(),localization_verified=False,resources=resources,errors=list(self.errors))
    async def command(self,value):
        if value==dict(op='status'):return self.status()
        if value==dict(op='quit'):self.done.set();return dict(exiting=True)
        raise ValueError('only read-only status and process quit are supported')
    async def close(self):
        if self.workers:  # started: summarize timing in the stderr log
            print(json.dumps(dict(kind='gateway_timing',spans=self.timing.summary())),file=sys.stderr,flush=True)
        self.done.set()
        for worker in self.workers:worker.cancel()
        for worker in self.workers:
            try:await worker
            except asyncio.CancelledError:pass
        if self.server:await self.server.close()
        await self.c.drain()
        if hasattr(self,"audit") and not self.audit.closed:self.audit.finalize(dict(passed=False,process_closed=True))


async def open_peer(config):
    validate_endpoint_proof(config)
    # Run ownership is rechecked in this process before the first UDP describe.
    sys.path.insert(0,str(Path(config['nav_root'])/'tests'))
    from runtime_v2.isolation import inspect_listeners,read_identity
    from robot_gateway.providers.nav import NavProvider
    from robot_gateway.execution.clock import SystemClock
    from robot_gateway.execution.store import TaskStore
    from robot_gateway.execution.sessions import ExecutionSessions,RecoveryLimits
    from robot_gateway.execution.supervisor import Supervisor
    from robot_gateway.execution.coordinator import ExecutionCoordinator
    from robot_gateway.policy import Policy,Grant
    nav=config['nav_process'];identity=read_identity(nav['pid'])
    if identity is None:raise ValueError('Nav process missing')
    # This private endpoint receives only UDP. Both UDP families are still
    # checked around full PID, fd and inode attestation.
    inspect=lambda:inspect_listeners((identity,),udp_only=True)
    snapshot=inspect()
    if not snapshot.complete or identity is None or identity.start_ticks!=nav['start_ticks'] or snapshot.ports.get(config['endpoint']['port'])!=(nav['pid'],):raise ValueError('Nav listener ownership changed')
    f=config['fixture'];b=f['budgets_ns'];period=f['periods_ns']
    clock=SystemClock(suspend_tolerance_ns=10_000_000)
    profile=config['profile'];os.environ[profile['endpoint']['token_env']]=config['nav_token']
    rpc=OwnedNavRpc(profile['endpoint'],token=config['nav_token'],identity=identity,inspect=inspect,read_identity=read_identity)
    timing=Timing();rpc.timing=timing
    provider=await NavProvider.connect(profile,clock=clock,rpc=rpc)
    if provider.binding!=config['description']['binding']:raise ValueError('provider binding changed after verification')
    from runtime_v2.artifacts import ArtifactWriter
    audit=ArtifactWriter(config['audit_path'])
    provider=ProviderRecorder(provider,audit.record)
    store=TaskStore(config['store_path'],clock=clock,namespace_ttl_ns=3_600_000_000_000,history_ttl_ns=7_200_000_000_000,max_tasks=1000)
    try:
        robot,resource=provider.robot_id,provider.resource
        sessions=ExecutionSessions(store,clock=clock,policy=Policy([Grant('alice',robot,verb_allow=('execution.*',))]),resources={(robot,resource):provider.backend_instance},session_timeout_ns=b['session_timeout'],heartbeat_interval_ns=period['session_heartbeat'],recovery_limits=RecoveryLimits(f['stop']['linear'],f['stop']['angular'],b['stop_window'],f['feedback']['system']['max_age_ns']))
        observe_session_releases(sessions,audit.record)
        budgets=coordinator_budgets(f)
        coordinator=ExecutionCoordinator(sessions,Supervisor(sessions,gate_lease_ns=budgets['gate_lease_ns'],renewal_period_ns=budgets['renewal_period_ns']),providers={(robot,resource):provider},definitions={robot:provider.definition},max_state_age_ns=budgets['max_state_age_ns'],provider_timeout_s=budgets['provider_timeout_s'])
        await coordinator.recover()
        peer=GatewayPeer(coordinator,token=config['client_token'],poll_ns=period['gateway_poll'],drop_submission_reply=config.get('drop_submission_reply',False))
        peer.audit=audit;peer.timing=timing
        await peer.start(port=config['websocket_port']);return peer,store
    except BaseException:store.close();audit.finalize(dict(passed=False));raise


async def main_async(config):
    peer,store=await open_peer(config)
    for sig in (signal.SIGINT,signal.SIGTERM):asyncio.get_running_loop().add_signal_handler(sig,peer.done.set)
    print(json.dumps(dict(kind='gateway_ready',url=peer.url,**peer.status())),flush=True)
    async def commands():
        reader=asyncio.StreamReader();protocol=asyncio.StreamReaderProtocol(reader)
        await asyncio.get_running_loop().connect_read_pipe(lambda:protocol,sys.stdin)
        while not peer.done.is_set():
            line=await reader.readline()
            if not line:peer.done.set();return
            try:reply=await peer.command(json.loads(line))
            except (ValueError,TypeError):reply=dict(error='invalid management command')
            print(json.dumps(reply),flush=True)
    task=asyncio.create_task(commands())
    try:await peer.done.wait()
    finally:task.cancel();await peer.close();store.close()

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--config',required=True);args=parser.parse_args()
    asyncio.run(main_async(json.loads(Path(args.config).read_text())))
