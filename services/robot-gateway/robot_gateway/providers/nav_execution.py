"""Strict, boot-bound Nav /2 provider. No implicit rebind or latest-fence cache."""
import copy
import hashlib
import json
import math
from open_robot_sdk import _native
from .nav_execution_wire import Message, parse_message, encode_message, parse_binding, uint64
from .nav import NavProvider, NavProfile, NavDatagramRpc
from . import nav_source
from ..execution.fences import FenceRequest, FenceContext, RearmAttempt, VerifiedFence, VerifiedStop
from ..execution.store import fail
from .capabilities import check_capabilities

CAPABILITIES=frozenset(['execution.feedback/2','execution.arm_ack/2','execution.command_fence/2','execution.mode/1'])


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()


def checked(kind,value):return parse_message(kind,encode_message(kind,value)).value


def validate_profile(p):
    x=p['execution']
    nav_source.fields(x,'manifest_sha256 capabilities gate_source driver_source backend_source health_ttl_ns rearm_budgets_ns window')
    if (not isinstance(x['manifest_sha256'],str) or len(x['manifest_sha256'])!=64
        or any(c not in '0123456789abcdef' for c in x['manifest_sha256'])
        or type(x['capabilities']) is not list or set(x['capabilities'])!=CAPABILITIES
        or len(x['capabilities'])!=len(CAPABILITIES)):raise ValueError('exact /2 manifest/capabilities required')
    for name in ('gate_source','driver_source','backend_source'):nav_source.ident(x[name])
    if type(x['health_ttl_ns']) is not int or not 0<x['health_ttl_ns']<2**64:raise ValueError('health budget')
    b=x['rearm_budgets_ns'];nav_source.fields(b,'driver gate relay provider')
    times=[b[k] for k in ('driver','gate','relay','provider')]
    if any(type(n) is not int or not 0<n<2**64 for n in times) or times!=sorted(set(times)):raise ValueError('rearm deadline hierarchy')
    if p['endpoint']['timeout_s']*1e9<=b['provider']:raise ValueError('RPC timeout must exceed provider budget')
    w=x['window'];nav_source.fields(w,'window_ns stop_linear stop_angular sources')
    if type(w['window_ns']) is not int or not 0<w['window_ns']<2**64:raise ValueError('stop window')
    for name in ('stop_linear','stop_angular'):
        if type(w[name]) not in (int,float) or not math.isfinite(w[name]) or w[name]<0:raise ValueError('stop bound')
    nav_source.fields(w['sources'],'system linear_motion yaw_motion')
    for r in w['sources'].values():
        nav_source.fields(r,'source_id source_instance max_age_ns max_gap_ns error_bound')
        nav_source.ident(r['source_id'])
        if r['source_instance'] is not None:nav_source.ident(r['source_instance'])
        if any(type(r[k]) is not int or not 0<r[k]<2**64 for k in ('max_age_ns','max_gap_ns')):raise ValueError('role freshness')
        if type(r['error_bound']) not in (int,float) or not math.isfinite(r['error_bound']) or r['error_bound']<0:raise ValueError('role error')
    if 'source_validation' not in p:raise ValueError('/2 requires source provenance')


def raise_reply_error(reply):
    code=reply.get('error','BACKEND_UNCONFIRMED')
    if code=='FENCE_SUPERSEDED':
        e=fail(code,'backend fence advanced')
        e.summary=checked('FenceSuperseded',reply['value'])
        raise e
    if code=='STOP_PENDING':raise fail(code,'post-fence stationary window pending')
    raise fail('BACKEND_UNCONFIRMED',str(code))


class NavProviderV2(NavProvider):
    protocol='nav-exec/2'

    @classmethod
    async def open(cls,profile,*,clock,rpc=None):
        self=cls();self.profile=NavProfile.parse(profile).value;self.clock=clock
        self.robot_id=self.profile['robot_id'];self.resource=self.profile['resource']
        self.rpc=rpc if rpc is not None else NavDatagramRpc(self.profile['endpoint'],protocol=self.protocol)
        self.source_validation=self.profile['source_validation']
        self._binding=None;self._roster=None;self._invalid=False
        # robot-exec/2 (components) profiles pin nav_api; base-only profiles ignore api_capabilities (spec §1.3).
        self.capabilities=None;self._pin=None
        if 'components' in self.profile:
            from ..execution.robot_profile import parse_components
            self._pin=parse_components(self.profile)[0].pin
        self._check_description(await self.rpc.call('describe'))
        self.backend_instance=self.binding['backend_instance']
        self.definition=_native.validate_model('DeviceDefinition',dict(robot_id=self.robot_id,definition_version=self.profile['definition_version'],
            backend_versions=dict(self.profile['versions'],feedback='simulated' if self.profile['simulation'] else 'hardware-profile'),
            operations=[dict(name=name,description='Instance-bound local execution',input_schema={},result_schema={},observation_policy='static_target',required_permissions=['execution.'+permission]) for name,permission in [('move_to','move_to'),('read_state','read'),('stop','stop')]],
            frames=self.profile['frames'],units=dict(position='m',angle='rad'),static_limits=self.profile['limits']))
        return self

    @property
    def binding(self):return copy.deepcopy(self._binding)

    @property
    def invalid(self):return self._invalid

    def _check_description(self,d):
        try:
            if self._invalid:raise ValueError('provider requires restart')
            if d.get('source_ready') is not True or d.get('ready') is not True or d.get('restart_required') is not False:
                raise fail('BACKEND_NOT_READY','source/driver startup not complete')
            b=checked('Binding',d['binding']);x=self.profile['execution']
            if (d['protocol']!=self.protocol or d['source_protocol']!='nav-source/1'
                or type(d['simulated']) is not bool or d['simulated']!=self.profile['simulation']
                or set(d['capabilities'])!=CAPABILITIES or len(d['capabilities'])!=len(CAPABILITIES)
                or digest(d['manifest'])!=x['manifest_sha256'] or d['manifest']['simulated']!=d['simulated']
                or digest(d['roster'])!=d['roster_sha256']):raise ValueError('description configuration mismatch')
            if (b['robot_id'],b['resource'],b['boot_id'])!=(self.robot_id,self.resource,self.clock.boot_id):raise ValueError('description scope')
            for cfg,field in [('gate_source','gate_instance'),('driver_source','driver_instance'),('backend_source','backend_instance')]:
                if d['roster'].get(x[cfg])!=b[field]:raise ValueError('binding not in activated roster')
            for policy in self.source_validation['policy'].values():
                for source,instance in policy['bindings'].items():
                    if instance is None and self._binding is None:
                        policy['bindings'][source]=nav_source.ident(d['roster'][source])
                    elif d['roster'].get(source)!=instance:raise ValueError('selected source not in activated roster')
            for role in x['window']['sources'].values():
                if role['source_instance'] is None and self._binding is None:
                    role['source_instance']=nav_source.ident(d['roster'][role['source_id']])
            if self._binding is not None and (self._binding!=b or self._roster!=d['roster']):raise ValueError('roster changed')
            caps=None
            if self._pin is not None:
                caps=check_capabilities(d.get('api_capabilities'),self._pin)
                if self.capabilities is not None and caps.instance_id!=self.capabilities.instance_id:
                    raise fail('BACKEND_IDENTITY','nav_api instance changed: its history is gone')
            self._binding=b;self._roster=copy.deepcopy(d['roster'])
            if caps is not None and self.capabilities is None:self.capabilities=caps
        except Exception:
            self._invalid=True
            raise

    async def _call(self,op,params=None):
        if self._invalid:raise fail('BACKEND_IDENTITY','provider binding invalidated')
        return await self.rpc.call(op,params or {})

    def _check_scope(self,value):
        if (self._invalid or value.get('binding')!=self.binding or type(value.get('simulated')) is not bool
            or value['simulated']!=self.profile['simulation'] or self.clock.boot_id!=self.binding['boot_id']):
            raise fail('BACKEND_IDENTITY','private binding/mode mismatch')

    def _scope(self,value):
        if 'binding' in value:self._check_scope(value)
        else:super()._scope(value)

    def fence_scope(self,epoch):return dict(binding=self.binding,simulated=self.profile['simulation'],control_epoch=str(epoch))

    async def _fence(self,request):
        request=FenceRequest(request);r=request.value;self._check_scope(r)
        a=checked('FenceAck',await self._call(r['kind'],r))
        if a['request']!=r:raise fail('FENCE_CONFLICT','reply does not match reserved request')
        now=self.clock.monotonic_ns()
        if int(a['ack_at_ns'])>now:raise fail('CLOCK_INVALID','future gate ack')
        return VerifiedFence(FenceContext(dict(ack=a,receipt_ns=str(now),receipt_boot_id=self.clock.boot_id)))

    async def retire(self,record,*,fence_request):
        self._context(record);r=FenceRequest(fence_request).value
        if (r['kind'],r['task_id'],r['backend_goal_id'],int(r['control_epoch']))!=('retire',record['task']['task_id'],record['backend_goal_id'],record['control_epoch']):raise fail('FENCE_CONFLICT','retire target')
        return await self._fence(fence_request)

    async def revoke(self,resource,control_epoch,*,fence_request):
        self._resource(resource);r=FenceRequest(fence_request).value
        if r['kind']!='revoke' or int(r['control_epoch'])!=control_epoch:raise fail('FENCE_CONFLICT','revoke target')
        return await self._fence(fence_request)

    async def read_evidence(self,resource,*,fence):
        self._resource(resource);fence=FenceContext(fence);self._check_scope(fence.request.value)
        v=VerifiedStop(await self._call('evidence',fence.value));w=v.window;self._check_scope(w)
        if v.context!=fence:raise fail('FENCE_CONFLICT','evidence belongs to a different durable fence')
        self._verify_window(w)
        return v

    def _verify_window(self,w):
        now=self.clock.monotonic_ns();policy=self.profile['execution']['window']
        f=w['fence'];barrier=max(int(f['receipt_ns']),int(f['ack']['ack_at_ns']))
        starts=[];ends=[]
        for role,r in w['roles'].items():
            p=policy['sources'][role]
            if (r['source_id'],r['source_instance'])!=(p['source_id'],p['source_instance']):raise fail('BACKEND_IDENTITY','stop role identity')
            first,last=r['first_timestamp'],r['last_timestamp'];lo,hi=nav_source.interval(first);end_lo,end_hi=nav_source.interval(last)
            if (first['clock_domain']!=self.clock.boot_id or last['clock_domain']!=self.clock.boot_id or lo<=barrier
                or int(r['last_seq'])<=int(r['first_seq']) or end_lo<hi or end_hi>now
                or now-end_lo>p['max_age_ns'] or int(r['max_gap_ns'])>p['max_gap_ns']):raise fail('RECOVERY_UNPROVEN','post-fence per-role continuity/freshness')
            limit=policy['stop_linear'] if role=='linear_motion' else policy['stop_angular']
            if role!='system' and (r['max_speed']<p['error_bound'] or r['max_speed']>limit):raise fail('RECOVERY_UNPROVEN','role motion exceeds stop bound')
            starts.append((lo,hi));ends.append((end_lo,end_hi))
        e=w['evidence'];sl,sh=nav_source.interval(e['sampled_at']);el,eh=nav_source.interval(e['confirmed_at'])
        if (e['source_id']!=self.profile['sources']['chassis'] or e['sampled_at']['clock_domain']!=self.clock.boot_id
            or e['confirmed_at']['clock_domain']!=self.clock.boot_id or sl>min(x[0] for x in starts)
            or sh<max(x[1] for x in starts) or el>min(x[0] for x in ends) or eh<max(x[1] for x in ends)
            or sl<=barrier or el-sh<policy['window_ns'] or eh>now
            or abs(e['linear_speed_m_s'])>policy['stop_linear'] or abs(e['angular_speed_rad_s'])>policy['stop_angular']):raise fail('RECOVERY_UNPROVEN','conservative stop envelope/window')

    async def rearm(self,resource,expected_epoch,new_epoch,reason,*,attempt,fence):
        self._resource(resource);a=RearmAttempt(attempt).value;self._check_scope(a)
        if (int(a['expected_epoch']),int(a['new_epoch']),a['reason'])!=(expected_epoch,new_epoch,reason):raise fail('STALE_RESET','attempt mismatch')
        if self.clock.monotonic_ns()>=int(a['D_driver']):raise fail('DEADLINE_EXPIRED','attempt expired')
        value=await self._call('rearm',dict(attempt=a,fence=FenceContext(fence).value))
        self._check_scope(value)
        if (value.get('armed') is not True or value.get('control_epoch')!=a['new_epoch']
            or value.get('attempt_id')!=a['attempt_id'] or self.clock.monotonic_ns()>=int(a['D_provider'])):raise fail('RECOVERY_UNPROVEN','rearm not currently confirmed')
        return _native.validate_model('RearmReceipt',dict(robot_id=self.robot_id,resource=resource,control_epoch=new_epoch))

    async def query_rearm(self,attempt):
        a=RearmAttempt(attempt).value;self._check_scope(a)
        value=await self._call('state',dict(attempt_id=a['attempt_id']))
        if value.get('attempt_id')!=a['attempt_id'] or type(value.get('pending')) is not bool:raise fail('BACKEND_PROTOCOL','attempt query')
        self._check_scope(value['current'])
        if value['recorded'] is not None:self._check_scope(value['recorded'])
        return copy.deepcopy(value)

    async def health(self,pulse):
        pulse=checked('HealthPulse',pulse);self._check_scope(pulse)
        try:self._check_description(await self.rpc.call('describe'))
        except Exception as error:raise fail('BACKEND_IDENTITY','source roster/configuration changed') from error
        now=self.clock.monotonic_ns()
        if int(pulse['issued_at_ns'])>now or now>=int(pulse['valid_until_ns']):raise fail('DEADLINE_EXPIRED','health expired')
        await self._call('health',pulse)
