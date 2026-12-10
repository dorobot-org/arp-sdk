"""Robot-local, instance-bound Dora Nav execution provider.

The private UDP interface is on loopback with a per-deployment credential. There
are no retransmissions. An absent acknowledgement is unknown, never rejected.
Source clocks must already be this host's boot-bound CLOCK_MONOTONIC. Driver
clock conversion, if needed, belongs in the integration package with evidence.
"""
from __future__ import annotations
import asyncio
import copy
from dataclasses import dataclass
import json
import math
import os
import socket
import uuid
from open_robot_sdk import _native
from robot_gateway.execution.evidence import verify_local_state, local_deadline
from robot_gateway.execution.store import fail
from robot_gateway.execution.provider import VerifiedState
from . import nav_source


def _decode(kind,value):
    return _native.decode_model(kind,json.dumps(value,allow_nan=False))


def _wire(kind,value):
    return json.loads(_native.encode_model(kind,value))


@dataclass(frozen=True)
class NavProfile:
    value: dict

    @classmethod
    def parse(cls,value):
        fields={'robot_id','resource','simulation','definition_version','endpoint','versions','frames','limits','sources','max_state_age_ns'}
        try:
            if not isinstance(value,dict) or set(value)-{'source_validation','execution','components','policies'}!=fields:raise ValueError('explicit Nav profile fields required')
            v=copy.deepcopy(value)
            if type(v['simulation']) is not bool or v['frames']!=['map']:raise ValueError('only explicit map-frame profile supported')
            if type(v['max_state_age_ns']) is not int or not 0<v['max_state_age_ns']<2**64:raise ValueError('source age required')
            e=v['endpoint']
            if set(e)!={'host','port','timeout_s','token_env'} or e['host']!='127.0.0.1':raise ValueError('Nav endpoint must be robot-local loopback')
            if type(e['port']) is not int or not 0<e['port']<65536:raise ValueError('explicit Nav UDP port required')
            if type(e['timeout_s']) not in (int,float) or not math.isfinite(e['timeout_s']) or not 0<e['timeout_s']<60:raise ValueError('bounded Nav timeout required')
            if not isinstance(e['token_env'],str) or not e['token_env'].isidentifier():raise ValueError('credential environment name required')
            if set(v['versions'])!={'schema','nav_api','nav','core','package'} or any(not isinstance(x,str) or not x for x in v['versions'].values()):raise ValueError('explicit tested versions required')
            if v['versions']['nav_api'] not in ('nav-exec/1','nav-exec/2'):raise ValueError('unsupported execution schema')
            if 'components' in v:
                # A robot with several components (design 2026-12-06 §3.1): served with robot-exec/2 only.
                if v['versions']['schema']!='robot-exec/2' or v['versions']['nav_api']!='nav-exec/2':
                    raise ValueError('a profile with components requires robot-exec/2 and a nav-exec/2 base')
            elif v['versions']['schema']=='robot-exec/2':raise ValueError('robot-exec/2 needs a components list')
            elif v['versions']['schema']!='robot-exec/1':raise ValueError('unsupported execution schema')
            if v['versions']['nav_api']=='nav-exec/2':
                from .nav_execution import validate_profile
                validate_profile(v)
            elif 'execution' in v:raise ValueError('private /2 configuration on legacy profile')
            if set(v['sources'])!={'pose','localization','chassis','clock'} or v['sources']['clock']!='local_boot_monotonic':raise ValueError('validated local source clock required')
            if any(not isinstance(x,str) or not x for x in v['sources'].values()):raise ValueError('source identity required')
            if 'source_validation' in v:
                cfg=v['source_validation'];nav_source.fields(cfg,'protocol policy')
                if cfg['protocol']!='nav-source/1':raise ValueError('source protocol')
                nav_source.fields(cfg['policy'],'pose localization')
                for policy in cfg['policy'].values():
                    candidate=copy.deepcopy(policy)
                    if v['versions']['nav_api']=='nav-exec/2':
                        candidate['bindings']={k:('startup-placeholder' if value is None else value) for k,value in candidate['bindings'].items()}
                    nav_source.parse_policy(candidate)
            _native.validate_model('Revoke',dict(robot_id=v['robot_id'],resource=v['resource'],backend_instance='profile',control_epoch=1,reason='validation'))
            _native.validate_model('Limits',v['limits'])
            if 'components' in v:
                if v['resource']!='base':raise ValueError('the Nav component of a robot-exec/2 profile is its base')
                from ..execution.robot_profile import parse_components, parse_policies
                parse_components(v);parse_policies(v)
            elif 'policies' in v:raise ValueError('policies belong to a robot-exec/2 profile with components')
            elif v['resource']!='base':raise ValueError('a robot-exec/1 profile serves its base')
            return cls(v)
        except (KeyError,TypeError) as error:raise ValueError('invalid Nav profile') from error


class NavDatagramRpc:
    def __init__(self,endpoint,*,protocol="nav-exec/1"):
        if protocol not in ("nav-exec/1","nav-exec/2"):raise ValueError("Nav protocol")
        self.protocol=protocol
        self.address=(endpoint['host'],endpoint['port'])
        self.timeout=endpoint['timeout_s']
        self._token=os.environ.get(endpoint['token_env'])
        if not self._token:raise ValueError('Nav credential environment variable missing')
        self._slots=asyncio.Semaphore(16)

    async def call(self,op,params=None):
        rid=str(uuid.uuid4())
        payload=json.dumps(dict(v=self.protocol,id=rid,token=self._token,op=op,params=params or {}),allow_nan=False,separators=(',',':')).encode()
        if len(payload)>65507:raise fail('BACKEND_FRAME','private Nav request too large')
        def unique(pairs):
            result={}
            for k,v in pairs:
                if k in result:raise ValueError('duplicate Nav reply field')
                result[k]=v
            return result
        def reject(value):raise ValueError('non-finite Nav reply')
        async with asyncio.timeout(self.timeout):
            async with self._slots:
                loop=asyncio.get_running_loop()
                # Connected datagram socket filters packets from other endpoints.
                with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
                    sock.setblocking(False);sock.connect(self.address)
                    await loop.sock_sendall(sock,payload)
                    while True:
                        raw=await loop.sock_recv(sock,65536)
                        reply=json.loads(raw,object_pairs_hook=unique,parse_constant=reject)
                        if self.protocol=='nav-exec/2':
                            from .nav_execution_wire import parse_message
                            reply=parse_message('NavReply',raw).value
                        if not isinstance(reply,dict) or reply.get('v')!=self.protocol:raise fail('BACKEND_PROTOCOL','invalid Nav reply')
                        if reply.get('id')!=rid:continue
                        if reply.get('ok') is not True:
                            if self.protocol=='nav-exec/2':
                                from .nav_execution import raise_reply_error
                                raise_reply_error(reply)
                            state=reply.get('state')
                            if (op=='evidence' and reply.get('ok') is False and 'value' in reply and reply['value'] is None
                                and 'error' not in reply and isinstance(state,dict) and state.get('armed') is True
                                and isinstance((params or {}).get('_backend_instance'),str)
                                and state.get('backend_instance')==(params or {}).get('_backend_instance')):
                                raise fail('STOP_PENDING','Nav stationary window not yet confirmed')
                            raise fail('BACKEND_UNCONFIRMED','Nav operation not confirmed')
                        return reply.get('value')


class NavProvider:
    protocol = "nav-exec/1"
    capabilities = None   # nav_api capabilities, checked only for a robot-exec/2 (components) profile
    invalid = False
    @classmethod
    async def connect(cls,profile,*,clock,rpc=None):
        if profile.get('versions',{}).get('nav_api')=='nav-exec/2':
            from .nav_execution import NavProviderV2
            return await NavProviderV2.open(profile,clock=clock,rpc=rpc)
        self=cls()
        self.profile=NavProfile.parse(profile).value
        self.clock=clock
        self.rpc=rpc if rpc is not None else NavDatagramRpc(self.profile['endpoint'])
        self.robot_id=self.profile['robot_id'];self.resource=self.profile['resource']
        description=await self.rpc.call('describe')
        if any(description.get(k)!=v for k,v in dict(robot_id=self.robot_id,resource=self.resource,boot_id=clock.boot_id).items()):raise fail('BACKEND_IDENTITY','Nav scope or boot mismatch')
        required={'dispatch','lookup','cancel','read_state','renew','retire','revoke','rearm','state','evidence'}
        if not required<=set(description.get('operations',[])):raise fail('BACKEND_PROTOCOL','Nav execution extensions unavailable')
        self.source_validation=self.profile.get('source_validation')
        expected=self.source_validation['protocol'] if self.source_validation else None
        if description.get('source_protocol')!=expected:raise fail('BACKEND_PROTOCOL','Nav source protocol/profile mismatch')
        self.backend_instance=description['backend_instance']
        _native.validate_model('Revoke',dict(robot_id=self.robot_id,resource=self.resource,backend_instance=self.backend_instance,control_epoch=1,reason='bind'))
        label='Simulated feedback; software validation only' if self.profile['simulation'] else 'Configured backend; hardware evidence required separately'
        self.definition=_native.validate_model('DeviceDefinition',dict(robot_id=self.robot_id,definition_version=self.profile['definition_version'],
            backend_versions=dict(self.profile['versions'],feedback='simulated' if self.profile['simulation'] else 'hardware-profile'),
            operations=[dict(name=name,description=label,input_schema={},result_schema=json.loads(_native.contract_schemas())["navigation_result"] if name=="move_to" else {},observation_policy='static_target',required_permissions=['execution.'+permission])
                        for name,permission in [('move_to','move_to'),('read_state','read'),('stop','stop')]],
            frames=self.profile['frames'],units=dict(position='m',angle='rad'),static_limits=self.profile['limits']))
        return self

    async def _call(self,op,params=None):
        # The server checks this before routing even read/reset requests. A
        # restarted Nav instance must never inherit an older provider's authority.
        return await self.rpc.call(op,dict(params or {},_backend_instance=self.backend_instance))

    def _scope(self,value):
        for k,v in dict(robot_id=self.robot_id,resource=self.resource,boot_id=self.clock.boot_id,backend_instance=self.backend_instance).items():
            if value.get(k)!=v:raise fail('BACKEND_IDENTITY','Nav scope or instance changed')

    def _context(self,record):
        record=_native.validate_model('DispatchRecord',record)
        r=_wire('DispatchRecord',record)
        context={k:r[k] for k in ('resource','backend_instance','control_epoch','boot_id','hard_deadline_ns','backend_goal_id')}
        context.update(robot_id=r['task']['robot_id'],task_id=r['task']['task_id'],limits=r['motion']['limits'])
        self._scope(context)
        if r['motion']['frame'] not in self.profile['frames']:raise fail('UNSUPPORTED_FRAME','Nav frame unavailable')
        if any(r['motion']['limits'][k]>v for k,v in self.profile['limits'].items()):raise fail('LIMIT_EXCEEDED','Nav profile cap exceeded')
        return r,context

    async def dispatch(self,record):
        r,context=self._context(record);m=r['motion']
        goal=dict(id=r['backend_goal_id'],source='sdk',frame=m['frame'],x=m['x'],y=m['y'],execution=context)
        if m['yaw'] is not None:goal['yaw']=m['yaw']
        status=self._snapshot(await self._call('dispatch',dict(goal=goal)),r['backend_goal_id'])
        if (status['backend_goal_id'],status['backend_instance'],status['control_epoch'])!=(record['backend_goal_id'],self.backend_instance,record['control_epoch']):raise fail('BACKEND_IDENTITY','dispatch acknowledgement mismatch')
        return dict(kind='accepted',value=record['backend_goal_id'])

    async def lookup(self,backend_goal_id):
        status=self._snapshot(await self._call('lookup',dict(goal_id=backend_goal_id)),backend_goal_id)
        if status['backend_instance']!=self.backend_instance or status['backend_goal_id']!=backend_goal_id:raise fail('BACKEND_IDENTITY','lookup scope mismatch')
        if status.get('result') and status['result']['final_pose']['source_id']!=self.profile['sources']['pose']:raise fail('BACKEND_IDENTITY','arrival source differs from configured pose source')
        return status

    def _snapshot(self,value,goal_id):
        if not self.source_validation:return _decode('BackendSnapshot',value)
        nav_source.fields(value,'source_protocol snapshot arrival')
        if value['source_protocol']!=self.source_validation['protocol']:raise fail('BACKEND_PROTOCOL','source lookup protocol')
        status=_decode('BackendSnapshot',value['snapshot']);arrival=value['arrival']
        if status['backend_goal_id']!=goal_id or status['backend_instance']!=self.backend_instance:raise fail('BACKEND_IDENTITY','source lookup scope')
        if status['phase']!='succeeded':
            if arrival is not None or status.get('result') is not None:raise ValueError('unexpected arrival')
            return status
        nav_source.fields(arrival,'execution basis completed_at')
        execution=arrival['execution']
        nav_source.fields(execution,'robot_id resource task_id backend_goal_id backend_instance control_epoch boot_id hard_deadline_ns limits')
        self._scope(execution);nav_source.ident(execution['task_id']);_decode('Limits',execution['limits'])
        if execution['backend_goal_id']!=goal_id or nav_source.uint(execution['control_epoch'])!=status['control_epoch']:raise ValueError('arrival execution mismatch')
        result=value['snapshot']['result'];completed=arrival['completed_at'];lo,hi=nav_source.interval(completed)
        if completed!=result['completed_at'] or completed['clock_domain']!=self.clock.boot_id or hi>min(self.clock.monotonic_ns(),nav_source.uint(execution['hard_deadline_ns'])):raise ValueError('arrival completion mismatch')
        b=arrival['basis'];policy=self.source_validation['policy']['pose']
        deadline=nav_source.valid_until(b,policy,boot_id=self.clock.boot_id,simulated=self.profile['simulation'],now_ns=lo)
        if hi>=deadline or hi>=nav_source.interval(b['source_timestamp'])[0]+self.profile['max_state_age_ns']:raise ValueError('arrival dependency expired')
        final=result['final_pose'];nav_source.pose_geometry(final)
        if final['source_id']!=self.profile['sources']['pose'] or final['source_id']!=b['source_id'] or final['source_timestamp']!=b['source_timestamp'] or b['reset_ref'] is None:raise ValueError('arrival pose basis mismatch')
        return status

    async def cancel(self,backend_goal_id,control_epoch):
        await self._call('cancel',dict(goal_id=backend_goal_id,backend_instance=self.backend_instance,control_epoch=str(control_epoch)))

    async def retire(self,record):
        _,context=self._context(record)
        return _decode('TaskFenceReceipt',await self._call('retire',context))

    def _resource(self,resource):
        if resource!=self.resource:raise fail('RESOURCE_UNAVAILABLE','Nav resource mismatch')

    async def revoke(self,resource,control_epoch):
        self._resource(resource)
        return _decode('FenceReceipt',await self._call('revoke',dict(control_epoch=str(control_epoch))))

    async def rearm(self,resource,expected_epoch,new_epoch,reason):
        self._resource(resource)
        value=await self._call('rearm',dict(expected_epoch=str(expected_epoch),new_epoch=str(new_epoch),reason=reason))
        self._scope(value)
        if value.get('armed') is not True or value.get('control_epoch')!=str(new_epoch):raise fail('BACKEND_UNCONFIRMED','Nav reset not confirmed')
        return _native.validate_model('RearmReceipt',dict(robot_id=self.robot_id,resource=resource,control_epoch=new_epoch))

    async def renew(self,renewal):
        r=_wire('LeaseRenewal',renewal);self._scope(r)
        await self._call('renew',r)

    def _source(self,part,sources,now):
        value=sources[part]['value']
        if value.get('source_id')!=self.profile['sources'][part] or value.get('valid') is not True:raise fail('STATE_UNAVAILABLE','Nav source identity/validity missing')
        if type(value.get('simulated')) is not bool or value['simulated'] is not self.profile['simulation']:raise fail('STATE_UNAVAILABLE','source mode must match profile')
        stamp=_decode('SourceTime',value['source_timestamp'])
        deadline=local_deadline(stamp,boot_id=self.clock.boot_id,max_age_ns=self.profile['max_state_age_ns'])
        if now>=deadline or stamp['value_ns']+stamp['uncertainty_ns']>now:raise fail('STATE_STALE','Nav source is stale or in future')
        return value,stamp

    def _validate_pose_source(self,value,now_ns,*,part='pose',reset_ref=None):
        if part=='pose':nav_source.pose_geometry(value)
        b=nav_source.parse_basis(value['basis'])
        if (value['source_id']!=b['source_id'] or value['source_timestamp']!=b['source_timestamp']
            or nav_source.boolean(value['valid'])!=b['valid'] or nav_source.boolean(value['simulated'])!=b['simulated']):raise ValueError('source mirrors')
        return nav_source.valid_until(b,self.source_validation['policy'][part],boot_id=self.clock.boot_id,
            simulated=self.profile['simulation'],now_ns=now_ns,reset_ref=reset_ref)

    async def read_state(self):
        return (await self.read_verified_state()).state

    async def read_verified_state(self):
        value=await self._call('read_state');self._scope(value['gate'])
        now=self.clock.monotonic_ns();sources=value['sources']
        pose,stamp=self._source('pose',sources,now)
        nav_source.pose_geometry(pose)
        loc,loc_stamp=self._source('localization',sources,now)
        chassis,chassis_stamp=self._source('chassis',sources,now)
        if loc.get('status')!=0 or chassis.get('fault_clear') is not True:raise fail('STATE_UNAVAILABLE','Nav localization/chassis not healthy')
        availability_stamp=min((loc_stamp,chassis_stamp),key=lambda x:x['value_ns']-x['uncertainty_ns'])
        state=_native.validate_model('RobotState',dict(robot_id=self.robot_id,frame=pose['frame'],x=pose['x'],y=pose['y'],yaw=pose['yaw'],
            source_id=pose['source_id'],source_timestamp=stamp,valid=True,
            availability=dict(online=True,fault=None,occupied=value['gate'].get('reason')=='lease',observed_at=availability_stamp)))
        deadline=verify_local_state(state,robot_id=self.robot_id,frame='map',now_ns=now,boot_id=self.clock.boot_id,max_age_ns=self.profile['max_state_age_ns'])
        if self.source_validation:
            ref=nav_source.reset(value['reset_ref'])
            deadline=min(deadline,self._validate_pose_source(pose,now,reset_ref=ref),
                         self._validate_pose_source(loc,now,part='localization',reset_ref=ref))
        return VerifiedState(state,deadline)

    async def read_evidence(self,resource):
        self._resource(resource)
        result=_decode('StopEvidence',await self._call('evidence'))
        if (result['robot_id'],result['resource'],result['source_id'])!=(self.robot_id,self.resource,self.profile['sources']['chassis']):raise fail('BACKEND_IDENTITY','stop feedback source mismatch')
        return result
