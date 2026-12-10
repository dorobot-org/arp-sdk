"""Authenticated adapters share this dispatcher; no transport owns task state."""
from __future__ import annotations
import json
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import ExecutionAuthContext
from .store import fail
from .versions import NO_BASE, OLD_CLIENT, SCHEMAS, V1, V1_CONTROL, V2, refused


def wire(kind, value):
    return json.loads(_native.encode_model(kind, value))


class ExecutionRpc:
    def __init__(self, coordinator, verifier):
        if "_discovery" in coordinator.definitions:
            raise ValueError("_discovery is reserved for execution discovery")
        self.coordinator = coordinator
        self.verifier = verifier

    def authenticate(self, token):
        return ExecutionAuthContext(self.verifier.verify(token))

    async def handle_bytes(self, token, raw, *, route_robot, events=False, schema=V1):
        """One frame from a route serving ``schema``; a frame of another schema is refused like any invalid frame."""
        auth = self.authenticate(token)
        if schema not in SCHEMAS:raise ValueError('unknown execution schema')
        decode = _native.validate_request if schema == V1 else _native.validate_request_v2
        request = decode(raw.decode('utf-8'))
        return await self.handle(auth, request, route_robot=route_robot, events=events, schema=schema)

    def backend_binding(self, auth, robot_id, resource):
        """The arm-exec/2 binding of a resource (P12c M5), a read beside the robot-exec/2 frames."""
        return self.coordinator.backend_binding(auth, robot_id, resource)

    async def handle(self, auth, request, *, route_robot, events=False, schema=V1):
        # This API also validates trusted in-process callers, using the same model.
        if schema not in SCHEMAS:raise ValueError('unknown execution schema')
        request = _native.validate_model('Request' if schema == V1 else 'RequestV2', request)
        try:
            if request['robot_id'] != route_robot:
                raise fail('ROUTE_MISMATCH', 'payload robot must match endpoint route')
            value = await (self._dispatch if schema == V1 else self._dispatch_v2)(auth, request, events)
            outcome = dict(status='ok', value=value)
        except SdkError as error:
            outcome = dict(status='error', error=wire('SdkError', {
                key:getattr(error,key) for key in ('code','category','retry_advice','submission','request_id','task_id','detail')}))
        except Exception:
            # A failed operation may have durably accepted before the failure.
            # Never return "not submitted" for an unclassified server exception.
            outcome = dict(status='error', error=wire('SdkError',dict(
                code='INTERNAL_ERROR',category='internal',retry_advice='query',submission='unknown',
                request_id=None,task_id=None,detail='execution service failed; reconcile before further work')))
        result = dict(schema=schema,call_id=request['call_id'],outcome=outcome)
        raw = json.dumps(result,separators=(',',':'),allow_nan=False).encode()
        if len(raw)>1024*1024:raise fail('RESPONSE_TOO_LARGE','response exceeds wire bound')
        return raw

    async def _dispatch(self, auth, request, events):
        c = self.coordinator
        s = c.sessions
        s._auth(auth)
        robot = request['robot_id']
        op = request['operation']['op']
        p = request['operation']['params']
        if events and op not in ('watch_task','subscribe_state'):
            raise fail('INVALID_OPERATION','events endpoint only permits observation')
        if op == 'discover':
            return [wire('DeviceDefinition',d) for r,d in c.definitions.items() if c.has_base(r)
                    and s.policy.decide_execution(auth.principal.subject,r,'read',tenant=auth.principal.tenant).allowed]
        if c.schema(robot) == V2 and not c.has_base(robot):
            # A robot without a base has no robot-exec/1 view at all: every frame is refused (EPYC loopback F2).
            if not any(s.policy.decide_execution(auth.principal.subject,robot,permission,tenant=auth.principal.tenant).allowed
                       for permission in ('read','move_to','arm.move','gripper.move','stop','rearm')):
                raise fail('PERMISSION_DENIED','execution requires explicit authorization')
            raise refused('SCHEMA_TOO_OLD',NO_BASE)
        if op in V1_CONTROL and c.schema(robot) == V2:
            # An old client may observe and stop a multi-component robot, never control it (spec §2.1).
            if not any(s.policy.decide_execution(auth.principal.subject,robot,permission,tenant=auth.principal.tenant).allowed
                       for permission in ('read','move_to','stop','rearm')):
                raise fail('PERMISSION_DENIED','execution requires explicit authorization')
            raise refused('SCHEMA_TOO_OLD',OLD_CLIENT)
        # Owner-scoped session operations must also match the requested robot/resource.
        if op in ('claim','heartbeat','release_session','get_session'):
            session=s.get(auth,p['session_id'],schema=V1)['session']
            if session['robot_id']!=robot or ('resource' in p and p['resource']!=session['resource']):
                raise fail('ROUTE_MISMATCH','session is bound to another robot/resource')
        if op == 'open_session':return wire('Session',s.open(auth,robot,p['resource']))
        if op == 'claim':return wire('Session',s.claim(auth,p['session_id']))
        if op == 'heartbeat':return wire('SessionSnapshot',s.heartbeat(auth,p['session_id'],p['sequence'],schema=V1))
        if op == 'get_session':return wire('SessionSnapshot',s.get(auth,p['session_id'],schema=V1))
        if op == 'release_session':
            snapshot=s.release(auth,p['session_id'],schema=V1)
            await c._send_actions(c.supervisor.tick())
            return wire('SessionSnapshot',snapshot)
        if op == 'submit_move_to':return wire('Submission',await c.submit(auth,robot,**p))
        if op == 'request_cancel':
            self._v1_task(auth,robot,p['task_id'])
            handle=dict(robot_id=robot,task_id=p['task_id'],service_epoch=p['service_epoch'])
            return wire('TaskSnapshot',await c.cancel(auth,handle,p['cancel_request_id']))
        if op == 'stop':return wire('StopHandle',await c.stop(auth,robot,**p))
        if op == 'rearm':
            result=wire('RearmReceipt',await c.rearm(auth,robot,**p))
            return result['control_epoch']
        if op == 'get_stop':
            # Ownership is checked by the store; stop-only operators can observe
            # their own stop without receiving general robot read access.
            if not any(s.policy.decide_execution(auth.principal.subject,robot,permission,tenant=auth.principal.tenant).allowed for permission in ('read','stop')):
                raise fail('PERMISSION_DENIED','stop observation requires read or stop permission')
            return wire('StopSnapshot',c.get_stop_v1(auth.identity,robot,p['stop_request_id']))
        s.authorize(auth,robot,'read')
        if op == 'describe':return wire('DeviceDefinition',c._definition(robot))
        if op in ('read_state','subscribe_state'):
            state=await self._base_state(robot)
            if op=='subscribe_state':return [wire('WireEvent',dict(kind='state',value=state))]
            return wire('RobotState',state)
        return self._observe(auth,robot,op,p)

    async def _base_state(self, robot):
        """The base state: the single provider's, or the base component's on a robot-exec/2 robot."""
        c = self.coordinator
        if c.schema(robot) == V2:
            providers=[c._provider((robot,'base'))]
        else:
            providers=[provider for (r,_),provider in c.providers.items() if r==robot]
        if len(providers)!=1:raise fail('RESOURCE_UNAVAILABLE','single-resource state provider required')
        state=_native.validate_model('RobotState',await c._io(providers[0].read_state()))
        if state['robot_id']!=robot:raise fail('BACKEND_IDENTITY','state robot mismatch')
        return state

    def _v1_task(self, auth, robot, task_id):
        """A robot-exec/1 client sees the base view of a multi-component robot: base tasks only."""
        c = self.coordinator
        if c.schema(robot) == V2 and c.store.get_task_v2(auth.identity,robot,task_id)['resource'] != 'base':
            raise refused('SCHEMA_TOO_OLD',OLD_CLIENT)

    def _observe(self, auth, robot, op, p, schema=V1):
        """Task observation shared by both schemas; the caller has checked read permission. robot-exec/2 gets
        TaskSnapshotV2 and WireEventV2."""
        c = self.coordinator
        if op == 'lookup_submission':return wire('Submission',c.store.lookup_submission(auth.identity,robot,p['request_id']))
        if op in ('get_task','watch_task'):
            if schema == V1:
                self._v1_task(auth,robot,p['task_id'])
                snapshot,task_kind,event_kind=c.store.get_task(auth.identity,robot,p['task_id']),'TaskSnapshot','WireEvent'
            else:
                snapshot,task_kind,event_kind=c.store.get_task_v2(auth.identity,robot,p['task_id']),'TaskSnapshotV2','WireEventV2'
            if op=='get_task':return wire(task_kind,snapshot)
            cursor=p.get('cursor')
            if cursor==snapshot['cursor']:return []
            result=[]
            if cursor and (cursor['service_epoch']!=snapshot['cursor']['service_epoch'] or cursor['event_seq']+1!=snapshot['cursor']['event_seq']):
                result.append(wire(event_kind,dict(kind='gap',value=dict(cursor=cursor))))
            result.append(wire(event_kind,dict(kind='task',value=snapshot)))
            return result
        raise fail('INVALID_OPERATION','operation unavailable')

    async def _dispatch_v2(self, auth, request, events):
        c = self.coordinator
        s = c.sessions
        s._auth(auth)
        robot = request['robot_id']
        op = request['operation']['op']
        p = request['operation']['params']
        if events and op not in ('watch_task','subscribe_state'):
            raise fail('INVALID_OPERATION','events endpoint only permits observation')
        if op == 'discover':
            return [wire('DiscoveryEntry',dict(robot_id=r,schemas=[c.schema(r)],definition=c.definitions_v2.get(r)))
                    for r in c.definitions
                    if s.policy.decide_execution(auth.principal.subject,r,'read',tenant=auth.principal.tenant).allowed]
        c._definition(robot)
        if c.schema(robot) != V2:
            raise refused('SCHEMA_MISMATCH','this robot is served with robot-exec/1')
        if op in ('claim','heartbeat','release_session','get_session'):
            if s.get(auth,p['session_id'],schema=V2)['session']['robot_id']!=robot:
                raise fail('ROUTE_MISMATCH','session is bound to another robot')
        if op == 'open_session':return wire('SessionV2',s.open_robot(auth,robot))
        if op == 'claim':return wire('SessionV2',await c.claim(auth,robot,p['session_id'],p['resources']))
        if op == 'heartbeat':return wire('SessionSnapshotV2',s.heartbeat(auth,p['session_id'],p['sequence'],schema=V2))
        if op == 'get_session':return wire('SessionSnapshotV2',s.get(auth,p['session_id'],schema=V2))
        if op == 'release_session':
            snapshot=s.release(auth,p['session_id'],schema=V2)
            await c._send_actions(c.supervisor.tick())
            return wire('SessionSnapshotV2',snapshot)
        if op == 'submit_motion':return wire('Submission',await c.submit_motion(auth,robot,**p))
        if op == 'stop':return wire('StopSnapshotV2',await c.stop(auth,robot,scope=p['scope'],stop_request_id=p['stop_request_id']))
        if op == 'get_stop':
            if not any(s.policy.decide_execution(auth.principal.subject,robot,permission,tenant=auth.principal.tenant).allowed for permission in ('read','stop')):
                raise fail('PERMISSION_DENIED','stop observation requires read or stop permission')
            return wire('StopSnapshotV2',c.get_stop_v2(auth.identity,robot,p['stop_request_id']))
        if op == 'request_cancel':
            handle=dict(robot_id=robot,task_id=p['task_id'],service_epoch=p['service_epoch'])
            await c.cancel(auth,handle,p['cancel_request_id'])
            return wire('TaskSnapshotV2',c.store.get_task_v2(auth.identity,robot,p['task_id']))
        if op == 'rearm':
            result=wire('RearmReceipt',await c.rearm(auth,robot,**p))
            return result['control_epoch']
        if op in ('describe','read_state','subscribe_state','lookup_submission','get_task','watch_task'):
            s.authorize(auth,robot,'read')
            if op == 'describe':return wire('DeviceDefinitionV2',c.definitions_v2[robot])
            if op in ('read_state','subscribe_state'):
                if not c.has_base(robot):
                    # A robot without a base has no base pose: ArmRobotStateV2 is its arm part (null while the arm
                    # reports no stamped sample) and each resource's control state, never an invented pose.
                    arm=await c.read_arm_state(robot)
                    with s.lock:
                        resources=[dict(resource=r,control_epoch=s.resource(robot,r).control_epoch,latched=s.resource(robot,r).latched)
                                   for r in s.domain(robot,'arm')]
                    state=_native.validate_model('ArmRobotStateV2',dict(robot_id=robot,arm=arm,resources=resources))
                    if op=='subscribe_state':return [wire('WireEventV2',dict(kind='arm_state',value=state))]
                    return wire('ArmRobotStateV2',state)
                # The arm part, while an arm component reports a stamped sample (arm-exec/2 state); otherwise null.
                arm=await c.read_arm_state(robot) if (robot,'arm') in c.providers else None
                state=_native.validate_model('RobotStateV2',dict(await self._base_state(robot),arm=arm))
                if op=='subscribe_state':return [wire('WireEventV2',dict(kind='state',value=state))]
                return wire('RobotStateV2',state)
            return self._observe(auth,robot,op,p,V2)
        raise fail('INVALID_OPERATION','operation unavailable')
