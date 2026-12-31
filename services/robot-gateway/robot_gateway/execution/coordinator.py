"""One durable execution authority, with provider I/O outside decision locks."""
from __future__ import annotations
import asyncio
import contextlib
import json
from collections import defaultdict
from typing import Any
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from ..ratelimit import MotionRateLimits
from .evidence import local_deadline, verify_local_state, verify_feedback_after_fence, verify_component_after_fence
from .fences import FenceContext, VerifiedFence, VerifiedStop
from .provider import ExecutionProvider, SourceValidatedProvider, VerifiedState
from .sessions import CLAIM_PERMISSION, LOCK_ORDER, ExecutionSessions
from .store import fail, uint, weakest
from .supervisor import Supervisor
from .versions import RESOURCE_ORDER, V1, V2, v1_definition_view

_TERMINAL={"succeeded","failed","cancelled","timed_out"}
# robot-exec/2 policies (design 2026-12-06 §3.2), profile flags whose default is the conservative value.
DEFAULT_POLICIES={"arm_requires_still_base":True,"gripper_during_arm":True}
MOTION_RESOURCE={"move_to":"base","arm_named":"arm","arm_joints":"arm","arm_pose":"arm","arm_relative":"arm","vla_policy":"arm","gripper":"gripper"}


def _error(code:str, detail:str, record:dict) -> dict:
    return dict(code=code,category="execution",retry_advice="query",submission="accepted",
                request_id=record["request_id"],task_id=record["task"]["task_id"],detail=detail)


class ExecutionCoordinator:
    def __init__(self,sessions:ExecutionSessions,supervisor:Supervisor,*,providers:dict[tuple[str,str],ExecutionProvider],
                 definitions:dict[str,dict],max_state_age_ns:int|None,provider_timeout_s:float,observation_source:Any=None,
                 policies:dict[str,dict]|None=None,motion_rate_limits:MotionRateLimits|None=None):
        # max_state_age_ns bounds base state and arrival; None only when no robot has a base (arm-only robots).
        if max_state_age_ns is None:
            if any(resource=="base" for _,resource in providers):
                raise fail("INVALID_ARGUMENT","a base needs an explicit source age")
        elif not uint(max_state_age_ns):
            raise fail("INVALID_ARGUMENT","explicit source age required")
        if not 0<provider_timeout_s<3600:
            raise fail("INVALID_ARGUMENT","explicit provider deadline required")
        self.sessions,self.supervisor,self.store=sessions,supervisor,sessions.store
        self.motion_rate_limits=motion_rate_limits
        self.providers=dict(providers)
        # definitions: the robot-exec/1 view of every robot; definitions_v2: robots with several components.
        self.definitions,self.definitions_v2={},{}
        for robot,d in definitions.items():
            resources=[r for (owner,r) in self.providers if owner==robot]
            if "components" in d:
                d=_native.validate_model("DeviceDefinitionV2",d)
                listed=[c["resource"] for c in d["components"]]
                if sorted(resources,key=lambda r:RESOURCE_ORDER.index(r) if r in RESOURCE_ORDER else len(RESOURCE_ORDER))!=listed:
                    raise ValueError(f"{robot}: robot-exec/2 components must be exactly its providers' resources")
                self.definitions_v2[robot]=d
                d=v1_definition_view(d)
            elif len(resources)>1:
                raise ValueError(f"{robot}: a robot with more than one component requires a robot-exec/2 definition")
            self.definitions[robot]=_native.validate_model("DeviceDefinition",d)
        self.max_state_age_ns,self.provider_timeout_s=max_state_age_ns,provider_timeout_s
        self.observation_source=observation_source
        self._locks=defaultdict(asyncio.Lock)
        # Stop-domain members whose rearm attempt runs, from its first check to its return: reconcile starts no proof
        # of them and a second rearm is refused, so nothing new revokes anew between the attempt's evidence reads and
        # its backend rearm. A reconcile proof already under way is caught by ArmProvider's proven-fence check
        # (scoped review, I1; the rearm is then refused, fail-closed).
        self._rearming:set[tuple[str,str]]=set()
        self._workers:dict[str,asyncio.Task]={}
        # Arm-exec/2 tasks accepted while their stop domain settles: never dispatched yet; reconcile() starts them
        # (ARM_EXEC.md note 8, RFC D5).
        self._held:set[str]=set()
        # Tasks whose retire was answered NO_FENCE_STOP (an arm_command without the settle stop): their settlement
        # ends in a domain revoke, so they hold back no sibling.
        self._stopless:set[str]=set()
        self._last_health:dict[tuple[str,str],int]={}
        self._health_holds=defaultdict(set)  # outstanding private withdrawals by resource/operation
        # Held operations the backend reported superseded: operation -> (binding, fence_seq of the fence that
        # superseded it), and per resource the latest confirmed revoke as (binding, fence_seq).
        self._superseded_holds=defaultdict(dict)
        self._revoked_through:dict[tuple[str,str],tuple[dict,int]]={}
        self.policies={}
        for robot,flags in (policies or {}).items():
            if set(flags)-set(DEFAULT_POLICIES) or not all(type(v) is bool for v in flags.values()):
                raise ValueError("policies: arm_requires_still_base and gripper_during_arm are booleans")
            self.policies[robot]=dict(DEFAULT_POLICIES,**flags)
        # The base's latest confirmed fence (design §3.2 still-base proof): set when a base fence is confirmed,
        # voided by a newer base fence, a base acceptance or a base lease. Admission refreshes its evidence.
        self._still:dict[tuple[str,str],FenceContext]={}

    def _private_provider(self, key):
        return getattr(self._provider(key), 'protocol', None) == 'nav-exec/2'

    def _arm(self, key) -> bool:
        """An arm or gripper resource served over arm-exec/2 (one provider for the whole stop domain)."""
        return getattr(self.providers.get(key), 'protocol', None) == 'arm-exec/2'

    def _execution(self, key) -> dict:
        """The arm component's execution policy (health and lease TTLs, renewal period, rearm budgets): user values
        from the profile, never defaulted."""
        policy = getattr(self._provider(key), 'execution', None)
        if policy is None:
            raise fail("EXECUTION_POLICY_MISSING", "the arm profile gives no execution policy (health and lease TTLs)")
        return policy

    def _lease_policy(self, key) -> dict:
        if not self._arm(key):
            return {}
        policy = self._execution(key)
        return dict(lease_ns=policy['lease_ttl_ns'], period_ns=policy['renewal_period_ns'])

    def _domain_revision(self, key) -> int:
        """The stop_revision one arm-exec/2 revoke carries: the highest of its stop domain's members'."""
        members = self.sessions.domain(*key) or (key[1],)
        return max(int(self.store.resource_status(key[0], r)['stop_revision']) for r in members)

    async def _arm_health(self, key) -> None:
        """Keep the arm's health current: one pulse with the profile TTL once a third of it has passed. A failed
        pulse latches the stop domain and raises."""
        provider = self._provider(key)
        ttl = self._execution(key)['health_ttl_ns']
        now = self.store.check_clock()
        if key in self._last_health and now - self._last_health[key] < ttl // 3:
            return
        try:
            await self._io(provider.health(now))
        except BaseException:
            with self.sessions.lock:
                self.sessions.queue_revoke(self.sessions.resource(*key), 'health_unavailable')
            raise
        self._last_health[key] = now

    def _reserve_private(self, key, epoch, record=None):
        p=self._provider(key)
        revision=int(self.store.resource_status(*key)['stop_revision'])
        target=dict(task_id=record['task']['task_id'],backend_goal_id=record['backend_goal_id']) if record else None
        return self.store.reserve_fence('retire' if record else 'revoke',p.fence_scope(epoch),target,revision)

    async def _private_fence(self,key,request,record=None):
        p=self._provider(key)
        operation=request.value['operation_id']
        proof=self._still.get(key) if key[1]=='base' else None
        # A new base fence voids the still-base proof; resending the very fence it rests on does not (an idempotent
        # reconcile resend while the base is latched), unless that resend fails.
        resend=proof is not None and proof.request==request
        if key[1]=='base' and not resend:self._still.pop(key,None)
        self._health_holds[key].add(operation)
        try:
            try:
                if request.value['kind']=='retire':
                    verified=await self._io(p.retire(record,fence_request=request))
                else:
                    verified=await self._io(p.revoke(key[1],int(request.value['control_epoch']),fence_request=request))
            except SdkError as error:
                if error.code=='FENCE_SUPERSEDED':
                    self._hold_until_revoked(key,operation,request.value['binding'],int(error.summary['current_fence_seq']))
                raise
            if not isinstance(verified,VerifiedFence) or verified.context.request!=request:
                raise fail('RECOVERY_UNPROVEN','typed matching fence required')
            context=self.store.confirm_fence(request,verified.context.value['ack'])
        except BaseException:
            if resend:self._still.pop(key,None)
            raise
        if key[1]=='base':self._still[key]=context
        self._health_holds[key].discard(operation)
        if request.value['kind']=='revoke':
            self._revoked(key,request.value['binding'],int(context.value['ack']['fence_seq']))
        return VerifiedFence(context)

    def _hold_until_revoked(self,key,operation,binding,superseding_seq):
        """A superseded fence is never acknowledged. Its hold now waits for a driver-confirmed revoke of the same gate
        binding at or after the fence that superseded it, which withdraws at least as much; lost or unanswered fences
        keep their hold (P4B shakedown 9 relocalization_reset: the supervisor's revoke, superseded by the
        coordinator's own replacement, was never revisited and held health for good)."""
        self._superseded_holds[key][operation]=(binding,superseding_seq)
        self._release_superseded(key)

    def _revoked(self,key,binding,fence_seq):
        old=self._revoked_through.get(key)
        if old is None or old[0]!=binding or old[1]<fence_seq:self._revoked_through[key]=(binding,fence_seq)
        self._release_superseded(key)

    def _release_superseded(self,key):
        through=self._revoked_through.get(key)
        if through is None:return
        for operation,(binding,seq) in list(self._superseded_holds[key].items()):
            if binding==through[0] and seq<=through[1]:
                self._health_holds[key].discard(operation);del self._superseded_holds[key][operation]

    async def _private_stop(self,key,request,record=None):
        # Bounded work per poll; durable supersession mappings retain progress.
        replacement=self.store.replacement_fence(request)
        if replacement!=request:
            self._health_holds[key].add(replacement.value['operation_id'])
            self._health_holds[key].discard(request.value['operation_id'])
            record=None
        request=replacement
        for _ in range(4):
            context=self.store.get_fence(request.value['operation_id'])
            try:
                verified=await self._private_fence(key,request,record)
                context=verified.context
                stopped=await self._io(self._provider(key).read_evidence(key[1],fence=context))
                if not isinstance(stopped,VerifiedStop) or stopped.context!=context:
                    raise fail('RECOVERY_UNPROVEN','typed matching stop window required')
                verify_feedback_after_fence(stopped.evidence,int(context.value['receipt_ns']),whole_window=True)
                return verified,stopped
            except SdkError as error:
                if error.code!='FENCE_SUPERSEDED':raise
                old_operation=request.value['operation_id']
                request=self.store.supersede_fence(context if context is not None else request,error.summary)
                self._health_holds[key].add(request.value['operation_id'])
                self._health_holds[key].discard(old_operation)
                with self.sessions.lock:
                    target=self.sessions.resource(*key)
                    target.latched=True
                    target.owner=None
                record=None
        raise fail('STOP_PENDING','backend fences are still converging')

    async def _send_health(self):
        if not self.store.healthy:return
        arms={}
        for key,p in self.providers.items():
            if self._arm(key):
                if getattr(p,'execution',None) is not None:arms.setdefault(id(p),key)
                continue
            if not self._private_provider(key) or self._health_holds[key]:continue
            try:
                now=self.store.check_clock()
                # Only a healthy supervisor cycle reaches here. Health is not a task lease.
                ttl=p.profile['execution']['health_ttl_ns']
                if key in self._last_health and now-self._last_health[key]<ttl//3:continue
                sequence=self.store.allocate_health_sequence(p.binding)
                pulse=dict(binding=p.binding,simulated=p.profile['simulation'],sequence=str(sequence),issued_at_ns=str(now),valid_until_ns=str(uint(now+ttl)))
                await self._io(p.health(pulse))
                self._last_health[key]=now
            except Exception:
                with self.sessions.lock:self.sessions.queue_revoke(self.sessions.resource(*key),'health_unavailable')
        for key in arms.values():
            try:await self._arm_health(key)
            except Exception:pass   # the domain is latched already

    async def _io(self,awaitable):
        return await asyncio.wait_for(awaitable,self.provider_timeout_s)

    def _provider(self,key:tuple[str,str])->ExecutionProvider:
        try:return self.providers[key]
        except KeyError:raise fail("RESOURCE_UNAVAILABLE","execution backend is not configured") from None

    def schema(self,robot_id:str)->str:
        """The one execution schema this robot is served with."""
        return V2 if robot_id in self.definitions_v2 else V1

    def has_base(self,robot_id:str)->bool:
        """Whether the robot has a base; one without (an arm-only robot) has no robot-exec/1 view and no base state."""
        return (robot_id,"base") in self.providers

    def _flag(self,robot_id:str,name:str)->bool:
        return self.policies.get(robot_id,DEFAULT_POLICIES)[name]

    def still_basis(self,robot_id:str)->FenceContext|None:
        """The base fence whose verified window is the robot's current still-base proof, if any."""
        return self._still.get((robot_id,'base'))

    def _reserved(self,robot_id:str,resource:str)->bool:
        """A task holds the resource until its stop is confirmed and its reservation released."""
        return (robot_id,resource) in self.providers and self.store.resource_status(robot_id,resource)["task_id"] is not None

    def _policy_locked(self,robot_id:str,resource:str,basis:FenceContext|None)->None:
        """The admission rules that need no I/O. Run again under the decision lock just before acceptance."""
        if self.schema(robot_id)!=V2:return
        still=self._flag(robot_id,"arm_requires_still_base")
        if resource=="base":
            if still and any(self._reserved(robot_id,r) for r in ("arm","gripper")):
                raise fail("ARM_ACTIVE","an arm or gripper task is active")
            return
        if still and (self._reserved(robot_id,"base") or basis is None or self._still.get((robot_id,"base"))!=basis):
            raise fail("BASE_NOT_STILL","the base has no current verified stop window")
        sibling="gripper" if resource=="arm" else "arm"
        if not self._flag(robot_id,"gripper_during_arm") and self._reserved(robot_id,sibling):
            raise fail("ARM_ACTIVE","the arm and the gripper move one at a time on this robot")

    async def _base_still(self,robot_id:str)->FenceContext:
        """Refresh the still-base proof: evidence for the base's latest fence, checked with the frozen base window
        rules. FENCE_SUPERSEDED, STOP_PENDING, no reply or a failed check all mean BASE_NOT_STILL."""
        key=(robot_id,"base")
        basis=self._still.get(key)
        if basis is None or self._reserved(*key):raise fail("BASE_NOT_STILL","the base has no current verified stop window")
        try:
            stopped=await self._io(self._provider(key).read_evidence("base",fence=basis))
            if not isinstance(stopped,VerifiedStop) or stopped.context!=basis:
                raise fail("RECOVERY_UNPROVEN","typed matching stop window required")
            verify_feedback_after_fence(stopped.evidence,int(basis.value["receipt_ns"]),whole_window=True)
        except Exception as error:
            raise fail("BASE_NOT_STILL","the base stop window could not be confirmed") from error
        return basis

    async def claim(self,auth,robot_id:str,session_id:str,resources:list[str])->dict:
        """Claim a set for a robot-exec/2 session: resource locks in LOCK_ORDER, then one store transaction."""
        if self.schema(robot_id)!=V2:raise fail("INVALID_OPERATION","claiming a set needs a robot-exec/2 robot")
        self.require_available(robot_id)
        if not isinstance(resources,(list,tuple)) or any(r not in LOCK_ORDER for r in resources):
            raise fail("INVALID_ARGUMENT","claim names resources from base, arm, gripper")
        async with self._ordered_locks(robot_id,resources):
            with self.sessions.lock:
                if self.sessions._owned(auth,session_id).value["robot_id"]!=robot_id:
                    raise fail("SESSION_UNAVAILABLE","session belongs to another robot")
                return self.sessions.claim_set(auth,session_id,list(resources))

    @contextlib.asynccontextmanager
    async def _ordered_locks(self,robot_id:str,resources):
        """The resource locks, always taken in LOCK_ORDER (base < arm < gripper)."""
        async with contextlib.AsyncExitStack() as stack:
            for resource in sorted(set(resources),key=LOCK_ORDER.index):
                await stack.enter_async_context(self._locks[(robot_id,resource)])
            yield

    async def admit_motion(self,auth,robot_id:str,*,session_id:str,control_epoch:int,resource:str)->FenceContext|None:
        """Whether a robot-exec/2 motion on ``resource`` may be accepted now; returns the still-base proof it relied on."""
        if self.schema(robot_id)!=V2:raise fail("INVALID_OPERATION","motions on resources need a robot-exec/2 robot")
        if resource not in CLAIM_PERMISSION:raise fail("INVALID_ARGUMENT","resource is base, arm or gripper")
        self.sessions.authorize(auth,robot_id,CLAIM_PERMISSION[resource])
        self.require_available(robot_id)
        with self.sessions.lock:
            self._live_claim(auth,robot_id,resource,session_id,control_epoch)
            self._policy_locked(robot_id,resource,self._still.get((robot_id,"base")))
        basis=None
        if resource!="base" and self._flag(robot_id,"arm_requires_still_base"):
            basis=await self._base_still(robot_id)
        with self.sessions.lock:
            self._live_claim(auth,robot_id,resource,session_id,control_epoch)
            self._policy_locked(robot_id,resource,basis)
        return basis

    async def submit_motion(self,auth,robot_id:str,*,session_id:str,control_epoch:int,request_id:dict,
                            definition_version:str,resource:str,motion:dict)->dict:
        """robot-exec/2 submit_motion. move_to runs the base path; arm and gripper motions run over arm-exec/2."""
        motion=_native.validate_model("Motion",motion)
        if MOTION_RESOURCE[motion["kind"]]!=resource:raise fail("INVALID_ARGUMENT","motion kind does not act on this resource")
        # A retry after a lost reply finds its accepted request before any admission check (as robot-exec/1).
        if resource=="base":
            move={k:v for k,v in motion.items() if k!="kind"}
            existing=self._submitted(auth,robot_id,request_id,definition_version,resource,move)
        else:
            if self.schema(robot_id)!=V2:raise fail("INVALID_OPERATION","motions on resources need a robot-exec/2 robot")
            existing=self._submitted_component(auth,robot_id,request_id,definition_version,resource,motion)
            if not existing:self._execution((robot_id,resource))
        if existing:return existing
        basis=await self.admit_motion(auth,robot_id,session_id=session_id,control_epoch=control_epoch,resource=resource)
        if resource=="base":
            return await self.submit(auth,robot_id,session_id=session_id,control_epoch=control_epoch,request_id=request_id,
                                     definition_version=definition_version,resource=resource,motion=move,
                                     _admission=lambda:self._policy_locked(robot_id,resource,basis))
        return await self._submit_component(auth,robot_id,session_id=session_id,control_epoch=control_epoch,
                                            request_id=request_id,definition_version=definition_version,
                                            resource=resource,motion=motion,basis=basis)

    @staticmethod
    def _component_semantic(resource:str,definition_version:str,motion:dict)->bytes:
        """The request digest input of an arm or gripper motion: canonical JSON of what was asked."""
        if not isinstance(definition_version,str) or not definition_version:
            raise fail("INVALID_ARGUMENT","definition_version required")
        return json.dumps(dict(operation="submit_motion",resource=resource,definition_version=definition_version,
                               motion=motion),sort_keys=True,separators=(",",":"),allow_nan=False).encode()

    def _submitted_component(self,auth,robot_id:str,request_id:dict,definition_version:str,resource:str,motion:dict):
        self.sessions.authorize(auth,robot_id,CLAIM_PERMISSION[resource])
        semantic=self._component_semantic(resource,definition_version,motion)
        existing=self.store.find_request(auth.identity,robot_id,request_id,semantic)
        return {"kind":"accepted","value":existing.handle} if existing else None

    async def _submit_component(self,auth,robot_id:str,*,session_id:str,control_epoch:int,request_id:dict,
                                definition_version:str,resource:str,motion:dict,basis)->dict:
        """Accept an arm or gripper motion: the admission rules are rechecked under the decision lock, in the same
        transaction as the reservation, then its worker dispatches it over arm-exec/2."""
        key=(robot_id,resource)
        if self.definitions_v2[robot_id]["definition_version"]!=definition_version:
            raise fail("DEFINITION_MISMATCH","capability version changed")
        self._execution(key)
        try:self._provider(key).wire_motion(motion)     # a robot frame the arm maps, a motion arm-exec/2 takes
        except ValueError:raise fail("INVALID_ARGUMENT","motion outside arm-exec/2's Motion") from None
        semantic=self._component_semantic(resource,definition_version,motion)
        async with self._locks[key]:
            with self.sessions.lock:
                existing=self.store.find_request(auth.identity,robot_id,request_id,semantic)
                if existing:return {"kind":"accepted","value":existing.handle}
                session,target=self._live_claim(auth,robot_id,resource,session_id,control_epoch)
                self._policy_locked(robot_id,resource,basis)
                if request_id["namespace_id"]!=session.value["namespace_id"]:
                    raise fail("NAMESPACE_EXPIRED","new execution must use this session's namespace")
                now=self.store.check_clock()
                hard=uint(now+motion["budget_ns"])
                if motion.get("valid_until") is not None:
                    hard=min(hard,local_deadline(motion["valid_until"],boot_id=self.sessions.clock.boot_id))
                if hard<=now:raise fail("REQUEST_EXPIRED","request deadline passed")
                intent=dict(backend_instance=target.backend_instance,resource=resource,control_epoch=control_epoch,
                            boot_id=self.sessions.clock.boot_id,motion=motion,hard_deadline_ns=hard)
                decision=self.store.accept(auth.identity,robot_id,request_id,semantic,intent,session_id=session_id,
                                           motion_rate_limits=self.motion_rate_limits)
                if decision.created:self._start_dispatch(decision.handle["task_id"])
                return {"kind":"accepted","value":decision.handle}

    def _start_dispatch(self,task_id:str)->None:
        worker=asyncio.create_task(self._dispatch(task_id),name="dispatch-"+task_id)
        self._workers[task_id]=worker
        worker.add_done_callback(lambda task,tid=task_id:self._workers.pop(tid,None) if self._workers.get(tid) is task else None)

    def backend_binding(self,auth,robot_id:str,resource:str)->dict:
        """The arm-exec/2 instance behind an arm or gripper resource, for a caller with ``read``: the
        ``backend_instance`` (the arm_api instance_id) and ``boot_id`` the provider is bound to (P12c M5), so an
        operator-side stop port can be checked against the very arm_command instance the gateway drives. An
        invalidated binding is never handed out. With it, read in one pass under the sessions lock, the resource's
        ``latched``, ``control_epoch`` (the first rearm's ``expected_epoch``, which a latched claim does not give)
        and ``latch_reason`` (null unless latched), the same values read_state reports."""
        self._definition(robot_id)
        self.sessions.authorize(auth,robot_id,"read")
        key=(robot_id,resource)
        if not self._arm(key):raise fail("RESOURCE_UNAVAILABLE","only an arm-exec/2 resource has an arm binding")
        provider=self._provider(key)
        if provider.invalid:
            raise fail("BACKEND_IDENTITY","the arm-exec/2 binding is invalidated; its provider requires a restart")
        binding=provider.binding
        with self.sessions.lock:
            target=self.sessions.resource(robot_id,resource)
            latched,epoch=target.latched,target.control_epoch
            reason=(self.store.resource_status(robot_id,resource)["reason"] or None) if latched else None
        return dict(resource=resource,backend_instance=binding["backend_instance"],boot_id=binding["boot_id"],
                    latched=latched,control_epoch=str(epoch),latch_reason=reason)

    async def read_arm_state(self,robot_id:str)->dict|None:
        """The arm part of a robot-exec/2 state; None while the arm reports no stamped sample or cannot be read."""
        key=(robot_id,"arm")
        if not self._arm(key):return None
        try:return _native.validate_model("ArmState",await self._io(self._provider(key).read_arm_state()))
        except Exception:return None

    def require_available(self,robot_id:str)->None:
        """New claims need every component valid; an invalid one needs a restart (no hot rebind, spec §3.1)."""
        self._definition(robot_id)
        for (robot,resource),provider in self.providers.items():
            if robot==robot_id and getattr(provider,'invalid',False):
                raise fail("ROBOT_UNAVAILABLE",f"component {resource} is invalid; its provider requires a restart")

    def _definition(self,robot_id:str)->dict:
        try:return self.definitions[robot_id]
        except KeyError:raise fail("ROBOT_UNAVAILABLE","robot is not configured") from None

    async def _read_provider_state(self,key:tuple[str,str])->tuple[dict,int]:
        provider=self._provider(key)
        private_deadline=None
        if isinstance(provider,SourceValidatedProvider):
            verified=await self._io(provider.read_verified_state())
            if not isinstance(verified,VerifiedState):raise fail("STATE_UNAVAILABLE","verified snapshot required")
            state=verified.state;private_deadline=uint(verified.fresh_until_ns)
        else:state=await self._io(provider.read_state())
        state=_native.validate_model("RobotState",state)
        now=self.store.check_clock()
        deadline=verify_local_state(state,robot_id=key[0],frame=state["frame"],now_ns=now,
            boot_id=self.sessions.clock.boot_id,max_age_ns=self.max_state_age_ns)
        if private_deadline is not None:deadline=min(deadline,private_deadline)
        if now>=deadline:raise fail("STATE_STALE","provider source deadline passed")
        return state,deadline

    async def _fresh(self,record:dict)->int:
        state,deadline=await self._read_provider_state((record["task"]["robot_id"],record["resource"]))
        if state['frame']!=record['motion']['frame']:raise fail("STATE_UNAVAILABLE","pose frame differs from goal")
        return deadline

    def _live_claim(self,auth,robot_id,resource,session_id,epoch):
        session=self.sessions._owned(auth,session_id)
        self.sessions._live(session,self.store.check_clock())
        target=self.sessions.resource(robot_id,resource)
        if (target.latched or target.owner!=session_id or session.value["robot_id"]!=robot_id
            or session.claims().get(resource)!=epoch or target.control_epoch!=epoch):
            raise fail("NO_CONTROL","a current unlatched claim is required")
        return session,target

    def _submitted(self,auth,robot_id:str,request_id:dict,definition_version:str,resource:str,motion:dict):
        """The accepted reply for a request already recorded with identical content; REQUEST_CONFLICT if different."""
        self.sessions.authorize(auth,robot_id,"move_to")
        motion=_native.validate_model("MoveTo",motion)
        semantic=_native.semantic_submission(dict(resource=resource,definition_version=definition_version,motion=motion))
        existing=self.store.find_request(auth.identity,robot_id,request_id,semantic)
        return {"kind":"accepted","value":existing.handle} if existing else None

    async def submit(self,auth,robot_id:str,*,session_id:str,control_epoch:int,request_id:dict,
                     definition_version:str,resource:str,motion:dict,_admission=None)->dict:
        existing=self._submitted(auth,robot_id,request_id,definition_version,resource,motion)
        if existing:return existing
        motion=_native.validate_model("MoveTo",motion)
        semantic=_native.semantic_submission(dict(resource=resource,definition_version=definition_version,motion=motion))
        definition=self._definition(robot_id)
        if definition["definition_version"]!=definition_version:raise fail("DEFINITION_MISMATCH","capability version changed")
        operation=next((op for op in definition["operations"] if op["name"]=="move_to"),None)
        if operation is None or motion["frame"] not in definition["frames"]:raise fail("UNSUPPORTED_OPERATION","operation or frame unavailable")
        for permission in operation["required_permissions"]:
            if not permission.startswith("execution."):raise fail("PERMISSION_DENIED","unsupported permission policy")
            self.sessions.authorize(auth,robot_id,permission.removeprefix("execution."))
        if any(motion["limits"][k]>definition["static_limits"][k] for k in ("linear_speed_m_s","angular_speed_rad_s")):
            raise fail("LIMIT_EXCEEDED","requested limits exceed device definition")
        if motion["mode"]=="static_target":
            self.sessions.authorize(auth,robot_id,"static_target")
            if operation["observation_policy"]!="static_target":raise fail("OBSERVATION_REQUIRED","operation requires an observation basis")
        else:
            if self.observation_source is None:raise fail("OBSERVATION_UNAVAILABLE","observation source has not been registered")
            actual=_native.validate_model("ObservationRef",await self._io(self.observation_source(motion["observation"])))
            if any(actual.get(k)!=motion["observation"][k] for k in ("source_id","sample_id","source_timestamp")):
                raise fail("OBSERVATION_UNAVAILABLE","observation reference does not match trusted source")
        key=(robot_id,resource)
        state,source_deadline=await self._read_provider_state(key)
        async with self._locks[key]:
            with self.sessions.lock:
                # Recheck under the decision lock; another caller may have
                # accepted this request while state I/O was in flight.
                existing=self.store.find_request(auth.identity,robot_id,request_id,semantic)
                if existing:return {"kind":"accepted","value":existing.handle}
                session,target=self._live_claim(auth,robot_id,resource,session_id,control_epoch)
                if _admission is not None:_admission()
                if request_id["namespace_id"]!=session.value["namespace_id"]:
                    raise fail("NAMESPACE_EXPIRED","new execution must use this session's namespace")
                now=self.store.check_clock()
                verify_local_state(state,robot_id=robot_id,frame=motion["frame"],now_ns=now,boot_id=self.sessions.clock.boot_id,max_age_ns=self.max_state_age_ns)
                if now>=source_deadline:raise fail("STATE_STALE","provider source expired before acceptance")
                hard=uint(now+motion["budget_ns"])
                if motion.get("valid_until") is not None:
                    hard=min(hard,local_deadline(motion["valid_until"],boot_id=self.sessions.clock.boot_id))
                if motion["mode"]=="observation_bound":
                    obs=motion["observation"]
                    stamp=actual["source_timestamp"]
                    if stamp["value_ns"]+stamp["uncertainty_ns"]>now:
                        raise fail("OBSERVATION_UNAVAILABLE","observation sample interval is in the future")
                    effective_age=min(obs["max_age_ns"],actual["max_age_ns"])
                    hard=min(hard,local_deadline(stamp,boot_id=self.sessions.clock.boot_id,max_age_ns=effective_age))
                if hard<=now:raise fail("REQUEST_EXPIRED","request or observation deadline passed")
                intent=dict(backend_instance=target.backend_instance,resource=resource,control_epoch=control_epoch,
                            boot_id=self.sessions.clock.boot_id,motion=motion,hard_deadline_ns=hard)
                decision=self.store.accept(auth.identity,robot_id,request_id,semantic,intent,session_id=session_id,
                                           motion_rate_limits=self.motion_rate_limits)
                if decision.created:
                    if resource=='base':self._still.pop(key,None)   # a base dispatch voids the still-base proof
                    self._start_dispatch(decision.handle["task_id"])
                return {"kind":"accepted","value":decision.handle}

    async def _dispatch(self,task_id:str)->None:
        item=self.store.internal_task(task_id)
        record=item["dispatch"]
        key=(record["task"]["robot_id"],record["resource"])
        try:
            if self._arm(key):
                # No pose source bounds an arm motion: its hard deadline and lease do. Health must be current.
                fresh=record["hard_deadline_ns"]
                await self._arm_health(key)
            else:fresh=await self._fresh(record)
            async with self._locks[key]:
                with self.sessions.lock:
                    item=self.store.internal_task(task_id)
                    if item["snapshot"]["phase"] in _TERMINAL or item["dispatch_state"]!="never":return
                    if item["snapshot"]["phase"]=="cancelling":return
                    if self._arm(key) and self._domain_settling(key,task_id):
                        # Dispatch nothing to a stop domain while one of its motions settles (ARM_EXEC.md note 8):
                        # the gate drops commands while the settle stop is issued, and a motion ACTIVE meanwhile
                        # makes that stop's evidence MOTION_ACTIVE. The task stays accepted, never dispatched.
                        self._held.add(task_id);return
                    self.supervisor.activate(record,item["session_id"],fresh_until_ns=fresh,**self._lease_policy(key))
                    if not self.store.mark_dispatch_possible(task_id):return
                    actions=self.supervisor.tick()
            await self._send_actions(actions)
            # A cancel/stop may have won while renewal I/O was in flight.
            async with self._locks[key]:
                with self.sessions.lock:
                    current=self.store.internal_task(task_id)["snapshot"]
                    if current["phase"]!="accepted" or self.sessions.resource(*key).latched:return
                    if self.store.check_clock()>=fresh:raise fail("STATE_STALE","provider source expired before dispatch")
            receipt=_native.validate_model("BackendReceipt",await self._io(self._provider(key).dispatch(record)))
            async with self._locks[key]:
                with self.sessions.lock:
                    current=self.store.internal_task(task_id)["snapshot"]
                    if current["phase"] in _TERMINAL or current["phase"]=="cancelling":return
                    if receipt["kind"]=="accepted" and receipt["value"]==record["backend_goal_id"]:
                        self.store.update_task(task_id,phase="running")
                    elif receipt["kind"]=="rejected" and self._arm(key):
                        # The arm's own refusal (e.g. "arm-exec/2 REFUSED limits") reaches the client (P12c M4).
                        self._fault_task(record,receipt["value"]["code"],receipt["value"]["detail"] or "arm-exec/2 refused the motion",refused=True)
                    else:
                        self._fault_task(record,"BACKEND_UNKNOWN","backend execution was rejected or is unconfirmed")
            await self._send_actions(self.supervisor.tick())
        except asyncio.CancelledError:
            raise
        except Exception as error:
            async with self._locks[key]:
                with self.sessions.lock:
                    try:
                        current=self.store.internal_task(task_id)["snapshot"]
                        if current["phase"] in _TERMINAL:return
                        if current["phase"]=="cancelling":
                            # Cancellation won the decision lock. A lost dispatch
                            # reply changes certainty, not that ordered decision.
                            self.store.record_reconciliation(task_id,None,"dispatch reply lost after cancellation")
                            self.supervisor.deactivate(task_id)
                            self.sessions.queue_revoke(self.sessions.resource(*key),"cancel_dispatch_unknown")
                        else:
                            self._fault_task(record,getattr(error,"code","BACKEND_UNKNOWN"),str(error))
                    except SdkError:
                        self.sessions.queue_revoke(self.sessions.resource(*key),"store_unavailable")
            await self._send_actions(self.supervisor.tick())

    def _fault_task(self,record:dict,code:str,detail:str,*,refused:bool=False)->None:
        """Fail the task and latch its stop domain. ``refused``: the arm refused the dispatch before its driver (a
        definite refusal: the motion id is not recorded), so nothing moved and there is no motion to retire (E7d)."""
        task_id=record["task"]["task_id"]
        target=self.sessions.resource(record["task"]["robot_id"],record["resource"])
        if target.control_epoch==record["control_epoch"]:self.sessions.queue_revoke(target,code)
        self.supervisor.deactivate(task_id)
        phase="timed_out" if self.sessions.clock.monotonic_ns()>=record["hard_deadline_ns"] else "failed"
        fenced=self.store.fence_dispatch(task_id)
        if fenced or refused:
            self.store.update_task(task_id,phase=phase,stop_status="not_executed",error=_error(code,detail,record),
                evidence=dict(kind="not_executed",evidence=dict(task_id=task_id,control_epoch=record["control_epoch"],dispatch_fenced=fenced)))
        else:self.store.update_task(task_id,phase=phase,stop_status="stopping",error=_error(code,detail,record))

    def _not_dispatched(self,record:dict,code:str,detail:str)->None:
        """End a held task, which was never sent: fenced from dispatch, not executed, and no revoke (nothing moved)."""
        task_id=record["task"]["task_id"]
        if not self.store.fence_dispatch(task_id):return
        phase="timed_out" if self.sessions.clock.monotonic_ns()>=record["hard_deadline_ns"] else "failed"
        self.store.update_task(task_id,phase=phase,stop_status="not_executed",error=_error(code,detail,record),
            evidence=dict(kind="not_executed",evidence=dict(task_id=task_id,control_epoch=record["control_epoch"],dispatch_fenced=True)))
        if not self.sessions.resource(record["task"]["robot_id"],record["resource"]).latched:
            self.store.release_reservation(task_id)

    async def _send_actions(self,actions:list[dict])->None:
        """Send renewals and revokes: in order per resource, resources in parallel, so that one provider that
        hangs never delays another's revoke (design §3.3)."""
        groups:dict[tuple[str,str],list[dict]]={}
        for action in actions:
            groups.setdefault((action["value"]["robot_id"],action["value"]["resource"]),[]).append(action)
        await asyncio.gather(*(self._send_group(key,group) for key,group in groups.items()))

    def _revoke_unconfirmed(self,value:dict)->None:
        try:self.store.mark_stop_unknown(value["robot_id"],value["resource"],value["control_epoch"])
        except SdkError:pass

    async def _send_group(self,key:tuple[str,str],actions:list[dict])->None:
        for action in actions:
            value=action["value"]
            try:
                if action["kind"]=="renew":
                    with self.sessions.lock:
                        item=self.store.internal_task(value["task_id"])
                        target=self.sessions.resource(*key)
                        if target.latched or target.control_epoch!=value["control_epoch"] or item["snapshot"]["phase"] not in {"accepted","running"}:continue
                        if key[1]=='base':self._still.pop(key,None)   # a lease voids the still-base proof
                    await self._io(self._provider(key).renew(value))
                else:
                    if self._private_provider(key):
                        request=self._reserve_private(key,value['control_epoch'])
                        receipt=(await self._private_fence(key,request)).receipt
                    elif self._arm(key):
                        receipt=_native.validate_model("FenceReceipt",await self._io(self._provider(key).revoke(
                            value["resource"],value["control_epoch"],stop_revision=self._domain_revision(key))))
                    else:
                        receipt=_native.validate_model("FenceReceipt",await self._io(self._provider(key).revoke(value["resource"],value["control_epoch"])))
                    expected=dict(robot_id=value["robot_id"],resource=value["resource"],control_epoch=value["control_epoch"],backend_instance=value["backend_instance"],revoked=True)
                    if receipt!=expected:
                        self._revoke_unconfirmed(value);continue
                    try:self.store.save_resource_fence(receipt)
                    except SdkError:pass
            except Exception:
                if action["kind"]!="renew":self._revoke_unconfirmed(value)
                if action["kind"]=="renew":
                    with self.sessions.lock:
                        target=self.sessions.resource(*key)
                        if target.control_epoch==value["control_epoch"]:
                            try:phase=self.store.internal_task(value["task_id"])["snapshot"]["phase"]
                            except SdkError:phase=None
                            # A target that was retired while this I/O was in
                            # flight cannot latch its successor on a late error.
                            if not self.store.healthy or phase in {"accepted","running"}:
                                self.sessions.queue_revoke(target,"renewal_failed")

    async def drain(self)->None:
        failure:BaseException|None=None
        while self._workers:
            workers=list(self._workers.items())
            try:
                results=await asyncio.gather(*(worker for _,worker in workers),return_exceptions=True)
            finally:
                for tid,worker in workers:
                    if worker.done() and self._workers.get(tid) is worker:
                        self._workers.pop(tid,None)
            for result in results:
                if isinstance(result,BaseException) and (
                    failure is None or (isinstance(failure,Exception) and not isinstance(result,Exception))
                ):
                    failure=result
        if failure is not None:
            raise failure

    def get_task(self,auth,handle:dict)->dict:
        auth=self.sessions._auth(auth)
        handle=_native.validate_model("TaskHandle",handle)
        snapshot=self.store.get_task(auth.identity,handle["robot_id"],handle["task_id"])
        if snapshot["handle"]!=handle:raise fail("STALE_EPOCH","task handle belongs to another service history")
        return snapshot

    async def cancel(self,auth,handle:dict,cancel_request_id:str)->dict:
        snapshot=self.get_task(auth,handle)
        record=self.store.get_dispatch(handle["task_id"])
        # The permission of the task's kind: move_to for the base, arm.move / gripper.move for the arm's resources.
        self.sessions.authorize(auth,handle["robot_id"],CLAIM_PERMISSION.get(record["resource"],"move_to"))
        key=(handle["robot_id"],record["resource"])
        async with self._locks[key]:
            with self.sessions.lock:
                snapshot=self.store.record_cancel(auth.identity,handle,cancel_request_id)
                if snapshot["phase"] in _TERMINAL:return snapshot
                self.supervisor.deactivate(handle["task_id"])
                if self.store.fence_dispatch(handle["task_id"]):
                    snapshot=self.store.update_task(handle["task_id"],phase="cancelled",stop_status="not_executed",
                        evidence=dict(kind="not_executed",evidence=dict(task_id=handle["task_id"],control_epoch=record["control_epoch"],dispatch_fenced=True)))
                    target=self.sessions.resource(*key)
                    if not target.latched:self.store.release_reservation(handle["task_id"])
                    return snapshot
        # Retire, not the cancel reply, is the execution fence. For nav-exec/2 the durable
        # retire goes first and the legacy cancel only cleans up the planner: sent first, the
        # gate retired the target under its own fence, superseding this retire and latching
        # the resource (Orin P4A shakedown; user decision 2026-12-04: a cancel stays armed).
        # arm-exec/2 likewise retires first, and its cancel is never sent: the retire stops the ACTIVE motion under
        # its own fence, whose evidence proves the stop. A cancel would end the motion before any fence; only an
        # arm_command with the settle stop (442ff01) could still prove that, and the wire cannot tell (ruling, Task 8).
        private=self._private_provider(key) or self._arm(key)
        if private:await self._settle_task(handle["task_id"])
        if not self._arm(key):
            try:await self._io(self._provider(key).cancel(record["backend_goal_id"],record["control_epoch"]))
            except Exception:pass
        if not private:await self._settle_task(handle["task_id"])
        return self.get_task(auth,handle)

    async def _settle_task(self,task_id:str)->None:
        item=self.store.internal_task(task_id)
        record=item["dispatch"]
        key=(record["task"]["robot_id"],record["resource"])
        provider=self._provider(key)
        revision=int(self.store.resource_status(*key)['stop_revision'])
        if self._private_provider(key):
            try:
                request=self._reserve_private(key,record['control_epoch'],record)
                verified,stopped=await self._private_stop(key,request,record)
                evidence=stopped.evidence
                fence_ns=int(verified.context.value['receipt_ns'])
                if verified.context.request.value['kind']=='revoke':
                    # A local fault superseded task retirement: resource recovery,
                    # never ordinary completion/release under the former session.
                    proof=dict(fence=verified.receipt,evidence=evidence,revision=int(verified.context.request.value['stop_revision']),context=verified.context)
                    with self.sessions.lock:self._confirm_scope(key,record['control_epoch'],proof)
                    return
                self.store.save_task_fence(task_id,verified.receipt)
            except Exception as error:
                if isinstance(error,SdkError) and error.code=='STOP_PENDING':return
                with self.sessions.lock:
                    target=self.sessions.resource(*key)
                    if target.control_epoch==record['control_epoch']:self.sessions.queue_revoke(target,'retirement_unknown')
                return
        elif self._arm(key):
            settled=await self._settle_arm(task_id,item,record,key,provider)
            if settled is None:return
            evidence,fence_ns=settled
        else:
            try:
                receipt=_native.validate_model("TaskFenceReceipt",await self._io(provider.retire(record)))
                fence_ns=self.store.save_task_fence(task_id,receipt)
            except Exception:
                with self.sessions.lock:
                    target=self.sessions.resource(*key)
                    if target.control_epoch==record["control_epoch"]:self.sessions.queue_revoke(target,"retirement_unknown")
                return
            try:
                evidence=_native.validate_model("StopEvidence",await self._io(provider.read_evidence(record["resource"])))
            except Exception as error:
                # An actual gate acknowledgement can say the stationary window is
                # still pending. The target is already retired; keep its reservation
                # until proof arrives, without turning ordinary completion into a
                # scope fault. Missing/unknown transport results remain faults.
                if isinstance(error,SdkError) and error.code=="STOP_PENDING":return
                with self.sessions.lock:
                    target=self.sessions.resource(*key)
                    if target.control_epoch==record["control_epoch"]:self.sessions.queue_revoke(target,"stop_evidence_unknown")
                return
        async with self._locks[key]:
            with self.sessions.lock:
                target=self.sessions.resource(*key)
                if target.control_epoch!=record["control_epoch"]:return
                if self._private_provider(key) and int(self.store.resource_status(*key)["stop_revision"])!=revision:return
                # The persisted receipt fences this goal only, not the whole
                # epoch. Independently check the physical evidence.
                try:
                    if self._arm(key):verify_component_after_fence(evidence,fence_ns)
                    else:verify_feedback_after_fence(evidence,fence_ns)
                    self.sessions.validate_stop_evidence(target,record["control_epoch"],evidence,self.store.check_clock())
                except SdkError:
                    # Evidence the gateway's own checks reject is not positive either: past the settle bound the stop
                    # domain is revoked (ARM_EXEC.md note 8), as for STOP_PENDING.
                    if self._arm(key) and self.store.check_clock()-fence_ns>=self._settle_bound_ns(key):
                        self.sessions.queue_revoke(target,"stop_evidence_unknown")
                    return
                current=self.store.internal_task(task_id)["snapshot"]
                phase="cancelled" if current["phase"]=="cancelling" else current["phase"]
                if phase not in _TERMINAL:return
                stopped=dict(evidence_v2=evidence) if self._arm(key) else dict(evidence=dict(kind="stopped",evidence=evidence))
                self.store.update_task(task_id,phase=phase,stop_status="confirmed",**stopped)
                self._release_if_owner(task_id,item,target)

    def _release_if_owner(self,task_id:str,item:dict,target)->None:
        """Release a settled task's reservation while its session still holds the resource unlatched."""
        session=self.sessions._sessions.get(item["session_id"])
        if not target.latched and session and not session.released and session.claimed and target.owner==item["session_id"] and self.sessions.clock.monotonic_ns()<session.value["expires_at_ns"]:
            self.store.release_reservation(task_id)

    async def _settle_arm(self,task_id:str,item:dict,record:dict,key,provider):
        """Retire the task's motion (its finality fence), then ask for the stop evidence of that fence. A plan-only
        success never moved: not_executed.

        The settle stop (dora-moveit 442ff01, ARM_EXEC.md note 8): the retire of an executed motion that has ended,
        sent once no motion of its stop domain is ACTIVE, stops the arm, and the evidence after that fence proves
        the stop with no revoke, latch or rearm. So an ended motion is retired only once no other task of its domain
        may be moving, and one motion of the domain settles at a time (the adapter holds one stop at a time); the
        dispatch worker holds the domain's new motions meanwhile. Evidence still STOP_PENDING past the gateway's
        bound (_settle_bound_ns) revokes the domain, as NOT_FOUND and FENCE_SUPERSEDED do (retirement_unknown).
        An arm_command without the settle stop (arm-exec/2 before 442ff01; the wire cannot tell) answers the retire
        of an ended motion NO_FENCE_STOP: that proves no stop, so the stop domain is revoked and the scope proof
        confirms the task (ruling, Task 8, kept for those arms).
        Returns (evidence, fence_ns) to check, or None when settlement goes on later or by the scope proof."""
        def revoke(reason):
            with self.sessions.lock:
                target=self.sessions.resource(*key)
                if target.control_epoch==record["control_epoch"]:self.sessions.queue_revoke(target,reason)
        # A later pass of the same settlement (the first read was STOP_PENDING) reuses the retire it already holds and
        # the fence it saved: a retire is final, and a duplicate one can meet FENCE_SUPERSEDED once arm_command has
        # evicted it from its bounded journal after a revoke, which latched retirement_unknown after every executed
        # success (C3 #41). Without both, the task retires (again): fail closed on any doubt, as before.
        fence_ns=self.store.task_fence_ns(task_id)
        own=self.store.get_task_v2(item["principal"],key[0],task_id)
        plan_only=own["phase"]=="succeeded" and own["result"] is not None and own["result"]["executed"] is False
        if fence_ns is None or not provider.retire_held(record):
            # An ended motion waits to retire while another task of its domain may move or has a settle stop in
            # flight (note 8); a cancel retires at once (its retire is the stop), and a plan-only success stops
            # nothing either way.
            if item["snapshot"]["phase"] in _TERMINAL and not plan_only and self._retire_waits(key,task_id):return None
            try:
                receipt=_native.validate_model("TaskFenceReceipt",await self._io(provider.retire(record)))
                fence_ns=self.store.save_task_fence(task_id,receipt)
            except Exception:
                revoke("retirement_unknown");return None
        if plan_only:
            async with self._locks[key]:
                with self.sessions.lock:
                    target=self.sessions.resource(*key)
                    if target.control_epoch!=record["control_epoch"]:return None
                    self.store.update_task(task_id,stop_status="not_executed",evidence=dict(kind="not_executed",
                        evidence=dict(task_id=task_id,control_epoch=record["control_epoch"],dispatch_fenced=False)))
                    self._release_if_owner(task_id,item,target)
            return None
        try:
            evidence=_native.validate_model("StopEvidenceV2",await self._io(provider.read_evidence(record["resource"],task_id=task_id)))
        except Exception as error:
            if isinstance(error,SdkError) and error.code=="STOP_PENDING":
                # Positive within the bound, or revoke: a settle fence's stop report can fall out of the arm's kept
                # history, or a newer stop can leave it issued, and then it stays STOP_PENDING (note 8).
                if self.store.check_clock()-fence_ns<self._settle_bound_ns(key):return None
                revoke("stop_evidence_unknown");return None
            detail=getattr(error,"arm_detail",None)
            if detail=="NO_FENCE_STOP":self._stopless.add(task_id)
            # The proof of a finished motion (NO_FENCE_STOP), or one blocked by a moving sibling (MOTION_ACTIVE),
            # revokes the whole stop domain: it waits while the sibling's task is live, holding this reservation,
            # instead of cancelling the sibling's motion (review I2). Nothing new starts on this resource meanwhile.
            # A held sibling (never dispatched) is not the motion MOTION_ACTIVE reports, and it waits for this very
            # settle: only a dispatched sibling is waited for then.
            if detail in ("NO_FENCE_STOP","MOTION_ACTIVE") and self._sibling_live(key,dispatched=detail=="MOTION_ACTIVE"):
                return None
            revoke("retire_without_stop" if detail=="NO_FENCE_STOP" else "stop_evidence_unknown")
            return None
        return evidence,fence_ns

    def _settle_bound_ns(self,key)->int:
        """How long a retire's stop evidence may stay STOP_PENDING before the stop domain is revoked (ARM_EXEC.md note
        8: not positive within the gateway's own bound), from the arm's profile: its rearm provider budget (the bound
        the gateway already gives an arm-side stop and recovery round trip) plus its evidence window."""
        return self._execution(key)["rearm_budgets_ns"]["provider"]+self._provider(key).stop_evidence["window_ns"]

    def _domain_holders(self,key,task_id:str):
        """(task_id, internal task) of each other task holding a resource of key's stop domain at that resource's
        current epoch (a task holds its resource until its stop is proven and its reservation released)."""
        robot_id=key[0]
        for resource in self.sessions.domain(*key):
            holder=self.store.resource_status(robot_id,resource)["task_id"]
            if holder is None or holder==task_id:continue
            other=self.store.internal_task(holder)
            if other["dispatch"]["control_epoch"]==self.sessions.resource(robot_id,resource).control_epoch:yield holder,other

    def _settling(self,task_id:str,item:dict)->bool:
        """Whether a dispatched task has ended or is being cancelled and its stop is not proven yet, with a settle
        stop still possible (a retire answered NO_FENCE_STOP ends in a domain revoke instead)."""
        snapshot=item["snapshot"]
        return (item["dispatch_state"]=="possible" and task_id not in self._stopless
                and (snapshot["phase"] in _TERMINAL or snapshot["phase"]=="cancelling")
                and snapshot["stop_status"] not in ("confirmed","not_executed"))

    def _domain_settling(self,key,task_id:str)->bool:
        """Whether another task of key's stop domain is settling: nothing is dispatched to the domain meanwhile."""
        return any(self._settling(holder,other) for holder,other in self._domain_holders(key,task_id))

    def _retire_waits(self,key,task_id:str)->bool:
        """Whether an ended motion's retire must wait: another task of its domain was dispatched and has not ended
        (it may be ACTIVE, so the retire could stop nothing), or has a settle stop in flight (retired, evidence not
        in yet). A held task was never dispatched and never makes another wait."""
        for holder,other in self._domain_holders(key,task_id):
            if other["dispatch_state"]=="possible" and other["snapshot"]["phase"] not in _TERMINAL:return True
            if self._settling(holder,other) and self.store.task_fence_ns(holder) is not None:return True
        return False

    async def _start_held(self)->None:
        """Start each held task once its stop domain has settled. One held past its deadline, or whose domain latched
        or moved to another epoch meanwhile, ends not executed: it was never sent."""
        for task_id in sorted(self._held):
            record=self.store.internal_task(task_id)["dispatch"]
            key=(record["task"]["robot_id"],record["resource"])
            async with self._locks[key]:
                with self.sessions.lock:
                    item=self.store.internal_task(task_id)
                    # A worker still listed may have held the task this very loop iteration (its done-callback pops
                    # it later): the task stays held and the next pass looks again.
                    if task_id in self._workers:continue
                    if item["snapshot"]["phase"]!="accepted" or item["dispatch_state"]!="never":
                        self._held.discard(task_id);continue
                    target=self.sessions.resource(*key)
                    if self.sessions.clock.monotonic_ns()>=record["hard_deadline_ns"]:
                        self._held.discard(task_id)
                        self._not_dispatched(record,"EXECUTION_EXPIRED","hard execution deadline passed while its stop domain settled")
                    elif target.latched or target.control_epoch!=record["control_epoch"]:
                        self._held.discard(task_id)
                        self._not_dispatched(record,"GATE_LATCHED","its stop domain latched while the motion was held")
                    elif not self._domain_settling(key,task_id):
                        self._held.discard(task_id);self._start_dispatch(task_id)

    def _sibling_live(self,key,*,dispatched:bool=False)->bool:
        """Whether another resource of the key's stop domain holds a task that has not ended (with dispatched, only
        one that was dispatched: a held task never was)."""
        robot_id,resource=key
        for other in self.sessions.domain(robot_id,resource):
            if other==resource:continue
            holder=self.store.resource_status(robot_id,other)["task_id"]
            if holder is None:continue
            task=self.store.internal_task(holder)
            if dispatched and task["dispatch_state"]=="never":continue
            if task["snapshot"]["phase"] not in _TERMINAL:return True
        return False

    def _robot_resources(self,robot_id:str)->list[str]:
        return [r for r in LOCK_ORDER if (robot_id,r) in self.providers]

    async def stop(self,auth,robot_id:str,resource:str|None=None,stop_request_id:str|None=None,*,scope:dict|None=None):
        """robot-exec/1: ``stop(auth, robot, resource, id)`` returns the StopHandle; on a multi-component robot it
        stops the whole robot (spec §2.1). robot-exec/2: ``stop(auth, robot, scope=..., stop_request_id=id)``
        returns the StopSnapshotV2; a resource scope stops that resource's stop domain (spec §3.3)."""
        if scope is not None:
            if self.schema(robot_id)!=V2:raise fail("INVALID_OPERATION","a stop scope needs a robot-exec/2 robot")
            scope=_native.validate_model("StopScope",scope)
            if scope.get("robot"):
                resources,digest_key=self._robot_resources(robot_id),"scope:robot"
                handle_resource=resources[0]
            else:
                handle_resource=scope["resource"]
                self.sessions.resource(robot_id,handle_resource)
                resources,digest_key=self.sessions.domain(robot_id,handle_resource),"scope:resource:"+handle_resource
            await self._scoped_stop(auth,robot_id,resources,stop_request_id,digest_key,handle_resource,scope)
            return self.get_stop_v2(auth.identity,robot_id,stop_request_id)
        if self.schema(robot_id)==V2:
            self.sessions.resource(robot_id,resource)
            decision=await self._scoped_stop(auth,robot_id,self._robot_resources(robot_id),stop_request_id,resource,resource,{"robot":True})
            return decision.snapshot["handle"]
        key=(robot_id,resource)
        async with self._locks[key]:
            with self.sessions.lock:decision=self.sessions.request_stop(auth,robot_id,resource,stop_request_id)
        if decision.created:await self._send_actions(self.supervisor.tick())
        return decision.snapshot["handle"]

    async def _scoped_stop(self,auth,robot_id,resources,stop_request_id,digest_key,handle_resource,scope):
        """Record and latch every resource in one transaction, then send every revoke in parallel."""
        auth=self.sessions._auth(auth)
        try:
            async with self._ordered_locks(robot_id,resources):
                with self.sessions.lock:
                    decision=self.sessions.request_scoped_stop(auth,robot_id,resources,stop_request_id,digest_key=digest_key,
                                                               resource=handle_resource,scope=scope)
        except SdkError:
            await self._send_actions(self.supervisor.tick())    # the local revokes go out even if the record failed
            raise
        if decision.created:await self._send_actions(self.supervisor.tick())
        return decision

    def get_stop_v2(self,principal:str,robot_id:str,stop_request_id:str)->dict:
        """A stop with its per-resource parts; the robot status is the weakest part's."""
        row=self.store.get_stop(principal,robot_id,stop_request_id)
        parts=self.store.stop_parts(principal,robot_id,stop_request_id)
        if not parts:
            evidence=row["evidence"]
            parts=[dict(resource=row["handle"]["resource"],scope={"resource":row["handle"]["resource"]},
                        control_epoch=row["handle"]["control_epoch"],stop_status=row["stop_status"],
                        evidence=dict(kind="base",**evidence) if evidence else None)]
        per_resource={p["resource"]:dict(control_epoch=p["control_epoch"],stop_status=p["stop_status"],evidence=p["evidence"]) for p in parts}
        return _native.validate_model("StopSnapshotV2",dict(robot_id=robot_id,stop_request_id=stop_request_id,scope=parts[0]["scope"],
            stop_status=weakest(p["stop_status"] for p in parts),per_resource=per_resource))

    def get_stop_v1(self,principal:str,robot_id:str,stop_request_id:str)->dict:
        """The robot-exec/1 view: unchanged for a one-resource stop; the store keeps a stop with parts at the weakest
        part's status, never confirmed while one part is unconfirmed (spec §2.1)."""
        return self.store.get_stop(principal,robot_id,stop_request_id)

    async def _scope_proof(self,key:tuple[str,str],epoch:int)->dict:
        provider=self._provider(key)
        revision=int(self.store.resource_status(*key)["stop_revision"])
        if self._private_provider(key):
            request=self._reserve_private(key,epoch)
            verified,stopped=await self._private_stop(key,request)
            fence,evidence=verified.receipt,stopped.evidence
            revision=int(verified.context.request.value['stop_revision'])
            context=verified.context
        else:
            if self._arm(key):
                sent=provider.revoke(key[1],epoch,stop_revision=self._domain_revision(key))
            else:sent=provider.revoke(key[1],epoch)
            fence=_native.validate_model("FenceReceipt",await self._io(sent))
            target=self.sessions.resource(*key)
            expected=dict(robot_id=key[0],resource=key[1],control_epoch=epoch,backend_instance=target.backend_instance,revoked=True)
            if fence!=expected:raise fail("RECOVERY_UNPROVEN","resource fencing not confirmed")
            fence_ns=self.store.confirm_software_fence(fence,revision)
            if key[1] in ("arm","gripper"):
                evidence=_native.validate_model("StopEvidenceV2",await self._io(provider.read_evidence(key[1])))
                verify_component_after_fence(evidence,fence_ns)
            else:
                evidence=_native.validate_model("StopEvidence",await self._io(provider.read_evidence(key[1])))
                verify_feedback_after_fence(evidence,fence_ns)
            context=None
        with self.sessions.lock:
            self.sessions.validate_recovery(self.sessions.resource(*key),epoch,dict(fence=fence,evidence=evidence),self.store.check_clock())
        return dict(fence=fence,evidence=evidence,revision=revision,context=context)

    def _confirm_scope(self,key:tuple[str,str],epoch:int,proof:dict)->None:
        if int(self.store.resource_status(*key)["stop_revision"])!=proof["revision"]:
            raise fail("STALE_RESET","a newer stop invalidated this physical confirmation")
        self.store.save_resource_fence(proof["fence"])
        self.store.confirm_stops(*key,epoch,proof["evidence"])
        for item in self.store.task_records():
            record,snapshot=item["dispatch"],item["snapshot"]
            if (record["task"]["robot_id"],record["resource"],record["control_epoch"])!=(*key,epoch):continue
            self.supervisor.deactivate(record["task"]["task_id"])
            if snapshot["stop_status"]=="not_executed" or (snapshot["phase"] in _TERMINAL and snapshot["stop_status"]=="confirmed"):continue
            phase=snapshot["phase"] if snapshot["phase"] in _TERMINAL else "cancelled"
            if key[1]!="base":
                # An arm or gripper task carries its own resource's StopEvidenceV2 (robot-exec/2 task view).
                self.store.update_task(record["task"]["task_id"],phase=phase,stop_status="confirmed",evidence_v2=proof["evidence"]);continue
            self.store.update_task(record["task"]["task_id"],phase=phase,stop_status="confirmed",evidence=dict(kind="stopped",evidence=proof["evidence"]))

    async def rearm(self,auth,robot_id:str,resource:str,expected_epoch:int,reason:str)->dict:
        self.sessions.authorize(auth,robot_id,"rearm")
        if not isinstance(reason,str) or not reason.strip():raise fail("INVALID_ARGUMENT","reset reason required")
        members=self.sessions.domain(robot_id,resource) if (robot_id,resource) in self.providers else ()
        # An arm stop domain always rearms through the domain path, a lone arm included: its policy checks and the
        # health pulse arm-exec/2 needs before a rearm (an arm-only robot without a gripper, EPYC loopback F2).
        if len(members)>1 or (members and self._arm((robot_id,members[0]))):
            return await self._rearm_domain(auth,robot_id,resource,members,expected_epoch,reason)
        key=(robot_id,resource)
        async with self._locks[key]:
            with self.sessions.lock:
                self.store.check_clock()
                target=self.sessions.resource(*key)
                if target.control_epoch!=expected_epoch:raise fail("STALE_EPOCH","resource epoch changed")
                if not target.latched:raise fail("GATE_NOT_LATCHED","reset requires an existing resource latch")
                revision=int(self.store.resource_status(*key)["stop_revision"])
        try:proof=await self._scope_proof(key,expected_epoch)
        except SdkError:raise
        except Exception as error:raise fail("RECOVERY_UNPROVEN","provider proof unavailable") from error
        async with self._locks[key]:
            with self.sessions.lock:
                if int(self.store.resource_status(*key)["stop_revision"])!=revision:
                    raise fail("STALE_RESET","a newer stop superseded this reset")
                self._confirm_scope(key,expected_epoch,proof)
                attempt=None
                if self._private_provider(key):
                    now=self.store.check_clock()
                    self.sessions.validate_recovery(target,expected_epoch,proof,now)
                    budgets=self._provider(key).profile['execution']['rearm_budgets_ns']
                    deadlines={'D_'+name:str(uint(now+budget)) for name,budget in budgets.items()}
                    attempt=self.store.reserve_rearm(self._provider(key).binding,simulated=self._provider(key).profile['simulation'],expected_epoch=expected_epoch,stop_revision=revision,reason=reason,deadlines=deadlines)
                    epoch=int(attempt.value['new_epoch'])
                    target.control_epoch,target.latched,target.owner=epoch,True,None
                    receipt=_native.validate_model('RearmReceipt',dict(robot_id=robot_id,resource=resource,control_epoch=epoch))
                else:
                    receipt=self.sessions.acknowledge_stop(*key,expected_epoch,proof,auth,expected_revision=revision,pending=True)
        # Reserve the next epoch durably BEFORE resetting the backend. A new
        # stop now fences that next epoch, rejecting a delayed old->new reset.
        epoch=receipt["control_epoch"]
        try:
            if attempt is not None:
                await self._send_health()
                with self.sessions.lock:
                    current=self.store.resource_status(*key)
                    if (current['reason']!='rearm_pending' or int(current['stop_revision'])!=revision
                        or int(current['control_epoch'])!=epoch or self.store.rearm_status(attempt.value['attempt_id'])!='pending'):
                        raise fail('STALE_RESET','authority changed before prepare')
                actual=await self._io(self._provider(key).rearm(resource,expected_epoch,epoch,reason,attempt=attempt,fence=proof['context']))
            else:actual=await self._io(self._provider(key).rearm(resource,expected_epoch,epoch,reason))
            actual=_native.validate_model('RearmReceipt',actual)
            if actual!=receipt:raise fail("RECOVERY_UNPROVEN","backend reset identity mismatch")
            async with self._locks[key]:
                with self.sessions.lock:
                    if attempt is not None:self.store.complete_rearm(attempt)
                    else:self.store.finish_rearm(*key,epoch,revision)
                    target=self.sessions.resource(*key)
                    target.control_epoch,target.latched,target.owner=epoch,False,None
            return receipt
        except BaseException as error:
            # Never roll the epoch back after a possible send, including local
            # coroutine cancellation. Durable latch survives process death.
            with self.sessions.lock:self.sessions.queue_revoke(self.sessions.resource(*key),"reset_unconfirmed")
            try:await self._send_actions(self.supervisor.tick())
            except Exception:pass
            if isinstance(error,(SdkError,asyncio.CancelledError)):raise
            if not isinstance(error,Exception):raise
            raise fail("RECOVERY_UNPROVEN","backend reset not confirmed; resource remains latched") from error

    async def _rearm_domain(self,auth,robot_id:str,resource:str,members:tuple,expected_epoch:int,reason:str)->dict:
        """One rearm re-enables a whole stop domain (the arm and the gripper, design §3.3): each resource's own fence
        and evidence from its component, then one epoch for all, changed in one store transaction."""
        keys=[(robot_id,m) for m in members]
        self.sessions.evidence_policy(robot_id)    # refused before any provider I/O without the profile thresholds
        if self._arm(keys[0]):self._execution(keys[0])   # and without its execution policy (health, rearm budgets)
        if any(self._private_provider(k) for k in keys):
            raise fail("RESOURCE_UNAVAILABLE","a private stop-domain rearm arrives with its provider")
        if self._rearming.intersection(keys):raise fail("STALE_RESET","another reset of this stop domain is in progress")
        self._rearming.update(keys)
        try:return await self._rearm_domain_owned(auth,robot_id,resource,members,keys,expected_epoch,reason)
        finally:self._rearming.difference_update(keys)

    async def _rearm_domain_owned(self,auth,robot_id:str,resource:str,members:tuple,keys:list,expected_epoch:int,reason:str)->dict:
        async with self._ordered_locks(robot_id,members):
            with self.sessions.lock:
                self.store.check_clock()
                revisions={}
                for key in keys:
                    target=self.sessions.resource(*key)
                    if target.control_epoch!=expected_epoch:raise fail("STALE_EPOCH","resource epoch changed")
                    if not target.latched:raise fail("GATE_NOT_LATCHED","reset requires an existing resource latch")
                    revisions[key[1]]=int(self.store.resource_status(*key)["stop_revision"])
        proofs={}
        for key in keys:
            try:proofs[key[1]]=await self._scope_proof(key,expected_epoch)
            except SdkError:raise
            except Exception as error:raise fail("RECOVERY_UNPROVEN","provider proof unavailable") from error
        async with self._ordered_locks(robot_id,members):
            with self.sessions.lock:
                for key in keys:
                    if int(self.store.resource_status(*key)["stop_revision"])!=revisions[key[1]]:
                        raise fail("STALE_RESET","a newer stop superseded this reset")
                for key in keys:self._confirm_scope(key,expected_epoch,proofs[key[1]])
                receipts=self.sessions.acknowledge_domain(robot_id,members,expected_epoch,proofs,auth,
                                                          expected_revisions=revisions,pending=True)
        epoch=receipts[resource]["control_epoch"]
        try:
            if self._arm(keys[0]):await self._arm_health(keys[0])   # arm-exec/2 rearms only with current health
            for member in members:
                actual=_native.validate_model('RearmReceipt',await self._io(self._provider((robot_id,member)).rearm(member,expected_epoch,epoch,reason)))
                if actual!=receipts[member]:raise fail("RECOVERY_UNPROVEN","backend reset identity mismatch")
            async with self._ordered_locks(robot_id,members):
                with self.sessions.lock:
                    self.store.finish_rearm_resources(robot_id,members,epoch,revisions)
                    for member in members:
                        target=self.sessions.resource(robot_id,member)
                        target.control_epoch,target.latched,target.owner=epoch,False,None
            return receipts[resource]
        except BaseException as error:
            # Never roll the epoch back after a possible send; the whole domain stays latched.
            with self.sessions.lock:self.sessions.queue_revoke(self.sessions.resource(robot_id,members[0]),"reset_unconfirmed")
            try:await self._send_actions(self.supervisor.tick())
            except Exception:pass
            if isinstance(error,(SdkError,asyncio.CancelledError)):raise
            if not isinstance(error,Exception):raise
            raise fail("RECOVERY_UNPROVEN","backend reset not confirmed; resource remains latched") from error

    def _arrival_result(self, record:dict, backend:dict)->dict:
        result=backend.get("result")
        if result is None:raise fail("BACKEND_RESULT_UNPROVEN","successful navigation needs goal-bound arrival evidence")
        result=_native.validate_model("NavigationResult",result)
        if result["goal"]!={k:record["motion"][k] for k in ("frame","x","y","yaw")}:
            raise fail("BACKEND_RESULT_UNPROVEN","arrival goal differs from accepted goal")
        sample,completed=result["final_pose"]["source_timestamp"],result["completed_at"]
        now=self.store.check_clock()
        if (sample["clock_domain"]!=record["boot_id"] or completed["clock_domain"]!=record["boot_id"]
            or sample["value_ns"]+sample["uncertainty_ns"]>completed["value_ns"]-completed["uncertainty_ns"]
            or completed["value_ns"]+completed["uncertainty_ns"]>min(now,record["hard_deadline_ns"])
            or completed["value_ns"]+completed["uncertainty_ns"]-(sample["value_ns"]-sample["uncertainty_ns"])>self.max_state_age_ns):
            raise fail("BACKEND_RESULT_UNPROVEN","arrival source time or completion deadline is unproven")
        return result

    async def poll(self)->None:
        await self.supervise()
        await self.reconcile()

    async def supervise(self)->None:
        """Supervisor cycle: localization refresh, lease renewal and health.

        An owner may run this on its own cadence, concurrently with reconcile(),
        so that lease renewal never waits behind backend lookups or settlement.
        """
        # Refresh only actual localization evidence. This cannot extend D_hard.
        if self.store.healthy:
            for item in self.store.task_records():
                record,snapshot=item["dispatch"],item["snapshot"]
                tid=record["task"]["task_id"]
                # Before activation the dispatch worker owns freshness. After it,
                # renewals must see new evidence even while dispatch I/O is pending.
                if snapshot["phase"] not in {"accepted","running"} or (tid in self._workers and not self.supervisor.is_active(tid)):continue
                if self._arm((record["task"]["robot_id"],record["resource"])):continue   # no pose source: its deadline bounds it
                try:self.supervisor.refresh_localization(tid,await self._fresh(record))
                except Exception:
                    with self.sessions.lock:self.sessions.queue_revoke(self.sessions.resource(record["task"]["robot_id"],record["resource"]),"source_invalid")
        await self._send_actions(self.supervisor.tick())
        await self._send_health()

    async def reconcile(self)->None:
        """Backend lookup, task settlement and latched-scope confirmation."""
        if not self.store.healthy:return
        unsettled=set()
        for item in self.store.task_records():
            record,snapshot=item["dispatch"],item["snapshot"]
            task_id=record["task"]["task_id"]
            key=(record["task"]["robot_id"],record["resource"])
            if snapshot["stop_status"] not in {"confirmed","not_executed"}:unsettled.add(task_id)
            if task_id in self._workers and snapshot["phase"] in {"accepted","running"}:continue
            if snapshot["phase"] not in _TERMINAL and snapshot["phase"]!="cancelling" and item["dispatch_state"]=="possible":
                arm=self._arm(key);arm_record=None
                try:
                    raw=dict(await self._io(self._provider(key).lookup(record["backend_goal_id"])))
                    if arm:arm_record=raw.pop("record",None)
                    backend=_native.validate_model("BackendSnapshot",raw)
                except Exception:backend=None
                async with self._locks[key]:
                    with self.sessions.lock:
                        current=self.store.internal_task(task_id)["snapshot"]
                        if current["phase"] in _TERMINAL or current["phase"]=="cancelling":continue
                        if self.sessions.clock.monotonic_ns()>=record["hard_deadline_ns"]:
                            self._fault_task(record,"EXECUTION_EXPIRED","hard execution deadline passed")
                        elif backend is None or backend["phase"] is None or (backend["backend_goal_id"],backend["backend_instance"],backend["control_epoch"])!=(record["backend_goal_id"],record["backend_instance"],record["control_epoch"]):
                            self._fault_task(record,"BACKEND_UNKNOWN","backend cannot reconcile target")
                        elif backend["phase"] in _TERMINAL:
                            # The result is checked, and the task's view with it, before anything is stored: an
                            # unproven result faults this task only (never the whole reconciliation).
                            try:
                                if arm:
                                    own=self._provider(key).task_result(arm_record,record) if backend["phase"]=="succeeded" else None
                                    changes={} if own is None else dict(result_v2=own)
                                    if arm_record is not None and arm_record["phase"]=="ABORTED":
                                        # The arm's own failure reason (workspace, ik_limits, lease_expired, ...) is
                                        # the task's error, so a client sees why it failed (P12c M4).
                                        changes["error"]=_error("BACKEND_ABORTED",arm_record["reason"],record)
                                else:
                                    changes=dict(result=self._arrival_result(record,backend) if backend["phase"]=="succeeded" else None)
                                self.store.update_task(task_id,phase=backend["phase"],stop_status="stopping",**changes)
                            except SdkError as error:
                                self._fault_task(record,"BACKEND_RESULT_UNPROVEN",str(error))
                            else:
                                self.supervisor.deactivate(task_id)
                                if backend["phase"]!="succeeded":self.sessions.queue_revoke(self.sessions.resource(*key),"backend_fault")
            current=self.store.internal_task(task_id)["snapshot"]
            if current["phase"] in _TERMINAL|{"cancelling"} and current["stop_status"] not in {"confirmed","not_executed"}:
                await self._settle_task(task_id)
        self._stopless&=unsettled
        await self._start_held()
        for key,target in self.sessions.resources.items():
            if not target.latched:continue
            if self.store.resource_status(*key)["reason"]=="rearm_pending" or key in self._rearming:continue
            epoch=target.control_epoch
            try:proof=await self._scope_proof(key,epoch)
            except Exception:continue
            async with self._locks[key]:
                with self.sessions.lock:
                    if target.control_epoch==epoch and target.latched:
                        try:self._confirm_scope(key,epoch,proof)
                        except SdkError as error:
                            if error.code not in {"STALE_RESET","STALE_EPOCH"}:raise

    async def recover(self)->None:
        # Withdraw authority before waiting for backend queries. Never resend a
        # recovered goal, and never replace a terminal decision already reported.
        items=self.store.task_records()
        with self.sessions.lock:
            for target in self.sessions.resources.values():
                self.sessions.queue_revoke(target,"service_restart")
            for item in items:
                record,snapshot=item["dispatch"],item["snapshot"]
                task_id=record["task"]["task_id"]
                self.supervisor.deactivate(task_id)
                self.sessions.queue_revoke(self.sessions.resource(record["task"]["robot_id"],record["resource"]),"service_restart")
                if snapshot["phase"] in _TERMINAL:continue
                if snapshot["phase"]=="cancelling":
                    if self.store.fence_dispatch(task_id) or self.store.dispatch_state(task_id)=="fenced":
                        self.store.update_task(task_id,phase="cancelled",stop_status="not_executed",
                            evidence=dict(kind="not_executed",evidence=dict(task_id=task_id,control_epoch=record["control_epoch"],dispatch_fenced=True)))
                else:self._fault_task(record,"SERVICE_RESTART","reconcile old execution without resubmission")
        await self._send_actions(self.supervisor.tick())
        for item in items:
            if item["dispatch_state"]!="possible":continue
            record=item["dispatch"]
            key=(record["task"]["robot_id"],record["resource"])
            backend=None
            detail="backend result unknown"
            try:
                raw=dict(await self._io(self._provider(key).lookup(record["backend_goal_id"])))
                if self._arm(key):raw.pop("record",None)
                result=_native.validate_model("BackendSnapshot",raw)
                if (result["backend_goal_id"],result["backend_instance"])==(record["backend_goal_id"],record["backend_instance"]) and (result["phase"] is None or result["control_epoch"]==record["control_epoch"]):
                    backend=result
                    detail="backend reports "+(result["phase"] or "unknown; absence does not prove non-execution")
                else:detail="backend identity mismatch"
            except Exception as error:detail="backend lookup unavailable: "+str(error)
            self.store.record_reconciliation(record["task"]["task_id"],backend,detail)
        await self.poll()

    def get_stop(self, auth, handle: dict) -> dict:
        auth=self.sessions._auth(auth)
        handle=_native.validate_model("StopHandle",handle)
        snapshot=self.store.get_stop(auth.identity,handle["robot_id"],handle["stop_request_id"])
        if snapshot["handle"]!=handle:raise fail("STALE_EPOCH","stop handle identity mismatch")
        return snapshot

    async def watch_task(self, auth, handle: dict, cursor: dict | None = None, *, poll_interval_s: float = 0.02):
        if not 0<poll_interval_s<=60:raise fail("INVALID_ARGUMENT","positive observation poll interval required")
        previous=_native.validate_model("Cursor",cursor) if cursor is not None else None
        while True:
            snapshot=self.get_task(auth,handle)
            current=snapshot["cursor"]
            if previous!=current:
                if previous is not None and (previous["service_epoch"]!=current["service_epoch"] or current["event_seq"]!=previous["event_seq"]+1):
                    yield {"kind":"gap","value":{"cursor":current}}
                yield {"kind":"task","value":snapshot}
                previous=current
            await asyncio.sleep(poll_interval_s)
