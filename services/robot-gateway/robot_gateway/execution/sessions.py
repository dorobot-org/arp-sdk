"""Local session/claim authority. Remote bodies never supply identity or proofs.

The coordinator and supervisor share this lock to order decisions. Provider I/O
is performed after releasing it. A recovery proof must come from the local
provider, not from an application's rearm request.
"""
from __future__ import annotations
import copy
from dataclasses import dataclass, field
import threading
import uuid
from typing import Any
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import ExecutionAuthContext
from robot_gateway.policy import Policy
from .store import TaskStore, StopDecision, fail, uint
from .versions import NO_BASE, OLD_CLIENT, RESOURCE_ORDER, V1, V2, refused

# The resource locks and claim order (design 2026-12-06 §3.2), and the permission each claim needs.
LOCK_ORDER = RESOURCE_ORDER
CLAIM_PERMISSION = {"base": "move_to", "arm": "arm.move", "gripper": "gripper.move"}
# Stop domains (design 2026-12-06 §3.3): the arm and the gripper stop, latch and rearm together; the base alone.
STOP_DOMAINS = {"base": ("base",), "arm": ("arm", "gripper"), "gripper": ("arm", "gripper")}


@dataclass(frozen=True)
class RecoveryLimits:
    max_linear_speed: float
    max_angular_speed: float
    window_ns: int
    max_age_ns: int

    def __post_init__(self):
        _native.validate_model("Limits", dict(linear_speed_m_s=self.max_linear_speed,
                                               angular_speed_rad_s=self.max_angular_speed))
        if not uint(self.window_ns) or not uint(self.max_age_ns):
            raise fail("INVALID_ARGUMENT","positive stop window and age required")


@dataclass
class _Session:
    principal: str
    value: dict
    sequence: int = 0
    released: bool = False
    stop_handle: dict | None = None
    schema: str = V1            # robot-exec/1: one resource; robot-exec/2: robot-wide, `claims` (design §3.2)
    stop_handles: list = field(default_factory=list)

    def snapshot(self) -> dict:
        if self.schema==V1:
            return _native.validate_model("SessionSnapshot",dict(session=self.value,released=self.released,stop_handle=self.stop_handle))
        return _native.validate_model("SessionSnapshotV2",dict(session=self.value,released=self.released,stop_handles=self.stop_handles))

    def claims(self) -> dict:
        """resource -> control epoch, for every resource this session holds."""
        if self.schema==V1:
            return {self.value["resource"]:self.value["control_epoch"]} if self.value["claimed"] else {}
        return {claim["resource"]:claim["control_epoch"] for claim in self.value["claims"]}

    @property
    def claimed(self) -> bool:
        return bool(self.claims())


@dataclass
class _Resource:
    robot_id: str
    resource: str
    backend_instance: str
    control_epoch: int
    latched: bool
    owner: str | None = None


class ExecutionSessions:
    def __init__(self, store: TaskStore, *, clock: Any, policy: Policy, resources: dict[tuple[str,str],str],
                 session_timeout_ns: int, heartbeat_interval_ns: int, recovery_limits: RecoveryLimits | None,
                 evidence_policies: dict | None = None):
        if not 0 < uint(heartbeat_interval_ns) < uint(session_timeout_ns):
            raise fail("INVALID_ARGUMENT","heartbeat interval must be shorter than explicit session timeout")
        self.store,self.clock,self.policy = store,clock,policy
        self.session_timeout_ns,self.heartbeat_interval_ns=session_timeout_ns,heartbeat_interval_ns
        # The base's stop limits; None only when no robot has a base (an arm-only deployment).
        if recovery_limits is None and any(resource=="base" for _,resource in resources):
            raise fail("INVALID_ARGUMENT","a base needs explicit recovery limits")
        self.recovery_limits=recovery_limits
        # robot_id -> the arm's profile stop_evidence thresholds (user decisions); absent or None refuses arm rearm.
        self.evidence_policies=dict(evidence_policies or {})
        self.lock=threading.RLock()
        self.resources: dict[tuple[str,str],_Resource]={}
        self._pending_revokes: dict[tuple[str,str,int],dict]={}
        self._sessions: dict[str,_Session]={}
        self._controllers: dict[str,str]={}   # robot_id -> session holding its controller slot (robot-exec/2)
        for (robot,resource),backend in resources.items():
            _native.validate_model("Revoke",dict(robot_id=robot,resource=resource,backend_instance=backend,control_epoch=1,reason="startup"))
            row=store.ensure_resource(robot,resource)
            self.resources[(robot,resource)]=_Resource(robot,resource,backend,int(row["control_epoch"]),bool(row["latched"]))
        for saved in store.saved_sessions():
            snapshot=saved["snapshot"]
            self._sessions[snapshot["session"]["session_id"]]=_Session(saved["principal"],snapshot["session"],saved["sequence"],
                snapshot["released"],snapshot.get("stop_handle"),saved["schema"],snapshot.get("stop_handles",[]))

    @staticmethod
    def _auth(auth: ExecutionAuthContext) -> ExecutionAuthContext:
        if not isinstance(auth,ExecutionAuthContext) or not auth.principal.subject:
            raise fail("UNAUTHORIZED","trusted authentication context required")
        return auth

    def authorize(self, auth: ExecutionAuthContext, robot_id: str, operation: str) -> None:
        auth=self._auth(auth)
        if not self.policy.decide_execution(auth.principal.subject,robot_id,operation,tenant=auth.principal.tenant).allowed:
            raise fail("PERMISSION_DENIED",f"execution.{operation} requires explicit authorization")

    def resource(self, robot_id: str, resource: str) -> _Resource:
        try:return self.resources[(robot_id,resource)]
        except KeyError:raise fail("RESOURCE_UNAVAILABLE","resource is not configured") from None

    def _owned(self, auth: ExecutionAuthContext, session_id: str, schema: str | None = None) -> _Session:
        """The caller's own session. With `schema`, a session of the other schema is refused before anything
        acts on it: a robot-exec/1 frame never renews or releases a robot-exec/2 session, nor the reverse."""
        auth=self._auth(auth)
        result=self._sessions.get(session_id)
        if result is None or result.principal!=auth.identity:
            raise fail("SESSION_UNAVAILABLE","session not visible")
        if schema is not None and result.schema!=schema:
            raise refused("SCHEMA_MISMATCH",f"this session is served with {result.schema}")
        return result

    def _save(self, session: _Session, *, controller: str | None = None) -> None:
        self.store.save_session(session.principal,session.snapshot(),session.sequence,schema=session.schema,controller=controller)

    def _retain(self, now: int) -> None:
        self.store.compact(now)
        retained={saved["snapshot"]["session"]["session_id"] for saved in self.store.saved_sessions()}
        self._sessions={sid:value for sid,value in self._sessions.items() if sid in retained}
        if len(self._sessions)>=self.store.max_tasks*4:
            raise fail("SESSION_CAPACITY","session history capacity reached")

    def open_robot(self, auth: ExecutionAuthContext, robot_id: str) -> dict:
        """A robot-exec/2 session: robot-wide, nothing claimed yet."""
        auth=self._auth(auth)
        if not any(self.policy.decide_execution(auth.principal.subject,robot_id,op,tenant=auth.principal.tenant).allowed
                   for op in ("read","move_to","arm.move","gripper.move","stop")):
            raise fail("PERMISSION_DENIED","session requires read, motion or stop authorization")
        with self.lock:
            now=self.store.check_clock()
            if not any(robot==robot_id for robot,_ in self.resources):raise fail("ROBOT_UNAVAILABLE","robot is not configured")
            self._retain(now)
            ns=self.store.issue_namespace(auth.identity,robot_id)
            value=_native.validate_model("SessionV2",dict(session_id="s-"+uuid.uuid4().hex,robot_id=robot_id,namespace_id=ns,
                heartbeat_interval_ns=self.heartbeat_interval_ns,expires_at_ns=uint(now+self.session_timeout_ns),
                boot_id=self.clock.boot_id,claims=[]))
            record=_Session(auth.identity,value,schema=V2)
            self._save(record)
            self._sessions[value["session_id"]]=record
            return record.snapshot()["session"]

    def claim_set(self, auth: ExecutionAuthContext, session_id: str, resources: list[str]) -> dict:
        """Claim a set of resources for a robot-exec/2 session, all or none, with the robot's controller slot.

        The checks come first, in lock order; the slot and the session's claims are then saved in one store
        transaction, and only then do the resources take this session as owner."""
        with self.lock:
            session=self._owned(auth,session_id)
            if session.schema!=V2:raise fail("INVALID_OPERATION","claiming a set needs a robot-exec/2 session")
            if (not isinstance(resources,(list,tuple)) or not resources or len(set(resources))!=len(resources)
                or any(r not in LOCK_ORDER for r in resources)):
                raise fail("INVALID_ARGUMENT","claim names each resource once: base, arm, gripper")
            robot=session.value["robot_id"]
            wanted=sorted(resources,key=LOCK_ORDER.index)
            for resource in wanted:self.authorize(auth,robot,CLAIM_PERMISSION[resource])
            self._live(session,self.store.check_clock())
            if self._controllers.get(robot,session_id)!=session_id:
                raise fail("CONTROLLER_BUSY","another session holds the robot's controller slot")
            targets=[self.resource(robot,resource) for resource in wanted]
            for target in targets:
                if target.latched:raise fail("GATE_LATCHED",f"{target.resource} requires reconciliation and authorized rearm")
            for target in targets:
                if target.owner not in (None,session_id):raise fail("RESOURCE_BUSY",f"another session owns {target.resource}")
            held=session.claims()
            for target in targets:held[target.resource]=target.control_epoch
            previous=copy.deepcopy(session.value)
            session.value["claims"]=[dict(resource=r,control_epoch=held[r]) for r in LOCK_ORDER if r in held]
            try:self._save(session,controller="claim")
            except BaseException:
                session.value=previous
                raise
            for target in targets:target.owner=session_id
            self._controllers[robot]=session_id
            return self._current_snapshot(session)["session"]

    def controller(self, robot_id: str) -> str | None:
        return self._controllers.get(robot_id)

    def open(self, auth: ExecutionAuthContext, robot_id: str, resource: str) -> dict:
        auth=self._auth(auth)
        if not any(self.policy.decide_execution(auth.principal.subject,robot_id,op,tenant=auth.principal.tenant).allowed for op in ("read","move_to","stop")):
            raise fail("PERMISSION_DENIED","session requires read, motion or stop authorization")
        with self.lock:
            now=self.store.check_clock()
            if self.serves_v2(robot_id) and (robot_id,"base") not in self.resources:
                raise refused("SCHEMA_TOO_OLD",NO_BASE)     # an arm-only robot has no robot-exec/1 view
            target=self.resource(robot_id,resource)
            if self.serves_v2(robot_id) and resource!="base":
                # An old client's session observes and stops through the base view; it never names the arm.
                raise refused("SCHEMA_TOO_OLD",OLD_CLIENT)
            self._retain(now)
            ns=self.store.issue_namespace(auth.identity,robot_id)
            value=_native.validate_model("Session",dict(session_id="s-"+uuid.uuid4().hex,robot_id=robot_id,resource=resource,
                control_epoch=target.control_epoch,namespace_id=ns,heartbeat_interval_ns=self.heartbeat_interval_ns,
                expires_at_ns=uint(now+self.session_timeout_ns),boot_id=self.clock.boot_id,claimed=False))
            record=_Session(auth.identity,value)
            self._save(record)
            self._sessions[value["session_id"]]=record
            return record.snapshot()["session"]

    def serves_v2(self, robot_id: str) -> bool:
        """A robot served with robot-exec/2 (design §2.1): more than one component, or any component but a base (an
        arm-only robot). A robot-exec/1 robot is its base alone."""
        resources=[resource for robot,resource in self.resources if robot==robot_id]
        return len(resources)>1 or any(resource!="base" for resource in resources)

    def _live(self, session: _Session, now: int) -> None:
        if session.released or now>=session.value["expires_at_ns"] or session.value["boot_id"]!=self.clock.boot_id:
            if not session.released:self._release(session,"session_expired",best_effort=True)
            raise fail("SESSION_EXPIRED","session no longer authorizes execution")

    def claim(self, auth: ExecutionAuthContext, session_id: str) -> dict:
        with self.lock:
            session=self._owned(auth,session_id)
            if session.schema!=V1:raise fail("INVALID_OPERATION","a robot-exec/2 session claims a set")
            if self.serves_v2(session.value["robot_id"]):
                # A robot-exec/1 session on a multi-component robot observes and stops; it never takes control.
                raise refused("SCHEMA_TOO_OLD",OLD_CLIENT)
            self.authorize(auth,session.value["robot_id"],"move_to")
            if self._controllers.get(session.value["robot_id"]):
                raise fail("CONTROLLER_BUSY","a robot-exec/2 session holds the robot's controller slot")
            self._live(session,self.store.check_clock())
            target=self.resource(session.value["robot_id"],session.value["resource"])
            if target.latched:raise fail("GATE_LATCHED","resource requires reconciliation and authorized rearm")
            if target.owner not in (None,session_id):raise fail("RESOURCE_BUSY","another session owns the resource")
            previous=dict(session.value)
            session.value.update(claimed=True,control_epoch=target.control_epoch)
            try:self._save(session)
            except BaseException:
                session.value=previous
                raise
            target.owner=session_id
            return session.snapshot()["session"]

    def heartbeat(self, auth: ExecutionAuthContext, session_id: str, sequence: int, *, schema: str | None = None) -> dict:
        uint(sequence)
        with self.lock:
            session=self._owned(auth,session_id,schema)
            now=self.store.check_clock()
            self._live(session,now)
            if sequence<=session.sequence:raise fail("STALE_SEQUENCE","heartbeat sequence must increase")
            # This changes session liveness only. It never changes a task budget.
            previous_value,previous_sequence=dict(session.value),session.sequence
            session.sequence=sequence
            session.value["expires_at_ns"]=uint(now+self.session_timeout_ns)
            try:self._save(session)
            except BaseException:
                session.value,session.sequence=previous_value,previous_sequence
                raise
            return self._current_snapshot(session)

    def _current_snapshot(self, session: _Session) -> dict:
        """Report only effective claims while retaining ownership history for stop and release.

        A latched domain cannot authorize motion. The session may still observe
        a pending stop, or hold another domain that is unaffected by the fault.
        """
        snapshot = session.snapshot()
        value = snapshot["session"]
        robot, sid = value["robot_id"], value["session_id"]

        def active(resource: str, epoch: int) -> bool:
            target = self.resources.get((robot, resource))
            return (target is not None and not target.latched
                    and target.owner == sid and target.control_epoch == epoch)

        if session.schema == V1:
            value["claimed"] = value["claimed"] and active(value["resource"], value["control_epoch"])
        else:
            value["claims"] = [claim for claim in value["claims"]
                               if self.controller(robot) == sid and active(claim["resource"], claim["control_epoch"])]
        return snapshot

    def get(self, auth: ExecutionAuthContext, session_id: str, *, schema: str | None = None) -> dict:
        with self.lock:return self._current_snapshot(self._owned(auth,session_id,schema))

    def domain(self, robot_id: str, resource: str) -> tuple:
        """The configured resources of the resource's stop domain, in lock order."""
        return tuple(r for r in STOP_DOMAINS.get(resource,(resource,)) if (robot_id,r) in self.resources)

    def queue_revoke(self, target: _Resource, reason: str) -> None:
        """Latch and revoke the target's whole stop domain: the arm and the gripper always together."""
        members=[self.resource(target.robot_id,r) for r in self.domain(target.robot_id,target.resource)] or [target]
        for member in members:
            member.latched=True
            key=(member.robot_id,member.resource,member.control_epoch)
            self._pending_revokes[key]=_native.validate_model("Revoke",dict(robot_id=member.robot_id,resource=member.resource,
                control_epoch=member.control_epoch,backend_instance=member.backend_instance,reason=reason))
        try:self.store.latch_resources(target.robot_id,[m.resource for m in members],reason)
        except SdkError:pass  # Local revoke must survive an unavailable database.

    def _release(self, session: _Session, reason: str, *, best_effort: bool=False, stop_handle: dict | None=None,
                 stop_handles: dict | None=None) -> dict:
        if session.released:return session.snapshot()
        if session.schema==V2:
            linked=dict(stop_handles or {})
            if stop_handle is not None:linked[stop_handle["resource"]]=stop_handle
            return self._release_v2(session,reason,best_effort=best_effort,stop_handles=linked)
        target=self.resource(session.value["robot_id"],session.value["resource"])
        owned=session.value["claimed"] and target.owner==session.value["session_id"] and target.control_epoch==session.value["control_epoch"]
        session.released=True
        session.value["claimed"]=False
        if owned:
            target.owner=None
            self.queue_revoke(target,reason)
            if stop_handle is None:
                stop_id=session.value["namespace_id"]+":release-"+session.value["session_id"]
                try:
                    decision=self.store.record_stop(session.principal,target.robot_id,stop_id,target.resource,target.control_epoch,_internal=True)
                    stop_handle=decision.snapshot["handle"]
                except SdkError:
                    if not best_effort:
                        # Memory authority is already revoked even when durable
                        # recording fails and the caller sees an unknown result.
                        raise
            session.stop_handle=stop_handle
        try:self._save(session)
        except SdkError:
            if not best_effort:raise
        return session.snapshot()

    def _release_v2(self, session: _Session, reason: str, *, best_effort: bool, stop_handles: dict) -> dict:
        """Release every claim and the controller slot. Memory authority is revoked first, for every claim, so a
        durable failure afterwards never leaves a claim live."""
        robot,session_id=session.value["robot_id"],session.value["session_id"]
        owned=[]
        for resource,epoch in session.claims().items():
            target=self.resource(robot,resource)
            if target.owner==session_id and target.control_epoch==epoch:owned.append(target)
        session.released=True
        session.value["claims"]=[]
        for target in owned:
            target.owner=None
            self.queue_revoke(target,reason)
        if self._controllers.get(robot)==session_id:del self._controllers[robot]
        error=None
        for target in owned:
            if target.resource in stop_handles:
                session.stop_handles.append(stop_handles[target.resource]);continue
            stop_id=session.value["namespace_id"]+":release-"+session_id+"-"+target.resource
            try:
                decision=self.store.record_scoped_stop(session.principal,robot,stop_id,digest_key="scope:resource:"+target.resource,
                    resource=target.resource,resources={target.resource:target.control_epoch},scope={"resource":target.resource},_internal=True)
                session.stop_handles.append(decision.snapshot["handle"])
            except SdkError as failure:error=error or failure
        try:self._save(session,controller="release")
        except SdkError as failure:error=error or failure
        if error is not None and not best_effort:raise error
        return session.snapshot()

    def release(self, auth: ExecutionAuthContext, session_id: str, *, schema: str | None = None) -> dict:
        with self.lock:return self._release(self._owned(auth,session_id,schema),"session_release")

    def request_stop(self, auth: ExecutionAuthContext, robot_id: str, resource: str, stop_request_id: str) -> StopDecision:
        self.authorize(auth,robot_id,"stop")
        with self.lock:
            target=self.resource(robot_id,resource)
            try:decision=self.store.record_stop(auth.identity,robot_id,stop_request_id,resource,target.control_epoch)
            except SdkError as error:
                if error.code in {"STORE_UNAVAILABLE","STORE_CAPACITY","CLOCK_INVALID"}:
                    self.queue_revoke(target,"stop_record_failed")
                raise
            if decision.created:
                self.queue_revoke(target,"stop")
                if target.owner:
                    owner=self._sessions[target.owner]
                    linked=decision.snapshot["handle"] if owner.principal==auth.identity else None
                    self._release(owner,"stop",stop_handle=linked,best_effort=True)
            return decision

    def request_scoped_stop(self, auth: ExecutionAuthContext, robot_id: str, resources, stop_request_id: str, *,
                            digest_key: str, resource: str, scope: dict) -> StopDecision:
        """A stop of several resources (a whole robot or a stop domain), recorded and latched in one transaction.
        Every resource is revoked; every owning session is released, its slot and all its claims."""
        self.authorize(auth,robot_id,"stop")
        with self.lock:
            targets={r:self.resource(robot_id,r) for r in resources}
            try:decision=self.store.record_scoped_stop(auth.identity,robot_id,stop_request_id,digest_key=digest_key,resource=resource,
                    resources={r:t.control_epoch for r,t in targets.items()},scope=scope)
            except SdkError as error:
                if error.code in {"STORE_UNAVAILABLE","STORE_CAPACITY","CLOCK_INVALID"}:
                    for target in targets.values():self.queue_revoke(target,"stop_record_failed")
                raise
            if decision.created:
                owners=[]
                for target in targets.values():
                    self.queue_revoke(target,"stop")
                    if target.owner and target.owner not in owners:owners.append(target.owner)
                # The slot holder is an owning session too, also once a rearm cleared its resources' owner: always
                # for a robot stop, and for a stop-domain stop when it claimed one of the stopped resources.
                holder=self._controllers.get(robot_id)
                if (holder in self._sessions and holder not in owners
                        and (scope.get("robot") or set(self._sessions[holder].claims()) & set(targets))):
                    owners.append(holder)
                for owner_id in owners:
                    owner=self._sessions[owner_id]
                    linked=None
                    if owner.principal==auth.identity:
                        linked={r:dict(robot_id=robot_id,resource=r,stop_request_id=stop_request_id,control_epoch=t.control_epoch)
                                for r,t in targets.items()}
                    self._release(owner,"stop",stop_handles=linked,best_effort=True)
            return decision

    def validate_recovery(self, target: _Resource, expected_epoch: int, proof: dict, now: int) -> dict:
        if target.control_epoch!=uint(expected_epoch):raise fail("STALE_EPOCH","resource epoch changed")
        fence=_native.validate_model("FenceReceipt",proof["fence"])
        identity=(target.robot_id,target.resource,expected_epoch)
        if (fence["robot_id"],fence["resource"],fence["control_epoch"])!=identity or fence["backend_instance"]!=target.backend_instance or not fence["revoked"]:
            raise fail("RECOVERY_UNPROVEN","old target authorization is not fenced")
        # The evidence model follows the resource kind (validate_stop_evidence).
        return self.validate_stop_evidence(target, expected_epoch, proof["evidence"], now)

    def validate_stop_evidence(self, target: _Resource, expected_epoch: int, evidence: dict, now: int) -> dict:
        if target.control_epoch != uint(expected_epoch):
            raise fail("STALE_EPOCH", "resource epoch changed")
        if target.resource in ("arm","gripper"):return self._validate_component_evidence(target,expected_epoch,evidence,now)
        evidence = _native.validate_model("StopEvidence", evidence)
        identity = (target.robot_id, target.resource, expected_epoch)
        if (evidence["robot_id"],evidence["resource"],evidence["control_epoch"])!=identity:
            raise fail("RECOVERY_UNPROVEN","stop evidence scope mismatch")
        start,end=evidence["sampled_at"],evidence["confirmed_at"]
        limits=self.recovery_limits
        if (not evidence["source_id"] or start["clock_domain"]!=self.clock.boot_id or end["clock_domain"]!=self.clock.boot_id
            or end["value_ns"]+end["uncertainty_ns"]>now
            or now-(end["value_ns"]-end["uncertainty_ns"])>limits.max_age_ns
            or end["value_ns"]-start["value_ns"]-end["uncertainty_ns"]-start["uncertainty_ns"]<limits.window_ns
            or abs(evidence["linear_speed_m_s"])>limits.max_linear_speed
            or abs(evidence["angular_speed_rad_s"])>limits.max_angular_speed):
            raise fail("RECOVERY_UNPROVEN","fresh stationary confirmation window required")
        return evidence

    def evidence_policy(self, robot_id: str) -> dict:
        """The robot's arm stop-evidence thresholds; EVIDENCE_POLICY_MISSING without them (never a default)."""
        policy=self.evidence_policies.get(robot_id)
        if policy is None:
            raise fail("EVIDENCE_POLICY_MISSING","the robot profile gives no arm stop-evidence thresholds")
        return policy

    def _validate_component_evidence(self, target: _Resource, expected_epoch: int, evidence: dict, now: int) -> dict:
        """The arm's or the gripper's own StopEvidenceV2: kind, scope, freshness, and the profile's thresholds. The
        model already requires a confirmed adapter stop, contiguous samples and a stopped gripper state. Freshness is
        the arm's own ``max_age_ns``, never the base's recovery limit."""
        policy = self.evidence_policy(target.robot_id)
        evidence = _native.validate_model("StopEvidenceV2", evidence)
        identity = (target.robot_id, target.resource, expected_epoch)
        if evidence["kind"]!=target.resource or (evidence["robot_id"],evidence["resource"],evidence["control_epoch"])!=identity:
            raise fail("RECOVERY_UNPROVEN","stop evidence scope mismatch")
        last=evidence["window_end"] if evidence["kind"]=="arm" else evidence["sampled_at"]
        if (last["clock_domain"]!=self.clock.boot_id or last["value_ns"]+last["uncertainty_ns"]>now
            or now-(last["value_ns"]-last["uncertainty_ns"])>policy["max_age_ns"]):
            raise fail("RECOVERY_UNPROVEN","fresh stop confirmation required")
        if evidence["kind"]=="arm":
            # One verdict, told apart: which check failed is the operator's first question (P12c S2).
            start,end=evidence["window_start"],evidence["window_end"]
            if start["clock_domain"]!=self.clock.boot_id:
                raise fail("RECOVERY_UNPROVEN","arm stop window does not start in this boot")
            if end["value_ns"]-start["value_ns"]-end["uncertainty_ns"]-start["uncertainty_ns"]<policy["window_ns"]:
                raise fail("RECOVERY_UNPROVEN","arm stop window is short: under window_ns after its stamps' uncertainty")
            if evidence["max_gap_ns"]>policy["max_gap_ns"]:
                raise fail("RECOVERY_UNPROVEN","arm stop window is gapped: a sample gap exceeds max_gap_ns")
            if max(evidence["joint_position_range_rad"].values())>policy["stillness_rad"]:
                raise fail("RECOVERY_UNPROVEN","arm stop window is not still: a joint moved more than stillness_rad")
        return evidence

    def acknowledge_stop(self, robot_id: str, resource: str, expected_epoch: int, evidence: dict, auth: ExecutionAuthContext, *, expected_revision: int | None = None, pending: bool = False) -> dict:
        return self.acknowledge_domain(robot_id,(resource,),expected_epoch,{resource:evidence},auth,
                                       expected_revisions=None if expected_revision is None else {resource:expected_revision},pending=pending)[resource]

    def acknowledge_domain(self, robot_id: str, resources, expected_epoch: int, proofs: dict, auth: ExecutionAuthContext, *,
                           expected_revisions: dict | None = None, pending: bool = False) -> dict:
        """Check every resource's own proof, then advance the stop domain to one new epoch in one transaction."""
        self.authorize(auth,robot_id,"rearm")
        with self.lock:
            now=self.store.check_clock()
            targets=[self.resource(robot_id,r) for r in resources]
            for target in targets:
                self.validate_recovery(target,expected_epoch,proofs[target.resource],now)
                if not target.latched:raise fail("GATE_NOT_LATCHED","resource is already armed")
            epoch=self.store.rearm_resources(robot_id,resources,expected_epoch,expected_revisions=expected_revisions,pending=pending)
            receipts={}
            for target in targets:
                target.control_epoch,target.latched,target.owner=epoch,pending,None
                # A queued old-epoch revoke may still be delivered. It cannot affect
                # the new epoch at the gate and is deliberately not relabeled.
                receipts[target.resource]=_native.validate_model("RearmReceipt",dict(robot_id=robot_id,resource=target.resource,control_epoch=epoch))
            return receipts

    def expire(self, now: int) -> None:
        for session in list(self._sessions.values()):
            if not session.released and now>=session.value["expires_at_ns"]:
                self._release(session,"session_expired",best_effort=True)

    def invalidate(self, reason: str) -> None:
        for target in self.resources.values():
            self.queue_revoke(target,reason)
            target.owner=None
        self._controllers.clear()
        for session in self._sessions.values():
            session.released=True
            if session.schema==V1:session.value["claimed"]=False
            else:session.value["claims"]=[]

    def drain_revokes(self) -> list[dict]:
        values=list(self._pending_revokes.values())
        self._pending_revokes.clear()
        return values

