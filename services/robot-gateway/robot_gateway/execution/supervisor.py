"""The local gateway is the only issuer of task execution renewals.

This produces decisions for the coordinator's trusted provider path. It does
not accept renewals from remote clients and performs no provider I/O itself.
"""
from dataclasses import dataclass
from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError
from .sessions import ExecutionSessions
from .store import dispatch_kind, fail, uint

@dataclass
class _Active:
    dispatch: dict
    session_id: str
    fresh_until_ns: int
    sequence: int = 0
    last_sent_ns: int | None = None
    revoked: bool = False
    lease_ns: int | None = None      # an arm or gripper task's own lease and renewal period (its profile policy)
    period_ns: int | None = None

class Supervisor:
    def __init__(self,sessions:ExecutionSessions,*,gate_lease_ns:int,renewal_period_ns:int):
        if not 0<uint(renewal_period_ns)<uint(gate_lease_ns):
            raise fail("INVALID_ARGUMENT","renewal period must be shorter than gate lease")
        self.sessions=sessions
        self.gate_lease_ns,self.renewal_period_ns=gate_lease_ns,renewal_period_ns
        self._active:dict[str,_Active]={}

    def activate(self,dispatch:dict,session_id:str,*,fresh_until_ns:int,lease_ns:int|None=None,period_ns:int|None=None)->None:
        """Supervise one dispatched task. A base task renews with the gateway's gate lease; an arm or gripper task
        (DispatchRecordV2) with its component's ``lease_ns`` and ``period_ns``, which it must name."""
        kind=dispatch_kind(dispatch)
        dispatch=_native.validate_model(kind,dispatch)
        uint(fresh_until_ns)
        if (kind=="DispatchRecordV2")!=(lease_ns is not None) or (lease_ns is not None and not 0<uint(period_ns)<uint(lease_ns)):
            raise fail("EXECUTION_POLICY_MISSING","an arm or gripper task renews with its own lease and period")
        with self.sessions.lock:
            now=self.sessions.store.check_clock()
            session=self.sessions._sessions.get(session_id)
            if session is None:raise fail("SESSION_UNAVAILABLE","activation needs a live local session")
            self.sessions._live(session,now)
            target=self.sessions.resource(dispatch["task"]["robot_id"],dispatch["resource"])
            if (target.latched or target.owner!=session_id or not session.claimed
                or dispatch["control_epoch"]!=target.control_epoch or dispatch["backend_instance"]!=target.backend_instance
                or dispatch["boot_id"]!=self.sessions.clock.boot_id
                or dispatch["request_id"]["namespace_id"]!=session.value["namespace_id"]
                or now>=min(dispatch["hard_deadline_ns"],fresh_until_ns)):
                raise fail("NO_CONTROL","activation authorization/freshness invalid")
            task_id=dispatch["task"]["task_id"]
            if task_id in self._active:
                if self._active[task_id].dispatch!=dispatch:raise fail("REQUEST_CONFLICT","activation identity changed")
                return
            self._active[task_id]=_Active(dispatch,session_id,fresh_until_ns,lease_ns=lease_ns,period_ns=period_ns)

    def tick(self,now_ns:int|None=None)->list[dict]:
        with self.sessions.lock:
            try:
                now=self.sessions.store.check_clock()
                if now_ns is not None and now_ns!=now:raise fail("CLOCK_INVALID","tick must use local clock")
                self.sessions.expire(now)
            except SdkError:
                self.sessions.invalidate("authority_invalid")
                self._active.clear()
                return [{"kind":"revoke","value":r} for r in self.sessions.drain_revokes()]
            renewals=[]
            for task_id,active in self._active.items():
                if active.revoked:continue
                dispatch=active.dispatch
                session=self.sessions._sessions.get(active.session_id)
                target=self.sessions.resource(dispatch["task"]["robot_id"],dispatch["resource"])
                if session is None:
                    active.revoked=True
                    if target.control_epoch==dispatch["control_epoch"]:self.sessions.queue_revoke(target,"session_unavailable")
                    continue
                try:snapshot=self.sessions.store.get_task(session.principal,target.robot_id,task_id)
                except SdkError:snapshot={"phase":"unknown"}
                invalid=(target.latched or target.control_epoch!=dispatch["control_epoch"] or target.owner!=active.session_id
                         or session.released or not session.claimed or snapshot["phase"] not in {"accepted","running"}
                         or now>=min(dispatch["hard_deadline_ns"],active.fresh_until_ns,session.value["expires_at_ns"]))
                if invalid:
                    active.revoked=True
                    ordinary=(snapshot["phase"] in {"succeeded","cancelling","cancelled"}
                              and not target.latched and target.owner==active.session_id and not session.released
                              and now<min(dispatch["hard_deadline_ns"],active.fresh_until_ns,session.value["expires_at_ns"]))
                    if not ordinary and target.control_epoch==dispatch["control_epoch"]:
                        self.sessions.queue_revoke(target,"execution_invalid")
                    continue
                period=active.period_ns or self.renewal_period_ns
                if active.last_sent_ns is not None and now-active.last_sent_ns<period:continue
                active.sequence=uint(active.sequence+1)
                active.last_sent_ns=now
                value=dict(robot_id=target.robot_id,resource=target.resource,task_id=task_id,
                    backend_goal_id=dispatch["backend_goal_id"],backend_instance=target.backend_instance,control_epoch=target.control_epoch,
                    sequence=active.sequence,boot_id=dispatch["boot_id"],hard_deadline_ns=dispatch["hard_deadline_ns"],
                    valid_until_ns=min(dispatch["hard_deadline_ns"],active.fresh_until_ns,session.value["expires_at_ns"],
                                       uint(now+(active.lease_ns or self.gate_lease_ns))))
                if active.lease_ns is None:value=_native.validate_model("LeaseRenewal",dict(value,limits=dispatch["motion"]["limits"]))
                else:value=_native.validate_model("LeaseRenewalV2",value)
                renewals.append({"kind":"renew","value":value})
            self._active={task:active for task,active in self._active.items() if not active.revoked}
            return [{"kind":"revoke","value":r} for r in self.sessions.drain_revokes()]+renewals

    def is_active(self, task_id: str) -> bool:
        with self.sessions.lock:
            active=self._active.get(task_id)
            return active is not None and not active.revoked

    def deactivate(self, task_id: str) -> None:
        with self.sessions.lock:
            self._active.pop(task_id,None)

    def refresh_localization(self, task_id: str, fresh_until_ns: int) -> None:
        # This is new sensor evidence, not permission to extend a task budget.
        with self.sessions.lock:
            active=self._active.get(task_id)
            if active and not active.revoked:
                active.fresh_until_ns=uint(fresh_until_ns)
