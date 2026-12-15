import copy
import pytest
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import Principal
from robot_gateway.policy import Grant, Policy


def auth(subject="alice"):
    from robot_gateway.authz import ExecutionAuthContext
    return ExecutionAuthContext(Principal(subject))


def proof(clock, epoch, backend="fake-nav"):
    return dict(
        fence=dict(robot_id="r1",resource="base",control_epoch=epoch,backend_instance=backend,revoked=True),
        evidence=dict(robot_id="r1",resource="base",control_epoch=epoch,source_id="odom",
                      sampled_at=dict(value_ns=clock.monotonic_ns()-20_000_000,clock_domain="test-boot",uncertainty_ns=0),
                      confirmed_at=dict(value_ns=clock.monotonic_ns(),clock_domain="test-boot",uncertainty_ns=0),
                      linear_speed_m_s=0.0,angular_speed_rad_s=0.0))


@pytest.fixture
def service(store, clock):
    from robot_gateway.execution.sessions import ExecutionSessions, RecoveryLimits
    from robot_gateway.execution.supervisor import Supervisor
    policy=Policy([
        Grant("alice","r1",verb_allow=("execution.*",)),
        Grant("bob","r1",verb_allow=("execution.read","execution.stop")),
        Grant("legacy","r1"),
    ])
    sessions=ExecutionSessions(store,clock=clock,policy=policy,resources={("r1","base"):"fake-nav"},
                               session_timeout_ns=300_000_000,heartbeat_interval_ns=80_000_000,
                               recovery_limits=RecoveryLimits(max_linear_speed=0.01,max_angular_speed=0.01,
                                                              window_ns=20_000_000,max_age_ns=50_000_000))
    clock.advance_ns(20_000_000)
    sessions.acknowledge_stop("r1","base",1,proof(clock,1),auth())
    supervisor=Supervisor(sessions,gate_lease_ns=100_000_000,renewal_period_ns=80_000_000)
    return sessions,supervisor


def active(service, store, clock, intent):
    sessions,supervisor=service
    session=sessions.claim(auth(),sessions.open(auth(),"r1","base")["session_id"])
    intent=copy.deepcopy(intent)
    intent["control_epoch"]=session["control_epoch"]
    intent["hard_deadline_ns"]=clock.monotonic_ns()+1_000_000_000
    record=store.accept(auth().identity,"r1",{"namespace_id":session["namespace_id"],"sequence":1},b"a",intent,session_id=session["session_id"])
    supervisor.activate(record.dispatch,session["session_id"],fresh_until_ns=clock.monotonic_ns()+2_000_000_000)
    return session,record


def test_heartbeat_does_not_extend_budget(service,store,clock,intent):
    session,record=active(service,store,clock,intent)
    sessions,supervisor=service
    hard=record.dispatch["hard_deadline_ns"]
    for sequence in (1,2,3):
        if sequence>1: clock.advance_ns(80_000_000)
        sessions.heartbeat(auth(),session["session_id"],sequence)
        renewal=supervisor.tick(clock.monotonic_ns())[0]
        assert renewal["kind"] == "renew"
        assert renewal["value"]["hard_deadline_ns"] == hard
        assert renewal["value"]["valid_until_ns"] <= min(hard,clock.monotonic_ns()+100_000_000)
    clock.advance_ns(300_000_000)
    actions=supervisor.tick(clock.monotonic_ns())
    assert [a["kind"] for a in actions] == ["revoke"]
    assert supervisor.tick(clock.monotonic_ns()) == []


def test_release_is_idempotent(service,store,clock,intent):
    session,record=active(service,store,clock,intent)
    sessions,supervisor=service
    released=sessions.release(auth(),session["session_id"])
    assert released["released"] and released["stop_handle"] is not None
    assert sessions.release(auth(),session["session_id"]) == released
    assert [a["kind"] for a in supervisor.tick(clock.monotonic_ns())] == ["revoke"]
    with pytest.raises(SdkError):
        sessions.heartbeat(auth(),session["session_id"],99)


def test_stop_without_motion_claim(service):
    sessions,_=service
    observer=sessions.open(auth("bob"),"r1","base")
    assert not observer["claimed"]
    decision=sessions.request_stop(auth("bob"),"r1","base",observer["namespace_id"]+":stop1")
    assert decision.snapshot["handle"]["robot_id"] == "r1"
    with pytest.raises(SdkError):
        sessions.claim(auth("bob"),observer["session_id"])


def test_observer_close_does_not_revoke_owner(service,store,clock,intent):
    session,_=active(service,store,clock,intent)
    sessions,supervisor=service
    observer=sessions.open(auth("bob"),"r1","base")
    result=sessions.release(auth("bob"),observer["session_id"])
    assert result["stop_handle"] is None
    assert supervisor.tick(clock.monotonic_ns())[0]["kind"] == "renew"
    with pytest.raises(SdkError):
        sessions.release(auth("bob"),session["session_id"])


def test_old_epoch_rearm_rejected(service,clock):
    sessions,_=service
    observer=sessions.open(auth(),"r1","base")
    sessions.request_stop(auth(),"r1","base",observer["namespace_id"]+":stop1")
    epoch=observer["control_epoch"]
    with pytest.raises(SdkError) as e:
        sessions.acknowledge_stop("r1","base",epoch-1,proof(clock,epoch-1),auth())
    assert e.value.code == "STALE_EPOCH"
    result=sessions.acknowledge_stop("r1","base",epoch,proof(clock,epoch),auth())
    assert result["control_epoch"] == epoch+1
    # A late duplicate stop must not latch the newly rearmed epoch.
    old=sessions.request_stop(auth(),"r1","base",observer["namespace_id"]+":stop1")
    assert not old.created
    fresh=sessions.open(auth(),"r1","base")
    assert sessions.claim(auth(),fresh["session_id"])["claimed"]


def test_nonmotion_default_allow_cannot_grant_rearm(service,clock):
    sessions,_=service
    for method in (lambda:sessions.acknowledge_stop("r1","base",2,proof(clock,2),auth("legacy")),
                   lambda:sessions.request_stop(auth("legacy"),"r1","base","untrusted:stop")):
        with pytest.raises(SdkError) as e: method()
        assert e.value.code == "PERMISSION_DENIED"


def test_old_sequence_and_forged_principal_rejected(service):
    sessions,_=service
    session=sessions.open(auth(),"r1","base")
    sessions.heartbeat(auth(),session["session_id"],1)
    for sequence in (0,1,True,2**64):
        with pytest.raises(SdkError): sessions.heartbeat(auth(),session["session_id"],sequence)
    with pytest.raises(SdkError): sessions.heartbeat({"principal":"alice"},session["session_id"],2)
    with pytest.raises(SdkError): sessions.heartbeat(auth("bob"),session["session_id"],2)


def test_claim_requires_rearm_after_restart(tmp_path,clock):
    from robot_gateway.execution.store import TaskStore
    from robot_gateway.execution.sessions import ExecutionSessions,RecoveryLimits
    policy=Policy([Grant("alice","r1",verb_allow=("execution.*",))])
    kwargs=dict(clock=clock,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100)
    def make(s):
        return ExecutionSessions(s,clock=clock,policy=policy,resources={("r1","base"):"fake-nav"},session_timeout_ns=300_000_000,
            heartbeat_interval_ns=80_000_000,recovery_limits=RecoveryLimits(0.01,0.01,20_000_000,50_000_000))
    with TaskStore(tmp_path/"restart.sqlite",**kwargs) as s:
        first=make(s)
        clock.advance_ns(20_000_000)
        first.acknowledge_stop("r1","base",1,proof(clock,1),auth())
        old=first.claim(auth(),first.open(auth(),"r1","base")["session_id"])
    with TaskStore(tmp_path/"restart.sqlite",**kwargs) as s:
        second=make(s)
        fresh=second.open(auth(),"r1","base")
        with pytest.raises(SdkError): second.claim(auth(),fresh["session_id"])
        with pytest.raises(SdkError): second.heartbeat(auth(),old["session_id"],1)


@pytest.mark.parametrize("change",["clock", "boot", "store"])
def test_invalid_clock_or_store_failure_stops_renewal(service,store,clock,intent,change):
    active(service,store,clock,intent)
    _,supervisor=service
    assert supervisor.tick(clock.monotonic_ns())[0]["kind"] == "renew"
    if change=="clock": clock._now_ns-=1
    elif change=="boot": clock.boot_id="different-boot"
    else: store._failed=True
    actions=supervisor.tick(clock.monotonic_ns())
    assert actions and all(a["kind"]=="revoke" for a in actions)


def test_rearm_rejects_unfenced_stale_or_moving_evidence(service,clock):
    sessions,_=service
    session=sessions.open(auth(),"r1","base")
    sessions.request_stop(auth(),"r1","base",session["namespace_id"]+":stop")
    for change in ("fence","age","speed"):
        data=proof(clock,2)
        if change=="fence": data["fence"]["revoked"]=False
        elif change=="age": clock.advance_ns(51_000_000)
        else: data["evidence"]["linear_speed_m_s"]=1
        with pytest.raises(SdkError): sessions.acknowledge_stop("r1","base",2,data,auth())


def test_system_clock_detects_suspend(monkeypatch):
    import time
    from robot_gateway.execution.clock import SystemClock
    readings={time.CLOCK_MONOTONIC:1000,time.CLOCK_BOOTTIME:1000}
    monkeypatch.setattr(time,"clock_gettime_ns",lambda domain:readings[domain])
    clock=SystemClock(suspend_tolerance_ns=100)
    assert clock.boot_id
    assert clock.monotonic_ns()==1000
    readings[time.CLOCK_BOOTTIME]+=101
    with pytest.raises(SdkError):clock.monotonic_ns()


@pytest.mark.parametrize("value",[True,False,"0.01",float("nan"),float("inf"),-1])
def test_stop_threshold_rejects_non_numeric_boolean_and_nonfinite(value):
    from robot_gateway.execution.sessions import RecoveryLimits
    with pytest.raises(SdkError):RecoveryLimits(value,0.01,20_000_000,50_000_000)


def test_should_report_unclaimed_when_rearm_has_replaced_the_claim(service, clock):
    # Given: a v1 claim whose epoch is replaced before the next heartbeat.
    sessions, _ = service
    session = sessions.claim(auth(), sessions.open(auth(), "r1", "base")["session_id"])
    target = sessions.resource("r1", "base")
    sessions.queue_revoke(target, "fault")
    sessions.acknowledge_stop("r1", "base", target.control_epoch, proof(clock, target.control_epoch), auth())
    # When: the former owner attempts a heartbeat.
    snapshot = sessions.heartbeat(auth(), session["session_id"], 1)
    # Then: observation continues without claiming or latching the new epoch.
    assert not snapshot["released"] and not snapshot["session"]["claimed"]
    assert sessions.get(auth(), session["session_id"]) == snapshot
    sessions.release(auth(), session["session_id"])
    assert not target.latched
