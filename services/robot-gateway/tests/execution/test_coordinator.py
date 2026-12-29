import asyncio
import copy
import sqlite3
import pytest
from open_robot_sdk.errors import SdkError
from robot_gateway.authz import ExecutionAuthContext, Principal
from robot_gateway.policy import Policy, Grant
from .fake_provider import FakeProvider


def auth():return ExecutionAuthContext(Principal("alice"))


def definition():
    return dict(robot_id="r1",definition_version="1",backend_versions={"nav":"fake"},
                operations=[dict(name="move_to",description="Map waypoint",input_schema={},result_schema={},
                                 observation_policy="static_target",required_permissions=["execution.move_to"])],
                frames=["map"],units={"position":"m","angle":"rad"},
                static_limits=dict(linear_speed_m_s=0.5,angular_speed_rad_s=0.8))


def make_service(store,clock,provider=None):
    from robot_gateway.execution.sessions import ExecutionSessions,RecoveryLimits
    from robot_gateway.execution.supervisor import Supervisor
    from robot_gateway.execution.coordinator import ExecutionCoordinator
    sessions=ExecutionSessions(store,clock=clock,policy=Policy([Grant("alice","r1",verb_allow=("execution.*",))]),
        resources={("r1","base"):"fake-nav"},session_timeout_ns=300_000_000,heartbeat_interval_ns=80_000_000,
        recovery_limits=RecoveryLimits(0.01,0.01,20_000_000,50_000_000))
    supervisor=Supervisor(sessions,gate_lease_ns=100_000_000,renewal_period_ns=80_000_000)
    provider=provider or FakeProvider(clock)
    coordinator=ExecutionCoordinator(sessions,supervisor,providers={("r1","base"):provider},definitions={"r1":definition()},
                                     max_state_age_ns=100_000_000,provider_timeout_s=0.2)
    return coordinator,provider


async def setup(store,clock):
    coordinator,provider=make_service(store,clock)
    sessions=coordinator.sessions
    clock.advance_ns(20_000_000)
    await coordinator.rearm(auth(),"r1","base",1,"test startup")
    session=sessions.claim(auth(),sessions.open(auth(),"r1","base")["session_id"])
    return coordinator,provider,session


async def submit(c,session,motion,seq=1):
    return await c.submit(auth(),"r1",session_id=session["session_id"],control_epoch=session["control_epoch"],
        request_id=dict(namespace_id=session["namespace_id"],sequence=seq),definition_version="1",resource="base",motion=motion)


def test_accept_committed_before_dispatch(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        def inspect(record):
            db=sqlite3.connect(store._db.execute("PRAGMA database_list").fetchone()[2])
            try:
                row=db.execute("SELECT backend_goal_id,dispatch_state FROM tasks WHERE task_id=?",(record["task"]["task_id"],)).fetchone()
                assert row==(record["backend_goal_id"],"possible")
            finally:db.close()
        p.on_dispatch=inspect
        accepted=await submit(c,s,motion)
        await c.drain()
        assert accepted["kind"]=="accepted"
        assert p.executions==1
        assert (await submit(c,s,motion))["value"]==accepted["value"]
        await c.drain()
        assert p.executions==1
    asyncio.run(run())


def test_cancel_complete_linear_order(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        first=(await submit(c,s,motion))["value"]
        await c.drain()
        goal=store.get_dispatch(first["task_id"])["backend_goal_id"]
        await c.cancel(auth(),first,"cancel1")
        p.complete(goal)  # late natural completion must not overwrite cancel
        p.stationary()
        await c.poll()
        assert c.get_task(auth(),first)["phase"]=="cancelled"
        second=(await submit(c,s,motion,2))["value"]
        await c.drain()
        next_goal=store.get_dispatch(second["task_id"])["backend_goal_id"]
        p.complete(next_goal)
        await c.poll()
        result=await c.cancel(auth(),second,"cancel2")
        assert result["phase"]=="succeeded"
        assert ("cancel",next_goal) not in p.calls
        assert (await c.cancel(auth(),first,"cancel1"))["phase"]=="cancelled"
        assert ("cancel",next_goal) not in p.calls
    asyncio.run(run())


def test_unknown_recovery_requires_fence_and_stationary(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        p.reply_unknown=True
        p.can_fence=False
        handle=(await submit(c,s,motion))["value"]
        await c.drain()
        with pytest.raises(SdkError):await submit(c,s,motion,2)
        with pytest.raises(SdkError):await c.rearm(auth(),"r1","base",s["control_epoch"],"recover")
        p.can_fence=True
        with pytest.raises(SdkError):await c.rearm(auth(),"r1","base",s["control_epoch"],"still moving")
        p.stationary()
        await c.poll()
        await c.rearm(auth(),"r1","base",s["control_epoch"],"fresh fenced feedback")
        assert c.get_task(auth(),handle)["stop_status"]=="confirmed"
        assert p.executions==1
        assert not c.sessions.resource("r1","base").latched
    asyncio.run(run())


def test_not_executed_requires_dispatch_fence(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))["value"]
        # No yield since submit: dispatch worker has not sent anything yet.
        cancelled=await c.cancel(auth(),handle,"cancel-before-dispatch")
        await c.drain()
        assert cancelled["stop_status"]=="not_executed"
        assert cancelled["evidence"]["evidence"]["dispatch_fenced"]
        assert store.dispatch_state(handle["task_id"])=="fenced"
        assert p.executions==0
        second=(await submit(c,s,motion,2))["value"]
        await c.drain()
        assert second!=handle and p.executions==1
    asyncio.run(run())


def test_terminal_phase_keeps_busy_until_stop(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))["value"]
        await c.drain()
        p.complete(store.get_dispatch(handle["task_id"])["backend_goal_id"])
        await c.poll()
        result=c.get_task(auth(),handle)
        assert result["phase"]=="succeeded" and result["stop_status"]!="confirmed"
        with pytest.raises(SdkError):await submit(c,s,motion,2)
        p.stationary()
        await c.poll()
        assert c.get_task(auth(),handle)["stop_status"]=="confirmed"
        await submit(c,s,motion,2)
        await c.drain()
        assert p.executions==2
    asyncio.run(run())


def test_delayed_old_goal_cannot_cancel_new_task(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        # This case deliberately holds dispatch until after cancellation. Test
        # target retirement, not a 200 ms wall-clock I/O timeout under slow fsync.
        c.provider_timeout_s=10.0
        entered=asyncio.Event();p.on_dispatch=lambda record:entered.set()
        p.before_receive.clear()
        old=(await submit(c,s,motion))["value"]
        # Let dispatch cross the durable marker and block before backend receives.
        await asyncio.wait_for(entered.wait(),2.0)
        assert store.dispatch_state(old["task_id"])=="possible"
        await c.cancel(auth(),old,"cancel-old")
        p.stationary()
        await c.poll()
        new=(await submit(c,s,motion,2))["value"]
        p.before_receive.set()
        await c.drain()
        assert p.executions==1
        assert p.goals[store.get_dispatch(new["task_id"])["backend_goal_id"]]["phase"]=="running"
        assert (await c.cancel(auth(),old,"cancel-old"))["phase"]=="cancelled"
        assert p.goals[store.get_dispatch(new["task_id"])["backend_goal_id"]]["phase"]=="running"
    asyncio.run(run())


def test_stale_localization_and_unbound_observation_rejected(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        clock.advance_ns(150_000_000)
        p.state_age_ns=120_000_000
        with pytest.raises(SdkError):await submit(c,s,motion)
        assert p.executions==0
        p.state_age_ns=0
        bad=copy.deepcopy(motion)
        bad["mode"]="observation_bound"
        bad["observation"]=dict(source_id="unregistered",sample_id="invented",source_timestamp=dict(value_ns=clock.monotonic_ns(),clock_domain=clock.boot_id,uncertainty_ns=0),max_age_ns=100_000_000)
        with pytest.raises(SdkError):await submit(c,s,bad)
        assert p.executions==0
    asyncio.run(run())


def test_db_fault_withdraws_renewals_and_never_confirms_stop(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))["value"]
        await c.drain()
        count=len(p.renewals)
        store._failed=True
        await c.poll()
        assert len(p.renewals)==count
        assert ("revoke",s["control_epoch"]) in p.calls
        assert c.get_task(auth(),handle)["stop_status"]!="confirmed"
        with pytest.raises(SdkError):await submit(c,s,motion,2)
    asyncio.run(run())


def test_new_stop_invalidates_rearm_in_progress(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        # This case deliberately holds the rearm's evidence read across a new stop. Test
        # stop-revision invalidation, not a 200 ms wall-clock I/O timeout under slow fsync.
        c.provider_timeout_s=10.0
        await c.stop(auth(),"r1","base",s["namespace_id"]+":first")
        entered,release=asyncio.Event(),asyncio.Event()
        read=p.read_evidence
        async def delayed(resource):
            entered.set()
            await release.wait()
            return await read(resource)
        p.read_evidence=delayed
        resetting=asyncio.create_task(c.rearm(auth(),"r1","base",s["control_epoch"],"older reset"))
        await asyncio.wait_for(entered.wait(),1)
        await asyncio.wait_for(c.stop(auth(),"r1","base",s["namespace_id"]+":newer"),1)
        release.set()
        with pytest.raises(SdkError) as e:await resetting
        assert e.value.code=="STALE_RESET"
        assert c.sessions.resource("r1","base").latched
    asyncio.run(run())


def test_dispatch_rechecks_freshness_after_acceptance(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))["value"]
        clock.advance_ns(150_000_000)
        p.state_age_ns=120_000_000
        await c.drain()
        assert p.executions==0
        result=c.get_task(auth(),handle)
        assert result["stop_status"]=="not_executed" and result["phase"]=="failed"
        assert c.sessions.resource("r1","base").latched
    asyncio.run(run())


def test_digest_conflict_is_cross_session_and_resource(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        accepted=await submit(c,s,motion)
        await c.drain()
        changed=dict(motion,x=3.0)
        with pytest.raises(SdkError) as e:await submit(c,s,changed)
        assert e.value.code=="REQUEST_CONFLICT"
        assert p.executions==1
        assert (await submit(c,s,motion))==accepted
        observer=c.sessions.open(auth(),"r1","base")
        old_id=dict(namespace_id=s["namespace_id"],sequence=1)
        replay=await c.submit(auth(),"r1",session_id=observer["session_id"],control_epoch=observer["control_epoch"],
            request_id=old_id,definition_version="1",resource="base",motion=motion)
        assert replay==accepted
        with pytest.raises(SdkError) as changed_resource:
            await c.submit(auth(),"r1",session_id=observer["session_id"],control_epoch=observer["control_epoch"],
                request_id=old_id,definition_version="1",resource="arm",motion=motion)
        assert changed_resource.value.code=="REQUEST_CONFLICT"
        assert p.executions==1
    asyncio.run(run())


@pytest.mark.parametrize("path",["complete","stop"])
def test_cached_stationary_feedback_before_fence_cannot_release(store,clock,motion,path):
    async def run():
        c,p,s=await setup(store,clock)
        cached=await p.read_evidence("base")
        # A prior task can have stationary evidence in the same live claim epoch.
        cached["control_epoch"]=s["control_epoch"]
        handle=(await submit(c,s,motion))["value"]
        await c.drain()
        clock.advance_ns(30_000_000)
        async def old_feedback(resource):return cached
        p.read_evidence=old_feedback
        if path=="complete":
            p.complete(store.get_dispatch(handle["task_id"])["backend_goal_id"])
            await c.poll()
            assert c.get_task(auth(),handle)["stop_status"]!="confirmed"
            with pytest.raises(SdkError):await submit(c,s,motion,2)
        else:
            await c.stop(auth(),"r1","base",s["namespace_id"]+":stop")
            with pytest.raises(SdkError):await c.rearm(auth(),"r1","base",s["control_epoch"],"cached proof")
            assert c.sessions.resource("r1","base").latched
    asyncio.run(run())


def test_rearm_on_live_claim_does_not_revoke_running_task(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))["value"]
        await c.drain()
        revokes=[call for call in p.calls if call[0]=="revoke"]
        with pytest.raises(SdkError):await c.rearm(auth(),"r1","base",s["control_epoch"],"invalid reset")
        assert [call for call in p.calls if call[0]=="revoke"]==revokes
        assert c.get_task(auth(),handle)["phase"]=="running"
    asyncio.run(run())


@pytest.mark.parametrize("stage",["accepted","marker","received","reply"])
def test_crash_recovery_reconciles_preallocated_goal_without_resend(tmp_path,motion,stage):
    import json
    import os
    from pathlib import Path
    import subprocess
    import sys
    from open_robot_sdk.testing import FakeClock
    from robot_gateway.execution.store import TaskStore
    path,manifest,backend=tmp_path/"crash.sqlite",tmp_path/"accepted.json",tmp_path/"backend.json"
    script=r'''
import asyncio,json,os,sys
from pathlib import Path
from open_robot_sdk.testing import FakeClock
from robot_gateway.execution.store import TaskStore
from tests.execution.test_coordinator import make_service,auth,submit
from tests.execution.fake_provider import FakeProvider
clock=FakeClock(boot_id="test-boot")
store=TaskStore(sys.argv[1],clock=clock,namespace_ttl_ns=2000000000,history_ttl_ns=4000000000,max_tasks=100)
stage=sys.argv[4]
class Backend(FakeProvider):
    async def dispatch(self,record):
        if stage=="marker":os._exit(51)
        outcome=await super().dispatch(record)
        with open(sys.argv[3],"w") as f:
            json.dump(record,f)
            f.flush()
            os.fsync(f.fileno())
        if stage=="received":os._exit(52)
        return outcome
async def run():
    provider=Backend(clock)
    c,p=make_service(store,clock,provider)
    clock.advance_ns(20000000)
    await c.rearm(auth(),"r1","base",1,"startup")
    s=c.sessions.claim(auth(),c.sessions.open(auth(),"r1","base")["session_id"])
    if stage=="reply":
        store._db.set_trace_callback(lambda sql:os._exit(53) if sql.startswith("UPDATE tasks SET snapshot") and '"phase":"running"' in sql else None)
    result=await submit(c,s,json.loads(sys.argv[5]))
    Path(sys.argv[2]).write_text(json.dumps({"handle":result["value"],"request_id":{"namespace_id":s["namespace_id"],"sequence":1}}))
    if stage=="accepted":os._exit(50)
    await c.drain()
    os._exit(99)
asyncio.run(run())
'''
    # The child imports the same packages as this process (the SDK under test, not an installed one).
    env=dict(os.environ,PYTHONPATH=os.pathsep.join(filter(None,[str(Path(__file__).resolve().parents[2]),os.environ.get("PYTHONPATH")])))
    result=subprocess.run([sys.executable,"-c",script,str(path),str(manifest),str(backend),stage,json.dumps(motion)],env=env,timeout=10,capture_output=True,text=True)
    assert result.returncode=={"accepted":50,"marker":51,"received":52,"reply":53}[stage],result.stderr
    saved=json.loads(manifest.read_text())
    clock=FakeClock(boot_id="test-boot",now_ns=20_000_000)
    with TaskStore(path,clock=clock,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
        async def run():
            provider=FakeProvider(clock)
            if backend.exists():
                record=json.loads(backend.read_text())
                provider.goals[record["backend_goal_id"]]=dict(record=record,phase="running")
                provider.executions=1
                provider.moving=True
                provider.evidence_epoch=record["control_epoch"]
            c,p=make_service(store,clock,provider)
            original=store.get_dispatch(saved["handle"]["task_id"])
            executions=p.executions
            await c.recover()
            assert p.executions==executions
            assert not any(call[0]=="dispatch" for call in p.calls)
            assert store.lookup_submission(auth().identity,"r1",saved["request_id"])["value"]==saved["handle"]
            snapshot=c.get_task(auth(),saved["handle"])
            if stage=="accepted":assert snapshot["stop_status"]=="not_executed"
            else:
                assert ("lookup",original["backend_goal_id"]) in p.calls
                audit=store.get_reconciliation(original["task"]["task_id"])
                assert audit["snapshot"]["backend_goal_id"]==original["backend_goal_id"]
                assert audit["snapshot"]["phase"]==(None if stage=="marker" else "running")
                assert snapshot["stop_status"]!="not_executed"
            assert c.sessions.resource("r1","base").latched
        asyncio.run(run())


def test_recovery_preserves_recorded_terminal_phase(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))["value"]
        await c.drain()
        p.complete(store.get_dispatch(handle["task_id"])["backend_goal_id"])
        await c.poll()
        assert c.get_task(auth(),handle)["phase"]=="succeeded"
        await c.recover()
        assert c.get_task(auth(),handle)["phase"]=="succeeded"
        assert p.executions==1
    asyncio.run(run())


def test_slow_watch_reports_gap_and_terminal_snapshot(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))["value"]
        stream=c.watch_task(auth(),handle,poll_interval_s=0.001)
        first=await anext(stream)
        assert first["value"]["phase"]=="accepted"
        await c.drain()
        p.complete(store.get_dispatch(handle["task_id"])["backend_goal_id"])
        p.stationary()
        await c.poll()
        assert (await anext(stream))["kind"]=="gap"
        last=await anext(stream)
        assert last["kind"]=="task" and last["value"]["phase"]=="succeeded"
        assert last["value"]["stop_status"]=="confirmed"
        await stream.aclose()
        assert not any(call[0]=="cancel" for call in p.calls)
    asyncio.run(run())


def test_stop_without_task_and_old_retry_does_not_stop_new_epoch(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        stop_id=s["namespace_id"]+":scope-stop"
        handle=await c.stop(auth(),"r1","base",stop_id)
        await c.poll()
        assert c.get_stop(auth(),handle)["stop_status"]=="confirmed"
        await c.rearm(auth(),"r1","base",s["control_epoch"],"confirmed reset")
        fresh=c.sessions.claim(auth(),c.sessions.open(auth(),"r1","base")["session_id"])
        task=(await submit(c,fresh,motion))["value"]
        await c.drain()
        calls=list(p.calls)
        assert await c.stop(auth(),"r1","base",stop_id)==handle
        assert p.calls==calls
        assert c.get_task(auth(),task)["phase"]=="running"
    asyncio.run(run())


def test_clock_exception_still_sends_revoke(store,clock,motion,monkeypatch):
    async def run():
        c,p,s=await setup(store,clock)
        await submit(c,s,motion)
        await c.drain()
        def suspended():
            error=SdkError("suspend detected")
            error.code="CLOCK_INVALID"
            raise error
        monkeypatch.setattr(clock,"monotonic_ns",suspended)
        await c.poll()
        assert ("revoke",s["control_epoch"]) in p.calls
        assert not store.healthy
    asyncio.run(run())


def test_inflight_old_scope_proof_cannot_confirm_new_stop(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        await c.stop(auth(),"r1","base",s["namespace_id"]+":old")
        entered,release=asyncio.Event(),asyncio.Event()
        original=p.read_evidence
        async def delayed(resource):
            old=await original(resource)
            entered.set()
            await release.wait()
            return old
        p.read_evidence=delayed
        polling=asyncio.create_task(c.poll())
        await asyncio.wait_for(entered.wait(),1)
        clock.advance_ns(1_000_000)
        newer=await c.stop(auth(),"r1","base",s["namespace_id"]+":new")
        release.set()
        await polling
        assert c.get_stop(auth(),newer)["stop_status"]!="confirmed"
    asyncio.run(run())


def test_pending_stationary_window_does_not_turn_normal_completion_into_fault(store,clock,motion):
    from robot_gateway.execution.store import fail
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))['value'];await c.drain()
        p.complete(store.get_dispatch(handle['task_id'])['backend_goal_id'])
        original=p.read_evidence
        async def pending(resource):raise fail('STOP_PENDING','stationary window not yet complete')
        p.read_evidence=pending
        await c.poll()
        assert not c.sessions.resource('r1','base').latched
        assert store.resource_status('r1','base')['task_id']==handle['task_id']
        assert c.get_task(auth(),handle)['stop_status']!='confirmed'
        p.read_evidence=original;p.stationary();await c.poll()
        assert c.get_task(auth(),handle)['stop_status']=='confirmed'
        assert store.resource_status('r1','base')['task_id'] is None
    asyncio.run(run())


def test_late_failed_renewal_does_not_latch_retired_task_or_successor(store,clock,motion):
    async def run():
        c,p,s=await setup(store,clock)
        handle=(await submit(c,s,motion))['value'];await c.drain()
        clock.advance_ns(80_000_000)
        actions=c.supervisor.tick()
        entered=asyncio.Event();release=asyncio.Event();original=p.renew
        async def delayed(value):
            entered.set();await release.wait();raise OSError('old renewal refused after retirement')
        p.renew=delayed
        sending=asyncio.create_task(c._send_actions(actions))
        await asyncio.wait_for(entered.wait(),.5)
        p.complete(store.get_dispatch(handle['task_id'])['backend_goal_id']);p.stationary()
        await c.poll()
        assert c.get_task(auth(),handle)['stop_status']=='confirmed'
        p.renew=original
        successor=(await submit(c,s,motion,2))['value'];await c.drain()
        release.set();await sending
        assert store.resource_status('r1','base')['task_id']==successor['task_id']
        assert not c.sessions.resource('r1','base').latched
    asyncio.run(run())


def test_poll_refreshes_an_activated_task_while_its_dispatch_reply_is_pending(store,clock,motion):
    # Orin P4A diagnostic 2: poll skipped localization refresh for the whole dispatch
    # worker lifetime, so a renewal after activation kept the first source deadline
    # and the gate lease expired while newer localization was available.
    async def run():
        c,p,s=await setup(store,clock)
        p.before_reply.clear()
        await submit(c,s,motion)
        await p.received.wait()  # activated and renewed; dispatch reply still pending
        first=p.renewals[-1]["valid_until_ns"]
        clock.advance_ns(90_000_000)  # renewal period elapsed; provider state is newer
        await c.poll()
        assert len(p.renewals)==2 and p.renewals[-1]["valid_until_ns"]==first+90_000_000
        p.before_reply.set();await c.drain()
    asyncio.run(run())


def test_supervise_renews_while_reconcile_waits_on_a_slow_backend_lookup(store,clock,motion):
    # Orin P4A diagnostic 3: renewal shared one serial poll with lookup and health
    # I/O, so the lease cadence was 120-237 ms against 165-327 ms renewal lifetimes
    # (minimum margin 4.8 ms). supervise() owns refresh, renewal and health and
    # must not wait for reconcile(); poll() still runs both in the old order.
    async def run():
        c,p,s=await setup(store,clock)
        await submit(c,s,motion);await c.drain()
        first=p.renewals[-1]["valid_until_ns"];goal=p.renewals[-1]["backend_goal_id"]
        entered=asyncio.Event();release=asyncio.Event();original=p.lookup
        async def slow(g):
            entered.set();await release.wait();return await original(g)
        p.lookup=slow
        reconcile=asyncio.create_task(c.reconcile());await entered.wait()
        clock.advance_ns(100_000_000)
        await c.supervise()
        assert not reconcile.done() and ("lookup",goal) not in p.calls
        assert len(p.renewals)==2 and p.renewals[-1]["valid_until_ns"]==first+100_000_000
        release.set();await reconcile
        assert ("lookup",goal) in p.calls and len(p.renewals)==2
    asyncio.run(run())


def test_drain_does_not_livelock_when_worker_completes_before_done_callback(tmp_path,motion):
    # TDPI F-08 diagnostic: _start_dispatch removes finished workers in a done_callback
    # scheduled on the next loop turn. If drain() runs in the same turn right after a
    # worker completes (before its done_callback executes), `while self._workers:
    # await asyncio.gather(*list(self._workers.values()))` awaits an already-done
    # GatheringFuture without yielding to the event loop, starving the done_callback.
    # Run in a bounded subprocess so a livelock regression fails promptly across all
    # platforms/threads without mutating process-global SIGALRM state, and trigger at
    # _dispatch's post-_io update_task step so the race window is hit on Python 3.11+.
    import json,os,subprocess,sys
    from pathlib import Path

    path=tmp_path/"drain_livelock.sqlite"
    script=r'''
import asyncio,json,sys
from open_robot_sdk.testing import FakeClock
from robot_gateway.execution.store import TaskStore
from tests.execution.test_coordinator import auth,make_service,submit

clock=FakeClock(boot_id="test-boot")
with TaskStore(sys.argv[1],clock=clock,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
    motion=json.loads(sys.argv[2])

    async def run():
        c,p=make_service(store,clock)
        clock.advance_ns(20_000_000)
        await c.rearm(auth(),"r1","base",1,"test startup")
        s=c.sessions.claim(auth(),c.sessions.open(auth(),"r1","base")["session_id"])
        loop=asyncio.get_running_loop()
        control_ready=loop.create_future()
        hit_precondition=False
        drained_tid=None

        async def control_loop():
            nonlocal hit_precondition,drained_tid
            await control_ready
            # Verify the exact race window was hit: worker is done() yet still in _workers
            # because its done_callback has not run yet.
            assert c._workers and all(w.done() for w in c._workers.values())
            hit_precondition=True
            drained_tid=next(iter(c._workers))
            await c.drain()
            assert not c._workers
            # Negative guard: if a replacement worker for the same task_id is registered
            # before the old worker's delayed done_callback fires, the stale callback must
            # not evict the replacement.
            replacement=loop.create_future()
            c._workers[drained_tid]=replacement
            await asyncio.sleep(0)  # allow old worker's done_callback to execute
            assert c._workers.get(drained_tid) is replacement
            c._workers.pop(drained_tid,None)

        orig_update_task=store.update_task
        def hooked_update_task(task_id,**changes):
            result=orig_update_task(task_id,**changes)
            if changes.get("phase")=="running" and not control_ready.done():
                control_ready.set_result(None)
            return result
        store.update_task=hooked_update_task

        ctrl_task=asyncio.create_task(control_loop())
        await submit(c,s,motion)
        await ctrl_task
        assert hit_precondition and drained_tid is not None
        assert not c._workers
        assert p.executions==1

    asyncio.run(run())
'''
    env=dict(os.environ,PYTHONPATH=os.pathsep.join(filter(None,[str(Path(__file__).resolve().parents[2]),os.environ.get("PYTHONPATH")])))
    result=subprocess.run([sys.executable,"-c",script,str(path),json.dumps(motion)],env=env,timeout=10,capture_output=True,text=True)
    assert result.returncode==0,result.stderr or result.stdout


def test_drain_cleans_up_failed_worker_on_exception(store,clock):
    async def run():
        c,_,_=await setup(store,clock)
        async def boom():
            raise RuntimeError("boom")
        task=asyncio.create_task(boom())
        c._workers["t-err"]=task
        task.add_done_callback(lambda t:c._workers.pop("t-err",None) if c._workers.get("t-err") is t else None)
        with pytest.raises(RuntimeError,match="boom"):
            await c.drain()
        assert "t-err" not in c._workers
        # Re-entering drain() in the same turn must not re-raise or livelock.
        await c.drain()
    asyncio.run(run())


def test_drain_cleans_up_already_failed_worker_before_done_callback(store,clock):
    async def run():
        c,_,_=await setup(store,clock)
        loop=asyncio.get_running_loop()
        ready=loop.create_future()
        hit_precondition=False

        async def boom(_task_id):
            ready.set_result(None)
            raise RuntimeError("boom")

        async def control():
            nonlocal hit_precondition
            await ready
            # Precondition: task has already failed (done() == True) while its
            # done_callback is still queued, so drain()'s finally block must pop it.
            assert "t-err" in c._workers and c._workers["t-err"].done()
            hit_precondition=True
            with pytest.raises(RuntimeError,match="boom"):
                await c.drain()
            assert "t-err" not in c._workers
            # Negative guard: delayed _start_dispatch done_callback from the failed
            # worker must not evict a replacement worker registered under the same task_id.
            replacement=loop.create_future()
            c._workers["t-err"]=replacement
            await asyncio.sleep(0)
            assert c._workers.get("t-err") is replacement
            c._workers.pop("t-err",None)
            await c.drain()

        c._dispatch=boom
        ctrl=asyncio.create_task(control())
        c._start_dispatch("t-err")
        await ctrl
        assert hit_precondition
        assert not c._workers
    asyncio.run(run())


def test_drain_waits_for_sibling_workers_when_one_fails(store,clock):
    async def run():
        c,_,_=await setup(store,clock)
        release_sibling=asyncio.Event()
        sibling_finished=False

        async def dispatch(task_id):
            nonlocal sibling_finished
            if task_id=="t-err":
                raise RuntimeError("boom")
            await release_sibling.wait()
            sibling_finished=True

        async def unblocker():
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            release_sibling.set()

        c._dispatch=dispatch
        c._start_dispatch("t-err")
        c._start_dispatch("t-ok")
        unblock=asyncio.create_task(unblocker())

        with pytest.raises(RuntimeError,match="boom"):
            await c.drain()
        assert sibling_finished
        assert not c._workers
        await unblock
    asyncio.run(run())


def test_drain_preserves_and_drains_replacement_worker_registered_mid_drain(store,clock):
    async def run():
        c,_,_=await setup(store,clock)
        release_old=asyncio.Event()
        release_new=asyncio.Event()
        new_finished=False
        calls=0

        async def dispatch(_task_id):
            nonlocal calls,new_finished
            calls+=1
            if calls==1:
                await release_old.wait()
                # Register a replacement worker under the same task_id while drain()
                # is still awaiting the first worker's batch.
                c._start_dispatch("t-rep")
                return
            await release_new.wait()
            new_finished=True

        c._dispatch=dispatch
        c._start_dispatch("t-rep")
        first_worker=c._workers["t-rep"]
        draining=asyncio.create_task(c.drain())
        await asyncio.sleep(0)
        release_old.set()
        await first_worker
        # Yield enough turns for gather's callback and drain()'s finally block to run
        # before releasing the replacement worker.
        for _ in range(3):
            await asyncio.sleep(0)
        # drain()'s finally for the finished first worker must not pop the replacement.
        assert "t-rep" in c._workers and not c._workers["t-rep"].done()
        assert not draining.done()
        release_new.set()
        await draining
        assert new_finished
        assert not c._workers
    asyncio.run(run())


def test_drain_handles_cancelled_worker_and_prioritizes_base_exception(store,clock):
    async def run():
        c,_,_=await setup(store,clock)
        started=asyncio.Event()
        release_sibling=asyncio.Event()
        sibling_finished=False

        async def dispatch(task_id):
            nonlocal sibling_finished
            if task_id=="t-err":
                raise RuntimeError("ordinary error")
            if task_id=="t-cancel":
                started.set()
                await asyncio.Event().wait()
            await release_sibling.wait()
            sibling_finished=True

        async def driver():
            await started.wait()
            c._workers["t-cancel"].cancel()
            await asyncio.sleep(0)
            release_sibling.set()

        c._dispatch=dispatch
        c._start_dispatch("t-err")
        c._start_dispatch("t-cancel")
        c._start_dispatch("t-ok")
        drv=asyncio.create_task(driver())

        # Non-Exception BaseException (CancelledError) must not be masked by an earlier
        # ordinary Exception, and the pending sibling must still finish draining.
        with pytest.raises(asyncio.CancelledError):
            await c.drain()
        assert sibling_finished
        assert not c._workers
        await drv
    asyncio.run(run())


def test_drain_cancellation_propagates_and_keeps_unfinished_workers_tracked(store,clock):
    async def run():
        c,_,_=await setup(store,clock)
        entered=asyncio.Event()
        release_later=asyncio.Event()
        later_finished=False

        async def dispatch(task_id):
            nonlocal later_finished
            if task_id=="t-slow":
                entered.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    c._start_dispatch("t-later")
                    raise
            await release_later.wait()
            later_finished=True

        c._dispatch=dispatch
        c._start_dispatch("t-slow")
        await entered.wait()
        done_fut=asyncio.get_running_loop().create_future()
        done_fut.set_result(None)
        c._workers["t-done"]=done_fut

        draining=asyncio.create_task(c.drain())
        await asyncio.sleep(0)
        draining.cancel()
        with pytest.raises(asyncio.CancelledError):
            await draining
        assert "t-done" not in c._workers
        assert "t-slow" not in c._workers
        assert "t-later" in c._workers and not c._workers["t-later"].done()

        release_later.set()
        await c.drain()
        assert later_finished
        assert not c._workers
    asyncio.run(run())
