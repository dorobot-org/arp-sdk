use robot_client::{
    testing::{Action, ScriptedTransport},
    transport::Delivery,
    Client, ClientOptions,
};
use robot_model::*;
use serde_json::json;
use std::{sync::Arc, time::Duration};
fn robot() -> RobotId {
    RobotId::new("r1").unwrap()
}
fn resource() -> Resource {
    Resource::new("base").unwrap()
}
fn session() -> Session {
    serde_json::from_value(json!({"session_id":"s1","robot_id":"r1","resource":"base","control_epoch":"1","namespace_id":"ns1","heartbeat_interval_ns":"100000000","expires_at_ns":"300000000","boot_id":"boot1","claimed":true})).unwrap()
}
fn request_id() -> RequestId {
    RequestId {
        namespace_id: NamespaceId::new("ns1").unwrap(),
        sequence: U64(1),
    }
}
fn handle() -> TaskHandle {
    TaskHandle {
        robot_id: robot(),
        task_id: TaskId::new("t1").unwrap(),
        service_epoch: ServiceEpoch::new("svc1").unwrap(),
    }
}
fn motion() -> MoveTo {
    serde_json::from_value(json!({"frame":"map","x":1.0,"y":2.0,"yaw":null,"mode":"static_target","observation":null,"limits":{"linear_speed_m_s":0.2,"angular_speed_rad_s":0.3},"budget_ns":"1000000000","valid_until":null})).unwrap()
}
fn snapshot(phase: TaskPhase) -> TaskSnapshot {
    TaskSnapshot {
        result: None,
        handle: handle(),
        phase,
        stop_status: StopStatus::Unknown,
        control_epoch: U64(1),
        backend_goal_id: BackendGoalId::new("g1").unwrap(),
        cursor: Cursor {
            service_epoch: ServiceEpoch::new("svc1").unwrap(),
            event_seq: U64(1),
        },
        evidence: None,
        error: None,
    }
}
fn client(t: Arc<ScriptedTransport>) -> Client {
    Client::with_handle(
        t,
        tokio::runtime::Handle::current(),
        ClientOptions {
            request_timeout: Duration::from_millis(50),
            poll_interval: Duration::from_millis(10),
            event_capacity: 8,
        },
    )
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn lost_reply_is_unknown_no_auto_resubmit() {
    let t = Arc::new(ScriptedTransport::default());
    t.push("submit_move_to", Action::Fail(Delivery::MayHaveBeenSent));
    let c = client(t.clone());
    let result = c
        .submit_move_to(&session(), request_id(), "1".into(), motion())
        .await
        .unwrap();
    assert!(matches!(result, Submission::Unknown(_)));
    t.reply("lookup_submission", Submission::Unknown(request_id()));
    assert!(matches!(
        c.lookup_submission(robot(), request_id()).await.unwrap(),
        Submission::Unknown(_)
    ));
    assert_eq!(t.count("submit_move_to"), 1);
}
#[tokio::test(start_paused = true)]
async fn definitely_not_sent_stays_distinct() {
    let t = Arc::new(ScriptedTransport::default());
    t.push("submit_move_to", Action::Fail(Delivery::DefinitelyNotSent));
    let error = client(t)
        .submit_move_to(&session(), request_id(), "1".into(), motion())
        .await
        .unwrap_err();
    assert_eq!(error.submission, SubmissionState::NotSubmitted);
    assert_eq!(error.code, "TRANSPORT_NOT_SENT");
}
#[tokio::test(start_paused = true)]
async fn wait_timeout_and_drop_do_not_cancel() {
    let t = Arc::new(ScriptedTransport::default());
    t.push("get_task", Action::Hang);
    let c = client(t.clone());
    assert_eq!(
        c.wait_task(handle(), Duration::from_millis(20))
            .await
            .unwrap_err()
            .code,
        "WAIT_TIMEOUT"
    );
    drop(handle());
    assert_eq!(t.count("request_cancel"), 0);
    assert_eq!(t.count("stop"), 0);
}
#[tokio::test(start_paused = true)]
async fn cancelled_wait_does_not_cancel_remote() {
    let t = Arc::new(ScriptedTransport::default());
    t.push("get_task", Action::Hang);
    let c = client(t.clone());
    let join = tokio::spawn(async move { c.wait_task(handle(), Duration::from_secs(1)).await });
    for _ in 0..100 {
        if t.count("get_task") == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(t.count("get_task"), 1);
    join.abort();
    assert!(join.await.unwrap_err().is_cancelled());
    assert_eq!(t.count("request_cancel"), 0);
    assert_eq!(t.count("stop"), 0);
}
#[tokio::test(start_paused = true)]
async fn terminal_task_is_not_physical_stop() {
    let t = Arc::new(ScriptedTransport::default());
    t.reply("get_task", snapshot(TaskPhase::Cancelled));
    t.push("get_task", Action::Hang);
    let c = client(t.clone());
    assert_eq!(
        c.wait_task(handle(), Duration::from_millis(20))
            .await
            .unwrap()
            .phase,
        TaskPhase::Cancelled
    );
    assert_eq!(
        c.wait_stopped(StopTarget::Task(handle()), Duration::from_millis(20))
            .await
            .unwrap_err()
            .code,
        "WAIT_TIMEOUT"
    );
}
#[tokio::test(start_paused = true)]
async fn gap_requires_snapshot() {
    let t = Arc::new(ScriptedTransport::default());
    t.event(WireEvent::Gap { cursor: None });
    t.reply("get_task", snapshot(TaskPhase::Succeeded));
    let c = client(t.clone());
    let mut stream = c.watch_task(handle(), None).await.unwrap();
    assert!(matches!(
        stream.recv().await.unwrap().unwrap(),
        WireEvent::Gap { .. }
    ));
    assert!(
        matches!(stream.recv().await.unwrap().unwrap(),WireEvent::Task(s) if s.phase==TaskPhase::Succeeded)
    );
    assert_eq!(t.count("get_task"), 1);
}
#[tokio::test(start_paused = true)]
async fn close_is_bounded_and_preserves_query_ids() {
    let t = Arc::new(ScriptedTransport::default());
    t.reply("open_session", session());
    t.push("release_session", Action::Hang);
    let c = client(t.clone());
    c.open_session(robot(), resource()).await.unwrap();
    let result = c.close(Duration::from_millis(20)).await;
    assert!(result.local_closed);
    assert_eq!(result.release_outcomes.len(), 1);
    assert!(!result.release_outcomes[0].acknowledged);
    assert_eq!(result.release_outcomes[0].session_id, session().session_id);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(t.count("heartbeat"), 0);
    assert!(t.closed.load(std::sync::atomic::Ordering::SeqCst));
}
#[tokio::test(start_paused = true)]
async fn observer_close_does_not_release_another_session() {
    let t = Arc::new(ScriptedTransport::default());
    let result = client(t.clone()).close(Duration::from_millis(20)).await;
    assert!(result.local_closed);
    assert!(result.release_outcomes.is_empty());
    assert_eq!(t.count("release_session"), 0);
}

#[tokio::test(start_paused = true)]
async fn forged_task_response_and_missing_stop_evidence_are_rejected() {
    let t = Arc::new(ScriptedTransport::default());
    let mut wrong = snapshot(TaskPhase::Succeeded);
    wrong.handle.task_id = TaskId::new("another-task").unwrap();
    t.reply("get_task", wrong);
    let c = client(t.clone());
    assert_eq!(
        c.wait_task(handle(), Duration::from_millis(20))
            .await
            .unwrap_err()
            .code,
        "PROTOCOL_ERROR"
    );
    let mut incomplete = snapshot(TaskPhase::Succeeded);
    incomplete.stop_status = StopStatus::Confirmed;
    t.reply("get_task", incomplete);
    assert_eq!(
        c.wait_stopped(StopTarget::Task(handle()), Duration::from_millis(20))
            .await
            .unwrap_err()
            .code,
        "PROTOCOL_ERROR"
    );
}

#[tokio::test(start_paused = true)]
async fn gap_recovery_does_not_replay_older_running_event() {
    let t = Arc::new(ScriptedTransport::default());
    t.event(WireEvent::Gap { cursor: None });
    t.event(WireEvent::Task(snapshot(TaskPhase::Running)));
    let mut done = snapshot(TaskPhase::Succeeded);
    done.cursor.event_seq = U64(3);
    t.reply("get_task", done);
    let c = client(t);
    let mut stream = c.watch_task(handle(), None).await.unwrap();
    assert!(matches!(
        stream.recv().await.unwrap().unwrap(),
        WireEvent::Gap { .. }
    ));
    assert!(
        matches!(stream.recv().await.unwrap().unwrap(),WireEvent::Task(s) if s.phase==TaskPhase::Succeeded)
    );
    assert!(
        stream.recv().await.is_none(),
        "stale running event must not follow a recovered terminal snapshot"
    );
}

#[tokio::test(start_paused = true)]
async fn local_wait_timeout_does_not_claim_task_was_never_submitted() {
    let t = Arc::new(ScriptedTransport::default());
    t.push("get_task", Action::Hang);
    let error = client(t)
        .wait_task(handle(), Duration::from_millis(20))
        .await
        .unwrap_err();
    assert_eq!(error.submission, SubmissionState::Accepted);
    assert_eq!(error.task_id, Some(handle().task_id));
}

#[tokio::test(start_paused = true)]
async fn owned_session_heartbeat_stops_after_release() {
    let t = Arc::new(ScriptedTransport::default());
    t.reply("open_session", session());
    t.reply(
        "heartbeat",
        SessionSnapshot {
            session: session(),
            released: false,
            stop_handle: None,
        },
    );
    t.reply(
        "release_session",
        SessionSnapshot {
            session: session(),
            released: true,
            stop_handle: None,
        },
    );
    let c = client(t.clone());
    let s = c.open_session(robot(), resource()).await.unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(100)).await;
    for _ in 0..50 {
        if t.count("heartbeat") == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(t.count("heartbeat"), 1);
    assert!(c.release_session(&s).await.unwrap().released);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(t.count("heartbeat"), 1);
}

#[tokio::test(start_paused = true)]
async fn close_stops_backpressured_watch_worker() {
    let t = Arc::new(ScriptedTransport::default());
    for seq in 1..=3 {
        let mut s = snapshot(TaskPhase::Running);
        s.cursor.event_seq = U64(seq);
        t.event(WireEvent::Task(s));
    }
    let c = Client::with_handle(
        t,
        tokio::runtime::Handle::current(),
        ClientOptions {
            request_timeout: Duration::from_millis(50),
            poll_interval: Duration::from_millis(10),
            event_capacity: 1,
        },
    )
    .unwrap();
    let mut stream = c.watch_task(handle(), None).await.unwrap();
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    c.close(Duration::from_millis(20)).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(stream.recv().await.is_some());
    assert!(
        stream.recv().await.is_none(),
        "blocked worker must stop without waiting for consumer to drain"
    );
}

#[tokio::test(start_paused = true)]
async fn state_gap_queries_authoritative_state() {
    let t = Arc::new(ScriptedTransport::default());
    t.event(WireEvent::Gap { cursor: None });
    let stamp = json!({"value_ns":"10","clock_domain":"sensor-clock","uncertainty_ns":"1"});
    let state:RobotState=serde_json::from_value(json!({"robot_id":"r1","frame":"map","x":1.0,"y":2.0,"yaw":0.0,"source_timestamp":stamp,"source_id":"loc1","valid":true,
        "availability":{"online":true,"fault":null,"occupied":false,"observed_at":stamp}})).unwrap();
    t.reply("read_state", &state);
    let c = client(t.clone());
    let mut stream = c.subscribe_state(robot(), None).await.unwrap();
    assert!(matches!(
        stream.recv().await.unwrap().unwrap(),
        WireEvent::Gap { .. }
    ));
    assert!(matches!(stream.recv().await.unwrap().unwrap(),WireEvent::State(s) if s==state));
    assert_eq!(t.count("read_state"), 1);
}

#[tokio::test(start_paused = true)]
async fn backpressured_observer_does_not_keep_dropped_owner_alive() {
    let t = Arc::new(ScriptedTransport::default());
    t.reply("open_session", session());
    for _ in 0..10 {
        t.reply(
            "heartbeat",
            SessionSnapshot {
                session: session(),
                released: false,
                stop_handle: None,
            },
        );
    }
    for seq in 1..=3 {
        let mut s = snapshot(TaskPhase::Running);
        s.cursor.event_seq = U64(seq);
        t.event(WireEvent::Task(s));
    }
    let c = Client::with_handle(
        t.clone(),
        tokio::runtime::Handle::current(),
        ClientOptions {
            event_capacity: 1,
            ..Default::default()
        },
    )
    .unwrap();
    c.open_session(robot(), resource()).await.unwrap();
    let mut stream = c.watch_task(handle(), None).await.unwrap();
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    drop(c);
    tokio::time::advance(Duration::from_secs(1)).await;
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        t.count("heartbeat"),
        0,
        "observation must not retain control ownership"
    );
    assert!(stream.recv().await.is_some());
    assert!(stream.recv().await.is_none());
}
