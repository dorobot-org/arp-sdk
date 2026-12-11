//! Cross-language parity runner for Rust `robot-client`.
//!
//! Invoked by `tools/sdk/cross_lang_parity.py` against the same live loopback
//! gateway fixture as the Python SDK (`arp_sdk.Client`). Emits one structured
//! JSON object to stdout for strict field/phase/error-code comparison.

use robot_client::{
    transport::Transport,
    transports::{WsTransport, ZenohTransport},
    Client, ClientOptions,
};
use robot_model::*;
use serde_json::{json, Map, Value};
use std::{env, sync::Arc, time::Duration};

fn make_transport(kind: &str, endpoint: &str, token: &str) -> Result<Arc<dyn Transport>, SdkError> {
    let map_err = |e: robot_client::transport::TransportFailure| {
        SdkError::new("TRANSPORT_ERROR", "transport", e.detail)
    };
    match kind {
        "ws" => Ok(Arc::new(
            WsTransport::new(endpoint.into(), token.into()).map_err(map_err)?,
        )),
        "zenoh" => Ok(Arc::new(
            ZenohTransport::new(endpoint.into(), token.into()).map_err(map_err)?,
        )),
        other => Err(SdkError::invalid(format!("unsupported transport: {other}"))),
    }
}

fn make_client(transport: Arc<dyn Transport>) -> Result<Client, SdkError> {
    Client::with_handle(
        transport,
        tokio::runtime::Handle::current(),
        ClientOptions {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            ..Default::default()
        },
    )
}

fn err_json(e: &SdkError) -> Value {
    json!({
        "code": e.code,
        "category": e.category,
        "retry_advice": serde_json::to_value(&e.retry_advice).unwrap(),
        "submission": serde_json::to_value(&e.submission).unwrap(),
    })
}

fn move_to(x: f64, y: f64, linear_speed: f64) -> MoveTo {
    MoveTo {
        frame: "map".into(),
        x,
        y,
        yaw: None,
        mode: ObservationMode::StaticTarget,
        observation: None,
        limits: Limits {
            linear_speed_m_s: linear_speed,
            angular_speed_rad_s: 0.3,
        },
        budget_ns: U64(1_000_000_000),
        valid_until: None,
    }
}

fn arg(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

async fn run_interop(
    kind: &str,
    endpoint: &str,
    token: &str,
    robot: &str,
    ns: &str,
    seq: u64,
) -> Result<Value, Box<dyn std::error::Error>> {
    let client = make_client(make_transport(kind, endpoint, token)?)?;
    let robot_id = RobotId::new(robot)?;
    let req_id = RequestId {
        namespace_id: NamespaceId::new(ns)?,
        sequence: U64(seq),
    };
    let lookup = client.lookup_submission(robot_id, req_id).await?;
    let handle = match &lookup {
        SubmissionLookup::Accepted(h) => h.clone(),
        other => return Err(format!("expected Accepted lookup, got {other:?}").into()),
    };
    let before = client.get_task(&handle).await?;
    let cancelled = client
        .request_cancel(&handle, CancelRequestId::new("interop-cancel-1")?)
        .await?;
    let stopped = client
        .wait_stopped(StopTarget::Task(handle.clone()), Duration::from_secs(3))
        .await?;
    let after = client.get_task(&handle).await?;
    let closed = client.close(Duration::from_secs(1)).await;
    Ok(json!({
        "lookup": lookup,
        "before_phase": before.phase,
        "cancel_phase": cancelled.phase,
        "wait_stopped_kind": match stopped {
            StopOutcome::Confirmed(_) => "confirmed",
            StopOutcome::NotExecuted(_) => "not_executed",
        },
        "after": after,
        "closed": closed.local_closed,
    }))
}

async fn run_suite(
    kind: &str,
    endpoint: &str,
    good_token: &str,
    bad_token: &str,
) -> Result<Value, Box<dyn std::error::Error>> {
    let mut out = Map::new();
    let client = make_client(make_transport(kind, endpoint, good_token)?)?;
    let r1 = RobotId::new("r1")?;
    let base = Resource::new("base")?;

    // 1. Discovery & description
    let defs = client.discover().await?;
    out.insert("discover".into(), serde_json::to_value(&defs)?);

    let desc = client.describe(r1.clone()).await?;
    out.insert("describe".into(), serde_json::to_value(&desc)?);

    // 2. State read & state subscription (with stale cursor -> Gap + State)
    let state = client.read_state(r1.clone()).await?;
    out.insert("read_state".into(), serde_json::to_value(&state)?);

    let mut state_stream = client
        .subscribe_state(
            r1.clone(),
            Some(Cursor {
                service_epoch: ServiceEpoch::new("stale-epoch")?,
                event_seq: U64(0),
            }),
        )
        .await?;
    let ev1 = tokio::time::timeout(Duration::from_secs(3), state_stream.recv())
        .await?
        .ok_or("state stream closed before gap")?
        .map_err(|e| SdkError::new("TRANSPORT_ERROR", "transport", e.detail))?;
    let ev2 = tokio::time::timeout(Duration::from_secs(3), state_stream.recv())
        .await?
        .ok_or("state stream closed before snapshot")?
        .map_err(|e| SdkError::new("TRANSPORT_ERROR", "transport", e.detail))?;
    drop(state_stream);
    out.insert(
        "subscribe_state".into(),
        json!([serde_json::to_value(&ev1)?, serde_json::to_value(&ev2)?]),
    );

    // 3. Session open -> unclaimed submit error -> claim -> heartbeat -> get_session
    let opened = client.open_session(r1.clone(), base.clone()).await?;
    let unclaimed_err = client
        .submit_move_to(
            &opened,
            RequestId {
                namespace_id: opened.namespace_id.clone(),
                sequence: U64(99),
            },
            "1".into(),
            move_to(1.0, 2.0, 0.2),
        )
        .await
        .unwrap_err();
    let before_claim = client
        .get_session(r1.clone(), opened.session_id.clone())
        .await?;
    let claimed = client.claim(&opened).await?;
    let hb = client.heartbeat(&claimed, U64(1)).await?;
    let after_claim = client
        .get_session(r1.clone(), claimed.session_id.clone())
        .await?;
    out.insert(
        "session_lifecycle".into(),
        json!({
            "opened": opened,
            "unclaimed_submit_error": err_json(&unclaimed_err),
            "before_claim": before_claim,
            "claimed": claimed,
            "heartbeat": hb,
            "after_claim": after_claim,
        }),
    );

    // 4. Submit -> lookup -> idempotent duplicate -> get_task -> watch_task -> cancel -> wait_stopped
    let rid1 = RequestId {
        namespace_id: claimed.namespace_id.clone(),
        sequence: U64(1),
    };
    let sub1 = client
        .submit_move_to(&claimed, rid1.clone(), "1".into(), move_to(1.0, 2.0, 0.2))
        .await?;
    let lookup1 = client.lookup_submission(r1.clone(), rid1.clone()).await?;
    let dup1 = client
        .submit_move_to(&claimed, rid1.clone(), "1".into(), move_to(1.0, 2.0, 0.2))
        .await?;
    let handle1 = match &sub1 {
        Submission::Accepted(h) => h.clone(),
        other => return Err(format!("expected Accepted, got {other:?}").into()),
    };
    let snap_running = client.get_task(&handle1).await?;

    let mut task_stream = client
        .watch_task(
            handle1.clone(),
            Some(Cursor {
                service_epoch: ServiceEpoch::new("stale-epoch")?,
                event_seq: U64(0),
            }),
        )
        .await?;
    let tev1 = tokio::time::timeout(Duration::from_secs(3), task_stream.recv())
        .await?
        .ok_or("task stream closed before gap")?
        .map_err(|e| SdkError::new("TRANSPORT_ERROR", "transport", e.detail))?;
    let tev2 = tokio::time::timeout(Duration::from_secs(3), task_stream.recv())
        .await?
        .ok_or("task stream closed before snapshot")?
        .map_err(|e| SdkError::new("TRANSPORT_ERROR", "transport", e.detail))?;
    drop(task_stream);

    let cancel_snap = client
        .request_cancel(&handle1, CancelRequestId::new("cancel-1")?)
        .await?;
    let stopped_task = client
        .wait_stopped(StopTarget::Task(handle1.clone()), Duration::from_secs(3))
        .await?;
    let snap_cancelled = client.get_task(&handle1).await?;
    out.insert(
        "task_cancel_flow".into(),
        json!({
            "submitted": sub1,
            "lookup": lookup1,
            "duplicate_same_handle": dup1 == sub1,
            "running": snap_running,
            "watch_events": [serde_json::to_value(&tev1)?, serde_json::to_value(&tev2)?],
            "cancel_response": cancel_snap,
            "wait_stopped": stopped_task,
            "final_snapshot": snap_cancelled,
        }),
    );

    // 5. Submit -> wait_task -> wait_stopped -> final snapshot (x >= 5.0 triggers auto-complete)
    let rid2 = RequestId {
        namespace_id: claimed.namespace_id.clone(),
        sequence: U64(2),
    };
    let sub2 = client
        .submit_move_to(&claimed, rid2, "1".into(), move_to(6.0, 0.0, 0.2))
        .await?;
    let handle2 = match &sub2 {
        Submission::Accepted(h) => h.clone(),
        other => return Err(format!("expected Accepted, got {other:?}").into()),
    };
    let succeeded = client
        .wait_task(handle2.clone(), Duration::from_secs(3))
        .await?;
    let succeeded_stopped = client
        .wait_stopped(StopTarget::Task(handle2.clone()), Duration::from_secs(3))
        .await?;
    let succeeded_final = client.get_task(&handle2).await?;
    out.insert(
        "task_succeed_flow".into(),
        json!({
            "submitted": sub2,
            "wait_task_phase": succeeded.phase,
            "wait_task_result": succeeded.result,
            "wait_stopped": succeeded_stopped,
            "final_snapshot": succeeded_final,
        }),
    );

    // 6. Safety stop -> wait_stopped -> get_stop -> submit while latched error -> rearm
    let stop_handle = client
        .stop(
            r1.clone(),
            base.clone(),
            StopRequestId::new(format!("{}:stop-1", claimed.namespace_id))?,
        )
        .await?;
    let stop_outcome = client
        .wait_stopped(
            StopTarget::Stop(stop_handle.clone()),
            Duration::from_secs(3),
        )
        .await?;
    let stop_snap = client.get_stop(&stop_handle).await?;
    let latched_submit = client
        .submit_move_to(
            &claimed,
            RequestId {
                namespace_id: claimed.namespace_id.clone(),
                sequence: U64(3),
            },
            "1".into(),
            move_to(1.0, 0.0, 0.2),
        )
        .await;
    let latched_submit_json = match latched_submit {
        Ok(sub) => json!({"ok": sub}),
        Err(e) => json!({"error": err_json(&e)}),
    };
    let rearmed_epoch = client
        .rearm(
            r1.clone(),
            base.clone(),
            stop_handle.control_epoch,
            "parity-rearm".into(),
        )
        .await?;
    out.insert(
        "stop_and_rearm".into(),
        json!({
            "stop_handle": stop_handle,
            "stop_snapshot": stop_snap,
            "wait_stopped": stop_outcome,
            "submit_while_stopped": latched_submit_json,
            "rearmed_epoch": rearmed_epoch,
        }),
    );

    // 7. Error handling parity (invalid limits, unknown task, unknown robot)
    let session2 = client.open_session(r1.clone(), base.clone()).await?;
    let claimed2 = client.claim(&session2).await?;
    let bad_speed_res = client
        .submit_move_to(
            &claimed2,
            RequestId {
                namespace_id: claimed2.namespace_id.clone(),
                sequence: U64(1),
            },
            "1".into(),
            move_to(1.0, 0.0, 99.0),
        )
        .await;
    let bad_speed_json = match bad_speed_res {
        Ok(sub) => json!({"ok": sub}),
        Err(e) => json!({"error": err_json(&e)}),
    };
    let unknown_task_err = client
        .get_task(&TaskHandle {
            robot_id: r1.clone(),
            task_id: TaskId::new("nonexistent-task")?,
            service_epoch: handle1.service_epoch.clone(),
        })
        .await
        .unwrap_err();
    let unknown_robot_err = client
        .describe(RobotId::new("nonexistent-robot")?)
        .await
        .unwrap_err();

    // 8. Release session & close
    let released = client.release_session(&claimed2).await?;
    let closed = client.close(Duration::from_secs(1)).await;

    // 9. Unauthorized client parity
    let unauth = make_client(make_transport(kind, endpoint, bad_token)?)?;
    let unauth_discover = unauth.discover().await?;
    let unauth_describe_err = unauth.describe(r1.clone()).await.unwrap_err();
    let unauth_closed = unauth.close(Duration::from_secs(1)).await;

    out.insert(
        "errors_and_close".into(),
        json!({
            "speed_limit_violation": bad_speed_json,
            "unknown_task": err_json(&unknown_task_err),
            "unknown_robot": err_json(&unknown_robot_err),
            "released": released,
            "closed": closed,
            "unauth_discover": unauth_discover,
            "unauth_describe": err_json(&unauth_describe_err),
            "unauth_closed": unauth_closed,
        }),
    );

    Ok(Value::Object(out))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let transport = arg(&args, "--transport").unwrap_or_else(|| "ws".into());
    let endpoint = arg(&args, "--endpoint").ok_or("--endpoint is required")?;
    let good_token = arg(&args, "--good-token").unwrap_or_else(|| "good".into());
    let bad_token = arg(&args, "--bad-token").unwrap_or_else(|| "other".into());

    let result = if let Some(interop_req) = arg(&args, "--interop-req") {
        let (ns, seq_s) = interop_req
            .split_once(':')
            .ok_or("--interop-req must be <namespace_id>:<sequence>")?;
        let seq: u64 = seq_s.parse()?;
        run_interop(&transport, &endpoint, &good_token, "r1", ns, seq).await?
    } else {
        run_suite(&transport, &endpoint, &good_token, &bad_token).await?
    };

    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}
