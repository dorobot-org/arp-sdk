use robot_client::{testing::ScriptedTransport, Client, ClientOptions};
use robot_model::*;
use serde_json::json;
use std::{sync::Arc, time::Duration};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let transport = Arc::new(ScriptedTransport::default());
    let session: Session = serde_json::from_value(
        json!({"session_id":"s1","robot_id":"sim-base","resource":"base","control_epoch":"1","namespace_id":"ns1","heartbeat_interval_ns":"1000000000","expires_at_ns":"3000000000","boot_id":"fake-boot","claimed":false}),
    )?;
    let mut claimed = session.clone();
    claimed.claimed = true;
    let handle = TaskHandle {
        robot_id: session.robot_id.clone(),
        task_id: TaskId::new("t1")?,
        service_epoch: ServiceEpoch::new("fake-service")?,
    };
    let motion: MoveTo = serde_json::from_value(
        json!({"frame":"map","x":1.0,"y":2.0,"yaw":null,"mode":"static_target","observation":null,"limits":{"linear_speed_m_s":0.2,"angular_speed_rad_s":0.3},"budget_ns":"1000000000","valid_until":null}),
    )?;
    let snapshot = TaskSnapshot {
        result: None,
        handle: handle.clone(),
        phase: TaskPhase::Cancelled,
        stop_status: StopStatus::Confirmed,
        control_epoch: U64(1),
        backend_goal_id: BackendGoalId::new("g1")?,
        cursor: Cursor {
            service_epoch: handle.service_epoch.clone(),
            event_seq: U64(3),
        },
        error: None,
        evidence: Some(Evidence::Stopped(StopEvidence {
            robot_id: session.robot_id.clone(),
            resource: session.resource.clone(),
            control_epoch: U64(1),
            source_id: "fake-base-feedback".into(),
            sampled_at: SourceTime {
                value_ns: U64(100),
                clock_domain: "fake-monotonic".into(),
                uncertainty_ns: U64(0),
            },
            confirmed_at: SourceTime {
                value_ns: U64(200),
                clock_domain: "fake-monotonic".into(),
                uncertainty_ns: U64(0),
            },
            linear_speed_m_s: 0.0,
            angular_speed_rad_s: 0.0,
        })),
    };
    transport.reply("open_session", &session);
    transport.reply("claim", &claimed);
    transport.reply("submit_move_to", Submission::Accepted(handle.clone()));
    transport.reply("request_cancel", &snapshot);
    transport.reply("get_task", &snapshot);
    transport.reply(
        "release_session",
        SessionSnapshot {
            session: claimed,
            released: true,
            stop_handle: None,
        },
    );
    let client = Client::new(transport, ClientOptions::default())?;
    client.runtime_handle().block_on(async {
        let opened = client
            .open_session(session.robot_id, session.resource)
            .await?;
        let owned = client.claim(&opened).await?;
        let submitted = client
            .submit_move_to(
                &owned,
                RequestId {
                    namespace_id: owned.namespace_id.clone(),
                    sequence: U64(1),
                },
                "1".into(),
                motion,
            )
            .await?;
        assert!(matches!(submitted, Submission::Accepted(_)));
        client
            .request_cancel(&handle, CancelRequestId::new("cancel1")?)
            .await?;
        let stopped = client
            .wait_stopped(StopTarget::Task(handle), Duration::from_secs(1))
            .await?;
        assert!(matches!(stopped, StopOutcome::Confirmed(_)));
        let closed = client.close(Duration::from_secs(1)).await;
        assert!(closed.release_outcomes.iter().all(|r| r.acknowledged));
        println!("backend=fake submit -> cancel -> confirmed (simulated feedback only)");
        Ok::<(), SdkError>(())
    })?;
    Ok(())
}
