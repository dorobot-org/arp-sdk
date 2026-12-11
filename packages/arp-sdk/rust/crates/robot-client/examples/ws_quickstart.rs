//! Runnable Rust SDK quickstart against a live WebSocket gateway endpoint.
//!
//! Mirrors `packages/arp-sdk/examples/execution_inspect.py` plus session claim,
//! async task submission/query/cancel, stop confirmation, and error handling.
//!
//! Usage (read-only inspection):
//!   SDK_ENDPOINT=ws://127.0.0.1:9000/execution/v1 SDK_TOKEN=... \
//!     cargo run --manifest-path packages/arp-sdk/rust/Cargo.toml \
//!       -p robot-client --features ws --example ws_quickstart
//!
//! Usage (with motion demo — ONLY against a simulator or safe test rig):
//!   SDK_ENDPOINT=ws://127.0.0.1:9000/execution/v1 SDK_TOKEN=... SDK_RUN_MOTION=1 \
//!     cargo run --manifest-path packages/arp-sdk/rust/Cargo.toml \
//!       -p robot-client --features ws --example ws_quickstart

use robot_client::{transports::WsTransport, Client, ClientOptions};
use robot_model::*;
use std::{env, sync::Arc, time::Duration};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = env::var("SDK_ENDPOINT")
        .map_err(|_| "SDK_ENDPOINT env var is required (e.g. ws://127.0.0.1:9000/execution/v1)")?;
    let token = env::var("SDK_TOKEN").map_err(|_| "SDK_TOKEN env var is required")?;
    let run_motion = env::var("SDK_RUN_MOTION").unwrap_or_default() == "1";

    let transport = Arc::new(
        WsTransport::new(endpoint, token)
            .map_err(|e| SdkError::new("TRANSPORT_ERROR", "transport", e.detail))?,
    );
    let client = Client::with_handle(
        transport,
        tokio::runtime::Handle::current(),
        ClientOptions::default(),
    )?;

    // 1. Discover robots and read initial state
    let definitions = client.discover().await?;
    println!("Discovered {} robot(s)", definitions.len());
    for def in &definitions {
        println!("{}", serde_json::to_string_pretty(def)?);
        let state = client.read_state(def.robot_id.clone()).await?;
        println!("{}", serde_json::to_string_pretty(&state)?);
    }

    // 2. Optional motion lifecycle demo (open -> claim -> submit -> get -> cancel -> wait_stopped)
    if run_motion {
        if let Some(first) = definitions.first() {
            let robot_id = first.robot_id.clone();
            let resource = Resource::new("base")?;
            let opened = client.open_session(robot_id.clone(), resource).await?;
            let claimed = client.claim(&opened).await?;

            let motion = MoveTo {
                frame: "map".into(),
                x: 1.0,
                y: 0.0,
                yaw: None,
                mode: ObservationMode::StaticTarget,
                observation: None,
                limits: Limits {
                    linear_speed_m_s: 0.2,
                    angular_speed_rad_s: 0.3,
                },
                budget_ns: U64(5_000_000_000),
                valid_until: None,
            };
            let req_id = RequestId {
                namespace_id: claimed.namespace_id.clone(),
                sequence: U64(1),
            };
            match client
                .submit_move_to(&claimed, req_id, first.definition_version.clone(), motion)
                .await
            {
                Ok(Submission::Accepted(handle)) => {
                    let snap = client.get_task(&handle).await?;
                    println!("Submitted task={} phase={:?}", handle.task_id, snap.phase);
                    let _ = client
                        .request_cancel(&handle, CancelRequestId::new("quickstart-cancel")?)
                        .await?;
                    let outcome = client
                        .wait_stopped(StopTarget::Task(handle), Duration::from_secs(5))
                        .await?;
                    println!("Stop outcome: {:?}", outcome);
                }
                Ok(other) => println!("Submission outcome: {:?}", other),
                Err(err) => {
                    eprintln!(
                        "SDK error: code={} category={} retry={:?} detail={}",
                        err.code, err.category, err.retry_advice, err.detail
                    );
                }
            }
            let _ = client.release_session(&claimed).await;
        }
    }

    let closed = client.close(Duration::from_secs(2)).await;
    println!("Client closed={}", closed.local_closed);
    Ok(())
}
