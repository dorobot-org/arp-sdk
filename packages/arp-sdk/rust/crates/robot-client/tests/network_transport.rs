#![cfg(all(feature = "ws", feature = "zenoh"))]
use robot_client::{
    transport::Transport,
    transports::{WsTransport, ZenohTransport},
    Client, ClientOptions,
};
use robot_model::*;
use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

struct Fixture {
    child: Child,
    ws: String,
    zenoh: String,
    directory: std::path::PathBuf,
}
impl Fixture {
    fn start() -> Self {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(5)
            .unwrap();
        let python = std::env::var("SDK_GATEWAY_PYTHON").unwrap_or("python3.11".into());
        let directory = std::env::temp_dir().join(format!(
            "sdk-rust-network-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let mut child = Command::new(python)
            .env("SDK_FIXTURE_DIRECTORY", &directory)
            .arg(root.join("services/robot-gateway/tests/execution/rpc_fixture.py"))
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("gateway Python 3.11 fixture required");
        let stdout = child.stdout.take().unwrap();
        // Own the child before any fallible readiness wait, so panic/timeout
        // still reaps it and removes the externally owned temporary store.
        let mut fixture = Self {
            child,
            ws: String::new(),
            zenoh: String::new(),
            directory,
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout).read_line(&mut line).map(|_| line);
            let _ = tx.send(result);
        });
        let line = rx
            .recv_timeout(Duration::from_secs(15))
            .expect("fixture readiness deadline")
            .expect("fixture stdout");
        reader.join().unwrap();
        let v: serde_json::Value =
            serde_json::from_str(&line).expect("fixture must report ready endpoints");
        fixture.ws = v["ws"].as_str().unwrap().into();
        fixture.zenoh = v["zenoh"].as_str().unwrap().into();
        fixture
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}
fn client(t: Arc<dyn Transport>) -> Client {
    Client::with_handle(
        t,
        tokio::runtime::Handle::current(),
        ClientOptions {
            request_timeout: Duration::from_secs(3),
            ..Default::default()
        },
    )
    .unwrap()
}
fn motion() -> MoveTo {
    MoveTo {
        frame: "map".into(),
        x: 1.0,
        y: 2.0,
        yaw: None,
        mode: ObservationMode::StaticTarget,
        observation: None,
        limits: Limits {
            linear_speed_m_s: 0.2,
            angular_speed_rad_s: 0.3,
        },
        budget_ns: U64(1_000_000_000),
        valid_until: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_and_zenoh_same_submission_outcome() {
    let fixture = Fixture::start();
    let ws = client(Arc::new(
        WsTransport::new(fixture.ws.clone(), "good".into()).unwrap(),
    ));
    let zenoh = client(Arc::new(
        ZenohTransport::new(fixture.zenoh.clone(), "good".into()).unwrap(),
    ));
    let robot = RobotId::new("r1").unwrap();
    assert_eq!(
        ws.discover().await.unwrap(),
        zenoh.discover().await.unwrap()
    );
    let session = ws
        .open_session(robot.clone(), Resource::new("base").unwrap())
        .await
        .unwrap();
    let session = ws.claim(&session).await.unwrap();
    let rid = RequestId {
        namespace_id: session.namespace_id.clone(),
        sequence: U64(1),
    };
    let outcome = ws
        .submit_move_to(&session, rid.clone(), "1".into(), motion())
        .await
        .unwrap();
    assert!(matches!(outcome, Submission::Accepted(_)));
    assert_eq!(
        outcome,
        zenoh
            .lookup_submission(robot.clone(), rid.clone())
            .await
            .unwrap()
    );
    assert_eq!(
        outcome,
        zenoh
            .submit_move_to(&session, rid, "1".into(), motion())
            .await
            .unwrap()
    );
    let handle = match outcome {
        Submission::Accepted(h) => h,
        _ => unreachable!(),
    };
    let mut stream = zenoh
        .watch_task(
            handle.clone(),
            Some(Cursor {
                service_epoch: ServiceEpoch::new("obsolete").unwrap(),
                event_seq: U64(0),
            }),
        )
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), stream.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        WireEvent::Gap { .. }
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), stream.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        WireEvent::Task(_)
    ));
    drop(stream);
    ws.close(Duration::from_secs(1)).await;
    zenoh.close(Duration::from_secs(1)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthorized_network_read_is_rejected() {
    let fixture = Fixture::start();
    for t in [
        Arc::new(WsTransport::new(fixture.ws.clone(), "other".into()).unwrap())
            as Arc<dyn Transport>,
        Arc::new(ZenohTransport::new(fixture.zenoh.clone(), "other".into()).unwrap()),
    ] {
        let c = client(t);
        assert!(c.discover().await.unwrap().is_empty());
        assert_eq!(
            c.describe(RobotId::new("r1").unwrap())
                .await
                .unwrap_err()
                .code,
            "PERMISSION_DENIED"
        );
        c.close(Duration::from_secs(1)).await;
    }
}
