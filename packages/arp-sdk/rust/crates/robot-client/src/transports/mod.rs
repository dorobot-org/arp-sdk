//! Bounded network I/O. No write retries or execution state live here.
#[cfg(feature = "ws")]
mod ws;
#[cfg(feature = "ws")]
pub use ws::WsTransport;
#[cfg(feature = "zenoh")]
mod zenoh;
use crate::transport::*;
use robot_model::*;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
#[cfg(feature = "zenoh")]
pub use zenoh::ZenohTransport;
fn failure(delivery: Delivery, detail: &str) -> TransportFailure {
    TransportFailure {
        delivery,
        detail: detail.into(),
    }
}
fn unsent(detail: &str) -> TransportFailure {
    failure(Delivery::DefinitelyNotSent, detail)
}
fn uncertain(detail: &str) -> TransportFailure {
    failure(Delivery::MayHaveBeenSent, detail)
}
fn route(bytes: &[u8]) -> Result<(String, bool), TransportFailure> {
    let r = validate_request(bytes).map_err(|_| unsent("invalid execution request"))?;
    let events = matches!(
        r.operation,
        Operation::WatchTask { .. } | Operation::SubscribeState { .. }
    );
    let robot = r
        .robot_id
        .map(|id| id.to_string())
        .unwrap_or_else(|| "_discovery".into());
    if robot == "_discovery" && !matches!(r.operation, Operation::Discover { .. }) {
        return Err(unsent("reserved discovery route"));
    }
    Ok((robot, events))
}
async fn poll_stream(
    t: Arc<dyn Transport>,
    key: String,
    mut cursor: Option<Cursor>,
    mut closed: watch::Receiver<bool>,
) -> Result<EventStream, TransportFailure> {
    let parts: Vec<_> = key.split('/').collect();
    let robot = RobotId::new(*parts.first().ok_or_else(|| unsent("invalid stream key"))?)
        .map_err(|_| unsent("invalid robot"))?;
    let task = match parts.as_slice() {
        [_, "state"] => None,
        [_, "tasks", id] => Some(TaskId::new(*id).map_err(|_| unsent("invalid task"))?),
        _ => return Err(unsent("invalid stream key")),
    };
    if *closed.borrow() {
        return Err(unsent("transport closed"));
    }
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        let mut serial = 0u64;
        loop {
            if *closed.borrow() || tx.is_closed() {
                break;
            }
            serial += 1;
            let operation = match &task {
                Some(task_id) => Operation::WatchTask {
                    task_id: task_id.clone(),
                    cursor: cursor.clone(),
                },
                None => Operation::SubscribeState {
                    cursor: cursor.clone(),
                },
            };
            let request = Request {
                schema: SchemaVersion::V1,
                call_id: CallId::new(format!("observe-{serial}")).unwrap(),
                robot_id: Some(robot.clone()),
                operation,
            };
            let bytes = match encode_request(&request) {
                Ok(b) => b,
                Err(_) => break,
            };
            let response = tokio::select! {biased;
                _=closed.changed()=>break,
                _=tx.closed()=>break,
                reply=t.request(bytes,Instant::now()+Duration::from_secs(5))=>reply,
            };
            let events: Result<Vec<WireEvent>, TransportFailure> = (|| {
                let reply: Reply =
                    decode_strict(&response?).map_err(|_| unsent("invalid observation reply"))?;
                if reply.call_id != request.call_id {
                    return Err(unsent("observation correlation mismatch"));
                }
                match reply.outcome {
                    Response::Ok { value } => serde_json::from_value(value)
                        .map_err(|_| unsent("invalid observation events")),
                    Response::Error { .. } => Err(unsent("observation refused")),
                }
            })();
            let items = match events {
                Ok(events) => events.into_iter().map(Ok).collect::<Vec<_>>(),
                Err(e) => vec![Err(e)],
            };
            let mut failed = false;
            for event in items {
                if let Ok(WireEvent::Task(s)) = &event {
                    cursor = Some(s.cursor.clone());
                }
                failed = event.is_err();
                tokio::select! {biased;_ = closed.changed()=>return,_=tx.closed()=>return,result=tx.send(event)=>if result.is_err(){return;}}
                if failed {
                    break;
                }
            }
            if failed {
                break;
            }
            tokio::select! {biased;_=closed.changed()=>break,_=tx.closed()=>break,_=tokio::time::sleep(Duration::from_millis(20))=>{}}
        }
    });
    Ok(rx)
}
