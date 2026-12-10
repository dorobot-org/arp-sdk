//! Explicit test transport; no default production client uses it.
use crate::transport::*;
use async_trait::async_trait;
use robot_model::*;
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};
use tokio::{sync::mpsc, time::Instant};

pub enum Action {
    Reply(Value),
    Fail(Delivery),
    Hang,
    Panic,
}
#[derive(Default)]
pub struct ScriptedTransport {
    actions: Mutex<HashMap<String, VecDeque<Action>>>,
    requests: Mutex<Vec<Request>>,
    events: Mutex<VecDeque<WireEvent>>,
    pub closed: std::sync::atomic::AtomicBool,
}
impl ScriptedTransport {
    pub fn push(&self, op: &str, action: Action) {
        self.actions
            .lock()
            .unwrap()
            .entry(op.into())
            .or_default()
            .push_back(action);
    }
    pub fn reply(&self, op: &str, v: impl serde::Serialize) {
        self.push(op, Action::Reply(serde_json::to_value(v).unwrap()));
    }
    pub fn count(&self, op: &str) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| op_name(r) == op)
            .count()
    }
    pub fn event(&self, e: WireEvent) {
        self.events.lock().unwrap().push_back(e);
    }
    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}
fn op_name(r: &Request) -> String {
    serde_json::to_value(&r.operation).unwrap()["op"]
        .as_str()
        .unwrap()
        .into()
}
#[async_trait]
impl Transport for ScriptedTransport {
    async fn request(&self, bytes: Vec<u8>, _: Instant) -> Result<Vec<u8>, TransportFailure> {
        let r = validate_request(&bytes).unwrap();
        let op = op_name(&r);
        self.requests.lock().unwrap().push(r.clone());
        let action = self
            .actions
            .lock()
            .unwrap()
            .get_mut(&op)
            .and_then(VecDeque::pop_front);
        match action {
            Some(Action::Reply(value)) => Ok(encode(&Reply {
                schema: SchemaVersion::V1,
                call_id: r.call_id,
                outcome: Response::Ok { value },
            })
            .unwrap()),
            Some(Action::Fail(delivery)) => Err(TransportFailure {
                delivery,
                detail: "injected connection loss".into(),
            }),
            Some(Action::Hang) => std::future::pending().await,
            Some(Action::Panic) => panic!("test transport panic"),
            None => Err(TransportFailure {
                delivery: Delivery::DefinitelyNotSent,
                detail: format!("no scripted reply for {op}"),
            }),
        }
    }
    async fn subscribe(
        &self,
        _: String,
        _: Option<Cursor>,
    ) -> Result<EventStream, TransportFailure> {
        let (tx, rx) = mpsc::channel(16);
        for e in self.events.lock().unwrap().drain(..) {
            tx.try_send(Ok(e)).unwrap();
        }
        Ok(rx)
    }
    async fn close(&self) -> Result<(), TransportFailure> {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}
