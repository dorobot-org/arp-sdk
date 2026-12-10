use super::*;
use async_trait::async_trait;
use tokio::sync::{Mutex, Semaphore};

#[derive(Clone)]
pub struct ZenohTransport {
    endpoint: String,
    token: String,
    session: Arc<Mutex<Option<::zenoh::Session>>>,
    slots: Arc<Semaphore>,
    closed: watch::Sender<bool>,
}
impl ZenohTransport {
    pub fn new(endpoint: String, token: String) -> Result<Self, TransportFailure> {
        if !endpoint.starts_with("tcp/")
            || endpoint.len() > 4096
            || token.is_empty()
            || token.len() > 8192
        {
            return Err(unsent("explicit TCP endpoint and credential required"));
        }
        Ok(Self {
            endpoint,
            token,
            session: Arc::new(Mutex::new(None)),
            slots: Arc::new(Semaphore::new(8)),
            closed: watch::channel(false).0,
        })
    }
    async fn session(&self) -> Result<::zenoh::Session, TransportFailure> {
        let mut slot = self.session.lock().await;
        if *self.closed.borrow() {
            return Err(unsent("transport closed"));
        }
        if slot.is_none() {
            let mut config = ::zenoh::Config::default();
            for (key, value) in [
                ("mode", "\"client\"".into()),
                (
                    "connect/endpoints",
                    serde_json::to_string(&vec![&self.endpoint]).unwrap(),
                ),
                ("scouting/multicast/enabled", "false".into()),
            ] {
                config
                    .insert_json5(key, &value)
                    .map_err(|_| unsent("invalid Zenoh config"))?;
            }
            *slot = Some(
                ::zenoh::open(config)
                    .await
                    .map_err(|_| unsent("Zenoh connect failed"))?,
            );
        }
        Ok(slot.as_ref().unwrap().clone())
    }
}
#[async_trait]
impl Transport for ZenohTransport {
    async fn request(
        &self,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<Vec<u8>, TransportFailure> {
        let (robot, events) = route(&bytes)?;
        if *self.closed.borrow() {
            return Err(unsent("transport closed"));
        }
        let mut closed = self.closed.subscribe();
        let setup = async {
            let permit = self
                .slots
                .acquire()
                .await
                .map_err(|_| unsent("transport closed"))?;
            Ok::<_, TransportFailure>((permit, self.session().await?))
        };
        let (_permit, session) = tokio::select! {biased;_=closed.changed()=>return Err(unsent("transport closed")),result=tokio::time::timeout_at(deadline,setup)=>result.map_err(|_|unsent("connect deadline"))??};
        let key = format!(
            "robot-exec/v1/{robot}/{}",
            if events { "events" } else { "rpc" }
        );
        let io = async {
            let replies = session
                .get(key.clone())
                .payload(bytes)
                .attachment(self.token.clone())
                .timeout(deadline.saturating_duration_since(Instant::now()))
                .await
                .map_err(|_| uncertain("Zenoh query failed"))?;
            let reply = replies
                .recv_async()
                .await
                .map_err(|_| uncertain("Zenoh reply lost"))?;
            let sample = reply
                .result()
                .map_err(|_| uncertain("Zenoh request refused"))?;
            if sample.key_expr().as_str() != key {
                return Err(uncertain("Zenoh reply route mismatch"));
            }
            let payload = sample.payload().to_bytes();
            if payload.len() > MAX_MESSAGE_BYTES {
                return Err(uncertain("reply exceeds wire bound"));
            }
            Ok(payload.to_vec())
        };
        tokio::select! {biased;_=closed.changed()=>Err(uncertain("transport closed after send")),result=tokio::time::timeout_at(deadline,io)=>result.map_err(|_|uncertain("Zenoh reply deadline"))?}
    }
    async fn subscribe(
        &self,
        key: String,
        cursor: Option<Cursor>,
    ) -> Result<EventStream, TransportFailure> {
        poll_stream(Arc::new(self.clone()), key, cursor, self.closed.subscribe()).await
    }
    async fn close(&self) -> Result<(), TransportFailure> {
        self.closed.send_replace(true);
        self.slots.close();
        if let Some(session) = self.session.lock().await.take() {
            session
                .close()
                .await
                .map_err(|_| uncertain("Zenoh close failed"))?;
        }
        Ok(())
    }
}
