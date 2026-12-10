use super::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::Semaphore;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{client::IntoClientRequest, protocol::WebSocketConfig, Message},
};

#[derive(Clone)]
pub struct WsTransport {
    url: String,
    token: String,
    slots: Arc<Semaphore>,
    closed: watch::Sender<bool>,
}
impl WsTransport {
    pub fn new(url: String, token: String) -> Result<Self, TransportFailure> {
        let request = url
            .clone()
            .into_client_request()
            .map_err(|_| unsent("invalid WebSocket URL"))?;
        if !matches!(request.uri().scheme_str(), Some("ws" | "wss"))
            || request.uri().path() != "/execution/v1"
            || token.is_empty()
            || token.len() > 8192
        {
            return Err(unsent("invalid execution endpoint or credential"));
        }
        Ok(Self {
            url,
            token,
            slots: Arc::new(Semaphore::new(8)),
            closed: watch::channel(false).0,
        })
    }
}
#[async_trait]
impl Transport for WsTransport {
    async fn request(
        &self,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<Vec<u8>, TransportFailure> {
        route(&bytes)?;
        if *self.closed.borrow() {
            return Err(unsent("transport closed"));
        }
        let mut closed = self.closed.subscribe();
        let permit = tokio::select! {biased;_=closed.changed()=>return Err(unsent("transport closed")),p=tokio::time::timeout_at(deadline,self.slots.acquire())=>p.map_err(|_|unsent("request capacity deadline"))?.map_err(|_|unsent("transport closed"))?};
        let mut request = self
            .url
            .clone()
            .into_client_request()
            .map_err(|_| unsent("invalid URL"))?;
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", self.token)
                .parse()
                .map_err(|_| unsent("invalid credential"))?,
        );
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        let (mut socket, _) = tokio::select! {biased;_=closed.changed()=>return Err(unsent("transport closed")),result=tokio::time::timeout_at(deadline,connect_async_with_config(request,Some(config),false))=>result.map_err(|_|unsent("connect deadline"))?.map_err(|_|unsent("WebSocket connect failed"))?};
        // From the first send attempt onward, all failures are uncertain.
        let io = async {
            socket
                .send(Message::Binary(bytes.into()))
                .await
                .map_err(|_| uncertain("WebSocket write failed"))?;
            loop {
                match socket.next().await {
                    Some(Ok(Message::Text(text))) => return Ok(text.as_bytes().to_vec()),
                    Some(Ok(Message::Binary(raw))) => return Ok(raw.to_vec()),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    _ => return Err(uncertain("WebSocket reply lost")),
                }
            }
        };
        let result = tokio::select! {biased;_=closed.changed()=>Err(uncertain("transport closed after send")),result=tokio::time::timeout_at(deadline,io)=>result.map_err(|_|uncertain("WebSocket reply deadline"))?};
        drop(permit);
        result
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
        Ok(())
    }
}
