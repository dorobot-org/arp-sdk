use async_trait::async_trait;
use robot_model::{Cursor, WireEvent};
use tokio::{sync::mpsc, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    DefinitelyNotSent,
    MayHaveBeenSent,
}
#[derive(Clone, Debug)]
pub struct TransportFailure {
    pub delivery: Delivery,
    pub detail: String,
}
pub type EventStream = mpsc::Receiver<Result<WireEvent, TransportFailure>>;
#[async_trait]
pub trait Transport: Send + Sync + 'static {
    async fn request(&self, bytes: Vec<u8>, deadline: Instant)
        -> Result<Vec<u8>, TransportFailure>;
    async fn subscribe(
        &self,
        key: String,
        cursor: Option<Cursor>,
    ) -> Result<EventStream, TransportFailure>;
    async fn close(&self) -> Result<(), TransportFailure>;
}
