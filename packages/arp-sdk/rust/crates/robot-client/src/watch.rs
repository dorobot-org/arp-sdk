use super::*;
use tokio::sync::mpsc;
#[derive(Clone)]
enum Target {
    Task(TaskHandle),
    State(RobotId),
}
impl Target {
    fn key(&self) -> String {
        match self {
            Self::Task(h) => format!("{}/tasks/{}", h.robot_id, h.task_id),
            Self::State(r) => format!("{r}/state"),
        }
    }
    fn matches(&self, event: &WireEvent) -> bool {
        match (self, event) {
            (_, WireEvent::Gap { .. }) => true,
            (Self::Task(h), WireEvent::Task(s)) => h == &s.handle,
            (Self::State(r), WireEvent::State(s)) => r == &s.robot_id,
            _ => false,
        }
    }
    async fn snapshot(&self, client: &Client) -> Result<WireEvent, SdkError> {
        match self {
            Self::Task(h) => client.get_task(h).await.map(WireEvent::Task),
            Self::State(r) => client.read_state(r.clone()).await.map(WireEvent::State),
        }
    }
}
fn failure(detail: impl Into<String>) -> TransportFailure {
    TransportFailure {
        delivery: Delivery::DefinitelyNotSent,
        detail: detail.into(),
    }
}
async fn send(
    client: &Client,
    tx: &mpsc::Sender<Result<WireEvent, TransportFailure>>,
    event: Result<WireEvent, TransportFailure>,
) -> bool {
    if client.ensure_usable().is_err() {
        return false;
    }
    tokio::select! {biased;
        _=client.inner.shutdown.notified()=>false,
        _=tx.closed()=>false,
        result=tx.send(event)=>result.is_ok(),
    }
}
impl Client {
    pub async fn watch_task(
        &self,
        handle: TaskHandle,
        cursor: Option<Cursor>,
    ) -> Result<EventStream, SdkError> {
        self.watch(Target::Task(handle), cursor).await
    }
    pub async fn subscribe_state(
        &self,
        robot_id: RobotId,
        cursor: Option<Cursor>,
    ) -> Result<EventStream, SdkError> {
        self.watch(Target::State(robot_id), cursor).await
    }
    async fn watch(&self, target: Target, cursor: Option<Cursor>) -> Result<EventStream, SdkError> {
        self.ensure_usable()?;
        let transport = self.inner.transport.clone();
        let key = target.key();
        let initial_cursor = cursor.clone();
        let timeout = self.inner.options.request_timeout;
        let mut input = self
            .inner
            .io
            .spawn(async move {
                tokio::time::timeout(timeout, transport.subscribe(key, initial_cursor)).await
            })
            .await
            .map_err(|_| protocol("subscription task failed"))?
            .map_err(|_| SdkError::new("TRANSPORT_TIMEOUT", "transport", "subscription deadline"))?
            .map_err(|_| SdkError::new("TRANSPORT_ERROR", "transport", "subscription failed"))?;
        let (tx, rx) = mpsc::channel(self.inner.options.event_capacity);
        let client = self.observation_handle();
        self.inner.io.spawn(async move {
            let mut last = cursor;
            loop {
                if client.ensure_usable().is_err() {
                    break;
                }
                let event = tokio::select! {biased;
                    _=tx.closed()=>break,
                    _=client.inner.shutdown.notified()=>break,
                    event=input.recv()=>{let Some(event)=event else{break;};event}
                };
                let event = match event {
                    Ok(event) => event,
                    Err(e) => {
                        let _ = send(&client, &tx, Err(e)).await;
                        break;
                    }
                };
                if !target.matches(&event) {
                    let _ =
                        send(&client, &tx, Err(failure("subscription identity mismatch"))).await;
                    break;
                }
                let mut gap = matches!(event, WireEvent::Gap { .. });
                if let WireEvent::Task(s) = &event {
                    if let Some(previous) = &last {
                        if previous.service_epoch == s.cursor.service_epoch
                            && s.cursor.event_seq <= previous.event_seq
                        {
                            continue;
                        }
                        gap = previous.service_epoch != s.cursor.service_epoch
                            || previous.event_seq.0.checked_add(1) != Some(s.cursor.event_seq.0);
                    }
                }
                if gap {
                    if !send(
                        &client,
                        &tx,
                        Ok(WireEvent::Gap {
                            cursor: last.clone(),
                        }),
                    )
                    .await
                    {
                        break;
                    }
                    let snapshot = match target.snapshot(&client).await {
                        Ok(snapshot) => snapshot,
                        Err(e) => {
                            let _ = send(&client, &tx, Err(failure(e.to_string()))).await;
                            break;
                        }
                    };
                    if let WireEvent::Task(s) = &snapshot {
                        if let Some(previous) = &last {
                            if previous.service_epoch == s.cursor.service_epoch
                                && s.cursor.event_seq < previous.event_seq
                            {
                                let _ = send(
                                    &client,
                                    &tx,
                                    Err(failure("authoritative snapshot regressed")),
                                )
                                .await;
                                break;
                            }
                        }
                        last = Some(s.cursor.clone());
                    }
                    if !send(&client, &tx, Ok(snapshot)).await {
                        break;
                    }
                } else {
                    if let WireEvent::Task(s) = &event {
                        last = Some(s.cursor.clone());
                    }
                    if !send(&client, &tx, Ok(event)).await {
                        break;
                    }
                }
            }
        });
        Ok(rx)
    }
}
