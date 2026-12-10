//! Non-authoritative task client. Only the gateway decides execution state.
mod session;
mod task;
#[cfg(feature = "testing")]
pub mod testing;
pub mod transport;
#[cfg(any(feature = "ws", feature = "zenoh"))]
pub mod transports;
mod watch;

use robot_model::*;
use serde::de::DeserializeOwned;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio::{
    runtime::{Handle, Runtime},
    sync::Notify,
    time::Instant,
};
use transport::*;

#[derive(Clone, Debug)]
pub struct ClientOptions {
    pub request_timeout: Duration,
    pub poll_interval: Duration,
    pub event_capacity: usize,
}
impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            event_capacity: 64,
        }
    }
}
struct RuntimeOwner(Option<Runtime>);
impl Drop for RuntimeOwner {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}
pub(crate) struct OwnedSession {
    session: Session,
    heartbeat: tokio::task::AbortHandle,
}
pub(crate) struct Inner {
    transport: Arc<dyn Transport>,
    io: Handle,
    options: ClientOptions,
    pid: u32,
    closed: AtomicBool,
    poisoned: AtomicBool,
    serial: AtomicU64,
    sessions: Mutex<HashMap<SessionId, OwnedSession>>,
    shutdown: Notify,
    close_result: Mutex<Option<CloseResult>>,
    _runtime: Option<RuntimeOwner>,
}
impl Drop for Inner {
    fn drop(&mut self) {
        for (_, s) in self
            .sessions
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            s.heartbeat.abort();
        }
    }
}
// Public client handles own liveness. Internal observers may keep the runtime
// alive, but never the session heartbeat authority.
struct ControlOwner(Weak<Inner>);
impl Drop for ControlOwner {
    fn drop(&mut self) {
        if let Some(inner) = self.0.upgrade() {
            if inner.pid != std::process::id() {
                return;
            }
            inner.closed.store(true, Ordering::Release);
            for session in inner
                .sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .values()
            {
                session.heartbeat.abort();
            }
            inner.shutdown.notify_waiters();
        }
    }
}
#[derive(Clone)]
pub struct Client {
    pub(crate) inner: Arc<Inner>,
    _owner: Option<Arc<ControlOwner>>,
}
impl Client {
    pub fn new(transport: Arc<dyn Transport>, options: ClientOptions) -> Result<Self, SdkError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| SdkError::new("INTERNAL_ERROR", "runtime", e.to_string()))?;
        let io = runtime.handle().clone();
        Self::build(transport, io, options, Some(RuntimeOwner(Some(runtime))))
    }
    /// Explicit runtime injection, primarily for embedders and deterministic tests.
    pub fn with_handle(
        transport: Arc<dyn Transport>,
        io: Handle,
        options: ClientOptions,
    ) -> Result<Self, SdkError> {
        Self::build(transport, io, options, None)
    }
    fn build(
        transport: Arc<dyn Transport>,
        io: Handle,
        options: ClientOptions,
        runtime: Option<RuntimeOwner>,
    ) -> Result<Self, SdkError> {
        if options.request_timeout.is_zero()
            || options.poll_interval.is_zero()
            || options.event_capacity == 0
        {
            return Err(SdkError::invalid(
                "timeouts and event capacity must be positive",
            ));
        }
        let inner = Arc::new(Inner {
            transport,
            io,
            options,
            pid: std::process::id(),
            closed: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
            serial: AtomicU64::new(1),
            sessions: Mutex::new(HashMap::new()),
            shutdown: Notify::new(),
            close_result: Mutex::new(None),
            _runtime: runtime,
        });
        Ok(Self {
            _owner: Some(Arc::new(ControlOwner(Arc::downgrade(&inner)))),
            inner,
        })
    }
    /// Observation-only internal handle: retaining it cannot renew control after
    /// the last application Client is dropped. All operations still check closed.
    pub fn observation_handle(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _owner: None,
        }
    }
    pub fn creator_pid(&self) -> u32 {
        self.inner.pid
    }
    pub fn runtime_handle(&self) -> Handle {
        self.inner.io.clone()
    }
    pub fn check_process(&self) -> Result<(), SdkError> {
        if self.inner.pid != std::process::id() {
            Err(SdkError::new(
                "FORKED_CLIENT",
                "lifecycle",
                "inherited client cannot be used after fork",
            ))
        } else {
            Ok(())
        }
    }
    pub fn ensure_usable(&self) -> Result<(), SdkError> {
        self.check_process()?;
        if self.inner.poisoned.load(Ordering::Acquire) {
            return Err(SdkError::new(
                "INTERNAL_ERROR",
                "runtime",
                "client is poisoned",
            ));
        }
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(SdkError::new(
                "CLIENT_CLOSED",
                "lifecycle",
                "client is closed",
            ));
        }
        Ok(())
    }
    pub fn poison(&self) {
        if self.check_process().is_err() {
            return;
        }
        self.inner.poisoned.store(true, Ordering::Release);
        self.inner.closed.store(true, Ordering::Release);
        for s in self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
        {
            s.heartbeat.abort();
        }
        self.inner.shutdown.notify_waiters();
    }
    pub(crate) async fn rpc<T: DeserializeOwned>(
        &self,
        robot_id: Option<RobotId>,
        operation: Operation,
    ) -> Result<T, SdkError> {
        self.rpc_inner(robot_id, operation, false).await
    }
    pub(crate) async fn rpc_inner<T: DeserializeOwned>(
        &self,
        robot_id: Option<RobotId>,
        operation: Operation,
        closing: bool,
    ) -> Result<T, SdkError> {
        self.check_process()?;
        if !closing {
            self.ensure_usable()?;
        }
        let serial = self.inner.serial.fetch_add(1, Ordering::Relaxed);
        let call_id = CallId::new(format!("c{serial}"))?;
        let request = Request {
            schema: SchemaVersion::V1,
            call_id: call_id.clone(),
            robot_id,
            operation,
        };
        let bytes = encode_request(&request)?;
        let transport = self.inner.transport.clone();
        let deadline = Instant::now() + self.inner.options.request_timeout;
        let operation = self.inner.io.spawn(async move {
            tokio::time::timeout_at(deadline, transport.request(bytes, deadline))
                .await
                .unwrap_or_else(|_| {
                    Err(TransportFailure {
                        delivery: Delivery::MayHaveBeenSent,
                        detail: "request deadline elapsed".into(),
                    })
                })
        });
        let raw = match operation.await {
            Ok(Ok(raw)) => raw,
            Ok(Err(e)) => {
                return Err(match e.delivery {
                    Delivery::DefinitelyNotSent => {
                        SdkError::new("TRANSPORT_NOT_SENT", "transport", e.detail)
                    }
                    Delivery::MayHaveBeenSent => SdkError::unknown(e.detail, None),
                })
            }
            Err(e) => {
                self.poison();
                let mut error = SdkError::unknown("I/O task failed", None);
                error.code = "INTERNAL_ERROR".into();
                error.retry_advice = RetryAdvice::Never;
                error.detail = if e.is_panic() {
                    "I/O task panicked".into()
                } else {
                    "I/O task cancelled".into()
                };
                return Err(error);
            }
        };
        let reply: Reply =
            decode_strict(&raw).map_err(|_| SdkError::unknown("malformed response", None))?;
        if reply.call_id != call_id {
            return Err(SdkError::unknown("response correlation mismatch", None));
        }
        let request_id = match &request.operation {
            Operation::SubmitMoveTo { request_id, .. }
            | Operation::LookupSubmission { request_id } => {
                format!("{}:{}", request_id.namespace_id, request_id.sequence.0)
            }
            _ => String::new(),
        };
        let task_id = match &reply.outcome {
            Response::Ok { value } => value
                .pointer("/value/task_id")
                .or_else(|| value.pointer("/handle/task_id"))
                .and_then(|v| v.as_str())
                .and_then(|s| TaskId::new(s).ok())
                .map(|s| s.to_string())
                .unwrap_or_default(),
            Response::Error { error } => error
                .task_id
                .as_ref()
                .map(|s| s.to_string())
                .unwrap_or_default(),
        };
        tracing::info!(target: "robot_client::execution", event_kind = "rpc_complete",
            robot_id = request.robot_id.as_ref().map(|s| s.as_str()).unwrap_or(""),
            request_id = request_id.as_str(), task_id = task_id.as_str(), call_id = call_id.as_str());
        match reply.outcome {
            Response::Error { error } => Err(error),
            Response::Ok { value } => serde_json::from_value(value)
                .map_err(|_| SdkError::unknown("invalid response payload", None)),
        }
    }
    pub async fn discover(&self) -> Result<Vec<DeviceDefinition>, SdkError> {
        let definitions: Vec<DeviceDefinition> = self.rpc(None, Operation::Discover {}).await?;
        for d in &definitions {
            d.validate()?;
        }
        Ok(definitions)
    }
    pub async fn describe(&self, robot_id: RobotId) -> Result<DeviceDefinition, SdkError> {
        let d: DeviceDefinition = self
            .rpc(Some(robot_id.clone()), Operation::Describe {})
            .await?;
        d.validate()?;
        if d.robot_id != robot_id {
            return Err(protocol("wrong robot definition"));
        }
        Ok(d)
    }
    pub async fn read_state(&self, robot_id: RobotId) -> Result<RobotState, SdkError> {
        let s: RobotState = self
            .rpc(Some(robot_id.clone()), Operation::ReadState {})
            .await?;
        if s.robot_id != robot_id {
            return Err(protocol("wrong robot state"));
        }
        Ok(s)
    }
    pub async fn rearm(
        &self,
        robot_id: RobotId,
        resource: Resource,
        expected_epoch: ControlEpoch,
        reason: String,
    ) -> Result<ControlEpoch, SdkError> {
        self.rpc(
            Some(robot_id),
            Operation::Rearm {
                resource,
                expected_epoch,
                reason,
            },
        )
        .await
    }
}
pub(crate) fn protocol(detail: &str) -> SdkError {
    SdkError::new("PROTOCOL_ERROR", "protocol", detail)
}
pub(crate) fn wait_timeout() -> SdkError {
    SdkError::new(
        "WAIT_TIMEOUT",
        "local_wait",
        "local wait elapsed; no remote cancellation sent",
    )
}
