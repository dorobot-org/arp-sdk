use crate::{panic_error, values};
use futures_util::FutureExt;
use pyo3::{
    exceptions::{PyStopAsyncIteration, PyStopIteration},
    prelude::*,
};
use robot_client::{transport::EventStream, Client};
use robot_model::*;
use std::{
    future::Future,
    mem::ManuallyDrop,
    panic::AssertUnwindSafe,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{Mutex, Notify};

pub fn blocking<T: Send + 'static>(
    py: Python<'_>,
    c: &Client,
    f: impl Future<Output = Result<T, SdkError>> + Send + 'static,
) -> PyResult<T> {
    let io = c.runtime_handle();
    let guard = c.clone();
    let mut task = io.spawn(async move {
        match AssertUnwindSafe(f).catch_unwind().await {
            Ok(r) => r,
            Err(_) => Err(panic_error(&guard)),
        }
    });
    loop {
        let r = py.detach(|| {
            io.block_on(async { tokio::time::timeout(Duration::from_millis(20), &mut task).await })
        });
        if let Err(e) = py.check_signals() {
            task.abort();
            return Err(e);
        }
        match r {
            Err(_) => continue,
            Ok(Ok(r)) => return r.map_err(|e| values::error(py, e)),
            Ok(Err(_)) => return Err(values::error(py, panic_error(c))),
        }
    }
}
pub enum Target {
    Task(TaskHandle, Option<Cursor>),
    State(RobotId, Option<Cursor>),
}
impl Target {
    pub fn parse(
        py: Python<'_>,
        kind: &str,
        obj: &Bound<'_, PyAny>,
        cursor: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let decode = || -> Result<Self, SdkError> {
            let v = values::from_python(obj)?;
            let cursor = cursor
                .map(values::from_python)
                .transpose()?
                .unwrap_or(serde_json::Value::Null);
            let cursor =
                serde_json::from_value(cursor).map_err(|e| SdkError::invalid(e.to_string()))?;
            match kind {
                "task" => Ok(Self::Task(
                    serde_json::from_value(v).map_err(|e| SdkError::invalid(e.to_string()))?,
                    cursor,
                )),
                "state" => Ok(Self::State(
                    serde_json::from_value(v).map_err(|e| SdkError::invalid(e.to_string()))?,
                    cursor,
                )),
                _ => Err(SdkError::invalid("unknown subscription kind")),
            }
        };
        decode().map_err(|e| values::error(py, e))
    }
    pub async fn open(self, c: Client) -> Result<EventStream, SdkError> {
        match self {
            Self::Task(h, cursor) => c.watch_task(h, cursor).await,
            Self::State(r, cursor) => c.subscribe_state(r, cursor).await,
        }
    }
}
struct Inner {
    client: Client,
    rx: Mutex<EventStream>,
    closed: AtomicBool,
    notify: Notify,
}
impl Inner {
    async fn next(&self) -> Result<Option<WireEvent>, SdkError> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(None);
        }
        let notify = self.notify.notified();
        let mut rx = self.rx.lock().await;
        if self.closed.load(Ordering::Acquire) {
            rx.close();
            return Ok(None);
        }
        tokio::select! {biased;
            _=notify=>{rx.close();Ok(None)},
            value=rx.recv()=>value.transpose().map_err(|e|SdkError::new("TRANSPORT_ERROR","transport",e.detail)),
        }
    }
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_waiters();
        if let Ok(mut rx) = self.rx.try_lock() {
            rx.close();
        }
    }
}
#[pyclass(module = "arp_sdk._native")]
pub struct NativeSubscription {
    inner: ManuallyDrop<Arc<Inner>>,
    pid: u32,
}
impl NativeSubscription {
    pub fn new(client: Client, rx: EventStream) -> Self {
        Self {
            inner: ManuallyDrop::new(Arc::new(Inner {
                client: client.observation_handle(),
                rx: Mutex::new(rx),
                closed: AtomicBool::new(false),
                notify: Notify::new(),
            })),
            pid: std::process::id(),
        }
    }
    fn check(&self, py: Python<'_>) -> PyResult<()> {
        self.inner
            .client
            .check_process()
            .map_err(|e| values::error(py, e))
    }
}
impl Drop for NativeSubscription {
    fn drop(&mut self) {
        if self.pid == std::process::id() {
            self.inner.close();
            unsafe {
                ManuallyDrop::drop(&mut self.inner);
            }
        }
    }
}
#[pymethods]
impl NativeSubscription {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.check(py)?;
        let inner = Arc::clone(&self.inner);
        let value = blocking(py, &self.inner.client, async move { inner.next().await })?;
        match value {
            Some(v) => values::to_python(py, &serde_json::to_value(v).unwrap()),
            None => Err(PyStopIteration::new_err(())),
        }
    }
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.check(py)?;
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let result = inner.next().await;
            Python::attach(|py| match result.map_err(|e| values::error(py, e))? {
                Some(v) => values::to_python(py, &serde_json::to_value(v).unwrap()),
                None => Err(PyStopAsyncIteration::new_err(())),
            })
        })
    }
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.check(py)?;
        self.inner.close();
        Ok(())
    }
}
