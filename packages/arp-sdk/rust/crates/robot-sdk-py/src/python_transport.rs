//! Explicit migration/test bridge. Callbacks must honor the supplied timeout/stop.
//! Never called while holding a client lock; never selected implicitly.
use crate::values;
use async_trait::async_trait;
use pyo3::{
    prelude::*,
    types::{PyDict, PyIterator},
};
use robot_client::transport::*;
use robot_model::{Cursor, WireEvent};
use std::sync::Arc;
use tokio::{
    sync::{mpsc, Semaphore},
    time::Instant,
};

pub struct Bridge {
    endpoint: Py<PyAny>,
    slots: Arc<Semaphore>,
}
fn failure(e: impl std::fmt::Display) -> TransportFailure {
    TransportFailure {
        delivery: Delivery::MayHaveBeenSent,
        detail: e.to_string(),
    }
}
#[pyclass(module = "arp_sdk._native")]
pub struct PythonTransport {
    pub inner: Arc<Bridge>,
    pid: u32,
}
#[pymethods]
impl PythonTransport {
    #[new]
    fn new(endpoint: Py<PyAny>) -> Self {
        Self {
            inner: Arc::new(Bridge {
                endpoint,
                slots: Arc::new(Semaphore::new(8)),
            }),
            pid: std::process::id(),
        }
    }
}
impl PythonTransport {
    pub fn checked(&self) -> Result<Arc<Bridge>, robot_model::SdkError> {
        if self.pid != std::process::id() {
            return Err(robot_model::SdkError::new(
                "FORKED_CLIENT",
                "lifecycle",
                "inherited Python transport",
            ));
        }
        Ok(self.inner.clone())
    }
}
#[async_trait]
impl Transport for Bridge {
    async fn request(
        &self,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<Vec<u8>, TransportFailure> {
        let permit = tokio::time::timeout_at(deadline, self.slots.clone().acquire_owned())
            .await
            .map_err(|_| TransportFailure {
                delivery: Delivery::DefinitelyNotSent,
                detail: "callback capacity deadline".into(),
            })?
            .map_err(failure)?;
        let endpoint = Python::attach(|py| self.endpoint.clone_ref(py));
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            Python::attach(|py| -> PyResult<Vec<u8>> {
                let envelope: serde_json::Value =
                    robot_model::decode_strict(&bytes).map_err(|e| values::error(py, e))?;
                let kwargs = PyDict::new(py);
                kwargs.set_item(
                    "timeout_s",
                    deadline
                        .saturating_duration_since(Instant::now())
                        .as_secs_f64(),
                )?;
                let obj = values::wire_to_python(py, &envelope)?;
                let result = endpoint.call_method(py, "send", (obj,), Some(&kwargs))?;
                let value =
                    values::wire_from_python(result.bind(py)).map_err(|e| values::error(py, e))?;
                robot_model::encode(&value).map_err(|e| values::error(py, e))
            })
            .map_err(failure)
        })
        .await
        .map_err(failure)?
    }
    async fn subscribe(
        &self,
        key: String,
        _cursor: Option<Cursor>,
    ) -> Result<EventStream, TransportFailure> {
        let endpoint = Python::attach(|py| self.endpoint.clone_ref(py));
        let stop = Python::attach(|py| {
            py.import("threading")?
                .getattr("Event")?
                .call0()
                .map(Bound::unbind)
        })
        .map_err(failure)?;
        let stop_worker = Python::attach(|py| stop.clone_ref(py));
        let (tx, rx) = mpsc::channel(16);
        let monitor = tx.clone();
        let monitor_task = tokio::spawn(async move {
            monitor.closed().await;
            Python::attach(|py| {
                let _ = stop.call_method0(py, "set");
            });
        });
        tokio::task::spawn_blocking(move || {
            let run = || -> Result<(), TransportFailure> {
                let iterator = Python::attach(|py| -> PyResult<Py<PyIterator>> {
                    let kwargs = PyDict::new(py);
                    kwargs.set_item("timeout_s", 0.1)?;
                    kwargs.set_item("stop", stop_worker.bind(py))?;
                    endpoint
                        .call_method(py, "subscribe", (key,), Some(&kwargs))?
                        .bind(py)
                        .try_iter()
                        .map(Bound::unbind)
                })
                .map_err(failure)?;
                while !tx.is_closed() {
                    let next =
                        Python::attach(|py| -> Result<Option<WireEvent>, TransportFailure> {
                            let item = iterator
                                .bind(py)
                                .clone()
                                .next()
                                .transpose()
                                .map_err(failure)?;
                            item.map(|item| {
                                let value = values::wire_from_python(&item).map_err(failure)?;
                                serde_json::from_value(value).map_err(failure)
                            })
                            .transpose()
                        })?;
                    match next {
                        Some(e) => {
                            if tx.blocking_send(Ok(e)).is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }
                Ok(())
            };
            if let Err(e) = run() {
                let _ = tx.blocking_send(Err(e));
            }
            // The monitor owns a sender too. End it when the Python iterator
            // finishes, otherwise it keeps its own receiver alive forever.
            monitor_task.abort();
        });
        Ok(rx)
    }
    async fn close(&self) -> Result<(), TransportFailure> {
        let endpoint = Python::attach(|py| self.endpoint.clone_ref(py));
        tokio::task::spawn_blocking(move || {
            Python::attach(|py| {
                endpoint
                    .call_method0(py, "close")
                    .map(|_| ())
                    .map_err(failure)
            })
        })
        .await
        .map_err(failure)?
    }
}
