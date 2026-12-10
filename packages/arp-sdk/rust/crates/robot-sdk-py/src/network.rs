//! Thin PID-guarded holders; network I/O stays on the Rust client runtime.
use pyo3::prelude::*;
use robot_client::{transport::Transport, transports};
use robot_model::SdkError;
use std::{mem::ManuallyDrop, sync::Arc};
macro_rules! network_transport {
    ($name:ident) => {
        #[pyclass(module = "arp_sdk._native")]
        pub struct $name {
            inner: ManuallyDrop<Arc<transports::$name>>,
            pid: u32,
        }
        impl Drop for $name {
            fn drop(&mut self) {
                if self.pid == std::process::id() {
                    unsafe { ManuallyDrop::drop(&mut self.inner) }
                }
            }
        }
        impl $name {
            pub fn checked(&self) -> Result<Arc<dyn Transport>, SdkError> {
                if self.pid != std::process::id() {
                    return Err(SdkError::new(
                        "FORKED_CLIENT",
                        "lifecycle",
                        "create transport after fork",
                    ));
                }
                Ok(Arc::clone(&self.inner) as Arc<dyn Transport>)
            }
        }
        #[pymethods]
        impl $name {
            #[new]
            fn new(py: Python<'_>, endpoint: String, token: String) -> PyResult<Self> {
                let inner = transports::$name::new(endpoint, token).map_err(|_| {
                    crate::values::error(
                        py,
                        SdkError::invalid("invalid transport endpoint or credential"),
                    )
                })?;
                Ok(Self {
                    inner: ManuallyDrop::new(Arc::new(inner)),
                    pid: std::process::id(),
                })
            }
        }
    };
}
network_transport!(WsTransport);
network_transport!(ZenohTransport);
