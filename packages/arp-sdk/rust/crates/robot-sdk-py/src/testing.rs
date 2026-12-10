use crate::values;
use pyo3::prelude::*;
use robot_client::{
    testing::{Action, ScriptedTransport as Core},
    transport::Delivery,
};
use robot_model::{SdkError, WireEvent};
use std::sync::Arc;
#[pyclass(module = "arp_sdk._native")]
#[derive(Default)]
pub struct ScriptedTransport {
    pub inner: Arc<Core>,
    pid: u32,
}
impl ScriptedTransport {
    pub fn check(&self, py: Python<'_>) -> PyResult<()> {
        if self.pid != std::process::id() {
            return Err(values::error(
                py,
                SdkError::new("FORKED_CLIENT", "lifecycle", "inherited test transport"),
            ));
        }
        Ok(())
    }
}
#[pymethods]
impl ScriptedTransport {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(Core::default()),
            pid: std::process::id(),
        }
    }
    fn reply(&self, py: Python<'_>, op: &str, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.check(py)?;
        self.inner.push(
            op,
            Action::Reply(values::from_python(value).map_err(|e| values::error(py, e))?),
        );
        Ok(())
    }
    fn count(&self, py: Python<'_>, op: &str) -> PyResult<usize> {
        self.check(py)?;
        Ok(self.inner.count(op))
    }
    fn hang(&self, py: Python<'_>, op: &str) -> PyResult<()> {
        self.check(py)?;
        self.inner.push(op, Action::Hang);
        Ok(())
    }
    #[cfg(feature = "test-hooks")]
    fn panic(&self, py: Python<'_>, op: &str) -> PyResult<()> {
        self.check(py)?;
        self.inner.push(op, Action::Panic);
        Ok(())
    }
    fn fail(&self, py: Python<'_>, op: &str, delivery: &str) -> PyResult<()> {
        self.check(py)?;
        let delivery = match delivery {
            "not_sent" => Delivery::DefinitelyNotSent,
            "unknown" => Delivery::MayHaveBeenSent,
            _ => {
                return Err(values::error(
                    py,
                    SdkError::invalid("delivery must be not_sent or unknown"),
                ))
            }
        };
        self.inner.push(op, Action::Fail(delivery));
        Ok(())
    }
    fn requests(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.check(py)?;
        values::to_python(py, &serde_json::to_value(self.inner.requests()).unwrap())
    }
    fn event(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.check(py)?;
        let e: WireEvent =
            serde_json::from_value(values::from_python(value).map_err(|e| values::error(py, e))?)
                .map_err(|e| values::error(py, SdkError::invalid(e.to_string())))?;
        self.inner.event(e);
        Ok(())
    }
}
