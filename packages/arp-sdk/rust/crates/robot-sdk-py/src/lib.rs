mod calls;
mod logging;
use tracing::instrument::WithSubscriber;
mod network;
mod python_transport;
mod streams;
mod testing;
mod values;
use calls::Call;
use futures_util::FutureExt;
use pyo3::{prelude::*, types::PyBytes};
use robot_client::{Client, ClientOptions};
use robot_model::{MoveTo, SdkError, SubmissionState};
use serde_json::Value;
use std::{mem::ManuallyDrop, panic::AssertUnwindSafe, time::Duration};

#[pyclass(module = "arp_sdk._native")]
struct NativeClient {
    client: ManuallyDrop<Client>,
    pid: u32,
}
impl Drop for NativeClient {
    fn drop(&mut self) {
        if self.pid == std::process::id() {
            // Never touch inherited runtimes/locks in the fork child.
            unsafe {
                ManuallyDrop::drop(&mut self.client);
            }
        }
    }
}
fn panic_error(c: &Client) -> SdkError {
    c.poison();
    let mut e = SdkError::new(
        "INTERNAL_ERROR",
        "runtime",
        "caught SDK panic; client poisoned",
    );
    e.submission = SubmissionState::Unknown;
    e
}
async fn execute(c: Client, call: Call) -> Result<Value, SdkError> {
    match AssertUnwindSafe(call.run(c.clone()))
        .catch_unwind()
        .with_subscriber(logging::dispatch())
        .await
    {
        Ok(r) => r,
        Err(_) => Err(panic_error(&c)),
    }
}
fn parse_call(method: String, args: &Bound<'_, PyAny>) -> Result<Call, SdkError> {
    let args = values::from_python(args)?;
    serde_json::from_value(serde_json::json!({"method":method,"args":args}))
        .map_err(|e| SdkError::invalid(e.to_string()))
}
#[pymethods]
impl NativeClient {
    #[new]
    #[pyo3(signature=(transport, request_timeout_s=5.0, poll_interval_s=0.02))]
    fn new(
        py: Python<'_>,
        transport: &Bound<'_, PyAny>,
        request_timeout_s: f64,
        poll_interval_s: f64,
    ) -> PyResult<Self> {
        let transport: std::sync::Arc<dyn robot_client::transport::Transport> = if let Ok(t) =
            transport.extract::<PyRef<'_, testing::ScriptedTransport>>()
        {
            t.check(py)?;
            t.inner.clone()
        } else if let Ok(t) = transport.extract::<PyRef<'_, network::WsTransport>>() {
            t.checked().map_err(|e| values::error(py, e))?
        } else if let Ok(t) = transport.extract::<PyRef<'_, network::ZenohTransport>>() {
            t.checked().map_err(|e| values::error(py, e))?
        } else if let Ok(t) = transport.extract::<PyRef<'_, python_transport::PythonTransport>>() {
            t.checked().map_err(|e| values::error(py, e))?
        } else {
            return Err(values::error(
                py,
                SdkError::invalid("expected a native transport or explicit PythonTransport bridge"),
            ));
        };
        let result = Client::new(
            transport,
            ClientOptions {
                request_timeout: calls::duration(request_timeout_s)
                    .map_err(|e| values::error(py, e))?,
                poll_interval: calls::duration(poll_interval_s)
                    .map_err(|e| values::error(py, e))?,
                ..Default::default()
            },
        )
        .map_err(|e| values::error(py, e))?;
        Ok(Self {
            client: ManuallyDrop::new(result),
            pid: std::process::id(),
        })
    }
    fn call(&self, py: Python<'_>, method: String, args: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.client
            .check_process()
            .map_err(|e| values::error(py, e))?;
        let call = parse_call(method, args).map_err(|e| values::error(py, e))?;
        let c = (*self.client).clone();
        let io = c.runtime_handle();
        let mut task = io.spawn(execute(c.clone(), call));
        loop {
            let result = py.detach(|| {
                io.block_on(async {
                    tokio::time::timeout(Duration::from_millis(20), &mut task).await
                })
            });
            if let Err(e) = py.check_signals() {
                task.abort();
                return Err(e);
            }
            match result {
                Err(_) => continue,
                Ok(Ok(result)) => {
                    return values::to_python(py, &result.map_err(|e| values::error(py, e))?)
                }
                Ok(Err(_)) => return Err(values::error(py, panic_error(&c))),
            }
        }
    }
    fn call_async<'py>(
        &self,
        py: Python<'py>,
        method: String,
        args: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.client
            .check_process()
            .map_err(|e| values::error(py, e))?;
        let call = parse_call(method, args).map_err(|e| values::error(py, e))?;
        let c = (*self.client).clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let r = execute(c, call).await;
            Python::attach(|py| values::to_python(py, &r.map_err(|e| values::error(py, e))?))
        })
    }
    #[pyo3(signature=(kind, target, cursor=None))]
    fn subscribe(
        &self,
        py: Python<'_>,
        kind: &str,
        target: &Bound<'_, PyAny>,
        cursor: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<streams::NativeSubscription> {
        self.client
            .check_process()
            .map_err(|e| values::error(py, e))?;
        let target = streams::Target::parse(py, kind, target, cursor)?;
        let c = (*self.client).clone();
        let stream = streams::blocking(py, &c, target.open(c.clone()))?;
        Ok(streams::NativeSubscription::new(c, stream))
    }
    #[pyo3(signature=(kind, target, cursor=None))]
    fn subscribe_async<'py>(
        &self,
        py: Python<'py>,
        kind: &str,
        target: &Bound<'py, PyAny>,
        cursor: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.client
            .check_process()
            .map_err(|e| values::error(py, e))?;
        let target = streams::Target::parse(py, kind, target, cursor)?;
        let c = (*self.client).clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let stream = target.open(c.clone()).await;
            Python::attach(|py| {
                Py::new(
                    py,
                    streams::NativeSubscription::new(c, stream.map_err(|e| values::error(py, e))?),
                )
            })
        })
    }
}
#[pyfunction]
fn validate_request(py: Python<'_>, raw: &str) -> PyResult<Py<PyAny>> {
    let r = robot_model::validate_request(raw.as_bytes()).map_err(|e| values::error(py, e))?;
    values::to_python(py, &serde_json::to_value(r).unwrap())
}
/// robot-exec/2 requests (`/execution/v2`); the v1 `validate_request` stays for robot-exec/1.
#[pyfunction]
fn validate_request_v2(py: Python<'_>, raw: &str) -> PyResult<Py<PyAny>> {
    let r = robot_model::v2::validate_request_v2(raw.as_bytes()).map_err(|e| values::error(py, e))?;
    values::to_python(py, &serde_json::to_value(r).unwrap())
}
#[pyfunction]
fn semantic_bytes<'py>(
    py: Python<'py>,
    motion: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyBytes>> {
    let value = values::from_python(motion).map_err(|e| values::error(py, e))?;
    let motion: MoveTo = serde_json::from_value(value)
        .map_err(|e| values::error(py, SdkError::invalid(e.to_string())))?;
    let result = robot_model::semantic_bytes(&motion).map_err(|e| values::error(py, e))?;
    Ok(PyBytes::new(py, &result))
}
#[pyfunction]
fn validate_model(py: Python<'_>, kind: &str, value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
    let value = values::from_python(value).map_err(|e| values::error(py, e))?;
    let value = robot_model::validate_value(kind, value).map_err(|e| values::error(py, e))?;
    values::to_python(py, &value)
}
#[pyfunction]
fn encode_model<'py>(
    py: Python<'py>,
    kind: &str,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyBytes>> {
    let value = values::from_python(value).map_err(|e| values::error(py, e))?;
    let value = robot_model::validate_value(kind, value).map_err(|e| values::error(py, e))?;
    Ok(PyBytes::new(
        py,
        &robot_model::encode(&value).map_err(|e| values::error(py, e))?,
    ))
}
#[pyfunction]
fn decode_model(py: Python<'_>, kind: &str, raw: &str) -> PyResult<Py<PyAny>> {
    let value = robot_model::decode_strict(raw.as_bytes()).map_err(|e| values::error(py, e))?;
    let value = robot_model::validate_value(kind, value).map_err(|e| values::error(py, e))?;
    values::to_python(py, &value)
}
#[pyfunction]
fn semantic_submission<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyBytes>> {
    let value = values::from_python(value).map_err(|e| values::error(py, e))?;
    let value: robot_model::SubmissionSemantics = serde_json::from_value(value)
        .map_err(|e| values::error(py, SdkError::invalid(e.to_string())))?;
    Ok(PyBytes::new(
        py,
        &robot_model::submission_bytes(&value).map_err(|e| values::error(py, e))?,
    ))
}
#[pyfunction]
fn contract_schemas() -> String {
    robot_model::contract_schemas().to_string()
}
/// The robot-exec/2 schemas (`contracts/execution-v2/schema.json`); `contract_schemas` stays robot-exec/1.
#[pyfunction]
fn contract_schemas_v2() -> String {
    robot_model::v2::contract_schemas_v2().to_string()
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeClient>()?;
    m.add_class::<network::WsTransport>()?;
    m.add_class::<network::ZenohTransport>()?;
    m.add_class::<testing::ScriptedTransport>()?;
    m.add_class::<python_transport::PythonTransport>()?;
    m.add_class::<streams::NativeSubscription>()?;
    m.add_function(wrap_pyfunction!(validate_request, m)?)?;
    m.add_function(wrap_pyfunction!(validate_request_v2, m)?)?;
    m.add_function(wrap_pyfunction!(contract_schemas, m)?)?;
    m.add_function(wrap_pyfunction!(contract_schemas_v2, m)?)?;
    m.add_function(wrap_pyfunction!(semantic_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(validate_model, m)?)?;
    m.add_function(wrap_pyfunction!(semantic_submission, m)?)?;
    m.add_function(wrap_pyfunction!(encode_model, m)?)?;
    m.add_function(wrap_pyfunction!(decode_model, m)?)?;
    m.add("core_version", env!("CARGO_PKG_VERSION"))?;
    m.add("schema_version", "robot-exec/1")?;
    m.add("schema_versions", ("robot-exec/1", "robot-exec/2"))?;
    Ok(())
}
