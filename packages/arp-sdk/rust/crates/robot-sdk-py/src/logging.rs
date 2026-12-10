//! A per-future tracing bridge. Never replaces an embedding application's
//! global subscriber, installs Python handlers, or logs arbitrary payloads.
use pyo3::{prelude::*, types::PyDict};
use std::{collections::BTreeMap, sync::OnceLock};
use tracing::{
    field::{Field, Visit},
    Event, Subscriber,
};
use tracing_subscriber::{layer::Context, prelude::*, Layer};

struct PythonLog;
#[derive(Default)]
struct Fields(BTreeMap<&'static str, String>);
impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "event_kind" | "robot_id" | "request_id" | "task_id" | "call_id" => {
                self.0.insert(field.name(), value.to_owned());
            }
            _ => {}
        }
    }
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}
impl<S: Subscriber> Layer<S> for PythonLog {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() != "robot_client::execution" {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        // Finalizing Python must not panic or prevent a runtime from shutting down.
        Python::try_attach(|py| -> PyResult<()> {
            let logger = py
                .import("logging")?
                .call_method1("getLogger", ("arp_sdk.native",))?;
            if !logger.call_method1("isEnabledFor", (20,))?.is_truthy()? {
                return Ok(());
            }
            let extra = PyDict::new(py);
            for (key, value) in fields.0 {
                extra.set_item(key, value)?;
            }
            let kwargs = PyDict::new(py);
            kwargs.set_item("extra", extra)?;
            logger.call_method("info", ("SDK execution RPC completed",), Some(&kwargs))?;
            Ok(())
        }); // Logging handler exceptions never alter a robot operation's result.
    }
}
pub fn dispatch() -> tracing::Dispatch {
    static DISPATCH: OnceLock<tracing::Dispatch> = OnceLock::new();
    DISPATCH
        .get_or_init(|| tracing::Dispatch::new(tracing_subscriber::registry().with(PythonLog)))
        .clone()
}
