//! Shared execution contract. This is an internal binding, not AIEP wire format.
mod device;
mod error;
mod ids;
mod session;
mod task;
mod values;
mod wire;
/// robot-exec/2: multi-component robots. robot-exec/1 above stays frozen.
pub mod v2;

pub use device::*;
pub use error::*;
pub use ids::*;
pub use session::*;
pub use task::*;
pub use values::*;
pub use wire::*;

pub trait Validate {
    fn validate(&self) -> Result<(), SdkError>;
}

pub(crate) fn nonempty(value: &str, field: &str) -> Result<(), SdkError> {
    if value.trim().is_empty() || value.len() > 4096 {
        Err(SdkError::invalid(format!("invalid {field}")))
    } else {
        Ok(())
    }
}

pub(crate) fn finite(value: f64, field: &str) -> Result<(), SdkError> {
    if value.is_finite() {
        Ok(())
    } else {
        Err(SdkError::invalid(format!("non-finite {field}")))
    }
}
