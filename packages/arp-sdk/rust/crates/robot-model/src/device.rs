use crate::{finite, nonempty, RobotId, SdkError, Validate, U64};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub linear_speed_m_s: f64,
    pub angular_speed_rad_s: f64,
}
impl Validate for Limits {
    fn validate(&self) -> Result<(), SdkError> {
        for (name, v) in [
            ("linear_speed_m_s", self.linear_speed_m_s),
            ("angular_speed_rad_s", self.angular_speed_rad_s),
        ] {
            finite(v, name)?;
            if v < 0.0 {
                return Err(SdkError::invalid("negative limit"));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceTime {
    pub value_ns: U64,
    pub clock_domain: String,
    pub uncertainty_ns: U64,
}
impl Validate for SourceTime {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.clock_domain, "clock_domain")
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ObservationRef {
    pub source_id: String,
    pub sample_id: String,
    pub source_timestamp: SourceTime,
    pub max_age_ns: U64,
}
impl Validate for ObservationRef {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.source_id, "source_id")?;
        nonempty(&self.sample_id, "sample_id")?;
        self.source_timestamp.validate()?;
        if self.max_age_ns.0 == 0 {
            return Err(SdkError::invalid("max_age_ns must be positive"));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ObservationMode {
    StaticTarget,
    ObservationBound,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Value,
    pub result_schema: serde_json::Value,
    pub observation_policy: ObservationMode,
    pub required_permissions: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeviceDefinition {
    pub robot_id: RobotId,
    pub definition_version: String,
    pub backend_versions: BTreeMap<String, String>,
    pub operations: Vec<OperationDefinition>,
    pub frames: Vec<String>,
    pub units: BTreeMap<String, String>,
    pub static_limits: Limits,
}
impl Validate for DeviceDefinition {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.definition_version, "definition_version")?;
        if self.frames.is_empty() {
            return Err(SdkError::invalid("frames required"));
        }
        for frame in &self.frames {
            nonempty(frame, "frame")?;
        }
        if self.units.get("position").map(String::as_str) != Some("m")
            || self.units.get("angle").map(String::as_str) != Some("rad")
        {
            return Err(SdkError::invalid("navigation units must be m and rad"));
        }
        for op in &self.operations {
            nonempty(&op.name, "operation.name")?;
            nonempty(&op.description, "operation.description")?;
            if op.required_permissions.is_empty() {
                return Err(SdkError::invalid("explicit operation permission required"));
            }
            for permission in &op.required_permissions {
                nonempty(permission, "permission")?;
            }
        }
        self.static_limits.validate()
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Availability {
    pub online: bool,
    pub fault: Option<String>,
    pub occupied: bool,
    pub observed_at: SourceTime,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RobotState {
    pub robot_id: RobotId,
    pub frame: String,
    pub x: f64,
    pub y: f64,
    pub yaw: f64,
    pub source_timestamp: SourceTime,
    pub source_id: String,
    pub valid: bool,
    pub availability: Availability,
}

impl Validate for RobotState {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.frame, "frame")?;
        nonempty(&self.source_id, "source_id")?;
        finite(self.x, "x")?;
        finite(self.y, "y")?;
        finite(self.yaw, "yaw")?;
        self.source_timestamp.validate()?;
        self.availability.observed_at.validate()
    }
}
