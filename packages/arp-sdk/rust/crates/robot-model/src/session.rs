use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Session {
    pub session_id: SessionId,
    pub robot_id: RobotId,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub namespace_id: NamespaceId,
    pub heartbeat_interval_ns: U64,
    pub expires_at_ns: U64,
    pub boot_id: BootId,
    pub claimed: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionSnapshot {
    pub session: Session,
    pub released: bool,
    pub stop_handle: Option<StopHandle>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReleaseOutcome {
    pub session_id: SessionId,
    pub acknowledged: bool,
    pub stop_handle: Option<StopHandle>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CloseResult {
    pub local_closed: bool,
    pub release_outcomes: Vec<ReleaseOutcome>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub service_epoch: ServiceEpoch,
    pub event_seq: U64,
}
