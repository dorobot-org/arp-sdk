use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MoveTo {
    pub frame: String,
    pub x: f64,
    pub y: f64,
    pub yaw: Option<f64>,
    pub mode: ObservationMode,
    pub observation: Option<ObservationRef>,
    pub limits: Limits,
    pub budget_ns: U64,
    pub valid_until: Option<SourceTime>,
}
impl Validate for MoveTo {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.frame, "frame")?;
        finite(self.x, "x")?;
        finite(self.y, "y")?;
        if let Some(yaw) = self.yaw {
            finite(yaw, "yaw")?;
        }
        self.limits.validate()?;
        if self.budget_ns.0 == 0 {
            return Err(SdkError::invalid("budget must be positive"));
        }
        if self.mode == ObservationMode::ObservationBound && self.observation.is_none() {
            return Err(SdkError::invalid("observation required"));
        }
        if let Some(o) = &self.observation {
            o.validate()?;
        }
        if let Some(t) = &self.valid_until {
            t.validate()?;
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    Accepted,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}
impl TaskPhase {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::TimedOut
        )
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StopStatus {
    NotExecuted,
    Unknown,
    Stopping,
    Confirmed,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskHandle {
    pub robot_id: RobotId,
    pub task_id: TaskId,
    pub service_epoch: ServiceEpoch,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StopHandle {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub stop_request_id: StopRequestId,
    pub control_epoch: ControlEpoch,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    content = "handle",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum StopTarget {
    Task(TaskHandle),
    Stop(StopHandle),
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StopEvidence {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub source_id: String,
    pub sampled_at: SourceTime,
    pub confirmed_at: SourceTime,
    pub linear_speed_m_s: f64,
    pub angular_speed_rad_s: f64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NotExecutedEvidence {
    pub task_id: TaskId,
    pub control_epoch: ControlEpoch,
    pub dispatch_fenced: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    content = "evidence",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Evidence {
    NotExecuted(NotExecutedEvidence),
    Stopped(StopEvidence),
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    content = "evidence",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum StopOutcome {
    NotExecuted(NotExecutedEvidence),
    Confirmed(StopEvidence),
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NavigationGoal {
    pub frame: String,
    pub x: f64,
    pub y: f64,
    pub yaw: Option<f64>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FinalPose {
    pub frame: String,
    pub x: f64,
    pub y: f64,
    pub yaw: f64,
    pub source_id: String,
    pub source_timestamp: SourceTime,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArrivalTolerance {
    pub position_m: f64,
    pub yaw_rad: f64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NavigationResult {
    pub goal: NavigationGoal,
    pub final_pose: FinalPose,
    pub tolerance: ArrivalTolerance,
    pub completed_at: SourceTime,
    pub basis: String,
}
impl Validate for NavigationResult {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.goal.frame, "result frame")?;
        nonempty(&self.final_pose.source_id, "result source")?;
        nonempty(&self.basis, "result basis")?;
        self.final_pose.source_timestamp.validate()?;
        self.completed_at.validate()?;
        for v in [
            self.goal.x,
            self.goal.y,
            self.final_pose.x,
            self.final_pose.y,
            self.final_pose.yaw,
            self.tolerance.position_m,
            self.tolerance.yaw_rad,
        ] {
            finite(v, "arrival result")?;
        }
        if let Some(yaw) = self.goal.yaw {
            finite(yaw, "goal yaw")?;
        }
        if self.goal.frame != self.final_pose.frame
            || self.tolerance.position_m < 0.0
            || self.tolerance.yaw_rad < 0.0
        {
            return Err(SdkError::invalid("invalid result frame or tolerance"));
        }
        // Scale before squaring to avoid overflow/underflow. Avoid libc hypot:
        // on aarch64/glibc 2.35 it introduces a symbol newer than our wheel ABI.
        let dx = (self.goal.x - self.final_pose.x).abs();
        let dy = (self.goal.y - self.final_pose.y).abs();
        let scale = dx.max(dy);
        if scale > self.tolerance.position_m
            || (scale > 0.0 && {
                let x = dx / scale;
                let y = dy / scale;
                scale * (x * x + y * y).sqrt() > self.tolerance.position_m
            })
        {
            return Err(SdkError::invalid(
                "final position is outside arrival tolerance",
            ));
        }
        if let Some(yaw) = self.goal.yaw {
            let delta = yaw - self.final_pose.yaw;
            finite(delta, "arrival yaw difference")?;
            let error = delta.sin().atan2(delta.cos()).abs();
            if error > self.tolerance.yaw_rad {
                return Err(SdkError::invalid("final yaw is outside arrival tolerance"));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskSnapshot {
    #[serde(default)]
    pub result: Option<NavigationResult>,
    pub handle: TaskHandle,
    pub phase: TaskPhase,
    pub stop_status: StopStatus,
    pub control_epoch: ControlEpoch,
    pub backend_goal_id: BackendGoalId,
    pub cursor: Cursor,
    pub evidence: Option<Evidence>,
    pub error: Option<SdkError>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StopSnapshot {
    pub handle: StopHandle,
    pub stop_status: StopStatus,
    pub evidence: Option<StopEvidence>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Submission {
    Accepted(TaskHandle),
    Rejected(SdkError),
    Unknown(RequestId),
}
pub type SubmissionLookup = Submission;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DispatchRecord {
    pub task: TaskHandle,
    pub request_id: RequestId,
    pub backend_goal_id: BackendGoalId,
    pub backend_instance: BackendInstance,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub boot_id: BootId,
    pub motion: MoveTo,
    pub hard_deadline_ns: U64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LeaseRenewal {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub task_id: TaskId,
    pub backend_goal_id: BackendGoalId,
    pub backend_instance: BackendInstance,
    pub control_epoch: ControlEpoch,
    pub sequence: U64,
    pub boot_id: BootId,
    pub hard_deadline_ns: U64,
    pub valid_until_ns: U64,
    pub limits: Limits,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum BackendReceipt {
    Accepted(BackendGoalId),
    Rejected(SdkError),
    Unknown(BackendGoalId),
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BackendSnapshot {
    #[serde(default)]
    pub result: Option<NavigationResult>,
    pub backend_goal_id: BackendGoalId,
    pub backend_instance: BackendInstance,
    pub control_epoch: ControlEpoch,
    pub phase: Option<TaskPhase>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FenceReceipt {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub backend_instance: BackendInstance,
    pub revoked: bool,
}

/// Validated input to durable acceptance; the store allocates task/goal IDs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DispatchIntent {
    pub backend_instance: BackendInstance,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub boot_id: BootId,
    pub motion: MoveTo,
    pub hard_deadline_ns: U64,
}
impl Validate for DispatchIntent {
    fn validate(&self) -> Result<(), SdkError> {
        self.motion.validate()
    }
}
impl Validate for DispatchRecord {
    fn validate(&self) -> Result<(), SdkError> {
        self.motion.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Revoke {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub backend_instance: BackendInstance,
    pub reason: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RearmReceipt {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
}
impl Validate for LeaseRenewal {
    fn validate(&self) -> Result<(), SdkError> {
        self.limits.validate()?;
        if self.valid_until_ns > self.hard_deadline_ns {
            return Err(SdkError::invalid("lease cannot exceed hard deadline"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskFenceReceipt {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub backend_goal_id: BackendGoalId,
    pub backend_instance: BackendInstance,
    pub control_epoch: ControlEpoch,
    pub retired: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmissionSemantics {
    pub resource: Resource,
    pub definition_version: String,
    pub motion: MoveTo,
}
pub fn submission_bytes(value: &SubmissionSemantics) -> Result<Vec<u8>, SdkError> {
    nonempty(&value.definition_version, "definition_version")?;
    let motion: serde_json::Value = decode_strict(&semantic_bytes(&value.motion)?)?;
    encode(
        &serde_json::json!({"operation":"move_to","resource":value.resource,
        "definition_version":value.definition_version,"motion":motion}),
    )
}

impl Validate for TaskSnapshot {
    fn validate(&self) -> Result<(), SdkError> {
        if let Some(result) = &self.result {
            result.validate()?;
        }
        Ok(())
    }
}
impl Validate for BackendSnapshot {
    fn validate(&self) -> Result<(), SdkError> {
        if let Some(result) = &self.result {
            result.validate()?;
        }
        Ok(())
    }
}
