//! robot-exec/2 (design 2026-12-06 §2): a robot made of components (base, arm, gripper).
//!
//! robot-exec/1 is frozen: no v1 type, schema or vector changes here. A v2 definition carries the v1 fields, so a
//! v1 client still gets the base view (`DeviceDefinitionV2::v1_view`, `RobotStateV2::v1_view`).
use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The resources a v2 robot can offer, in listing and lock order (spec §3.2: base < arm < gripper).
pub const RESOURCE_ORDER: [&str; 3] = ["base", "arm", "gripper"];
/// A unit quaternion may differ from norm 1 by this much (JSON round-off), never more.
pub const QUATERNION_NORM_TOLERANCE: f64 = 1e-3;

/// The rank of a resource in `RESOURCE_ORDER`, or `None` for a name v2 does not define.
pub fn resource_rank(resource: &str) -> Option<usize> {
    RESOURCE_ORDER.iter().position(|r| *r == resource)
}

fn invalid(detail: impl Into<String>) -> SdkError {
    SdkError::invalid(detail)
}
fn non_negative(value: f64, field: &str) -> Result<(), SdkError> {
    finite(value, field)?;
    if value < 0.0 {
        return Err(invalid(format!("negative {field}")));
    }
    Ok(())
}
fn positive(value: f64, field: &str) -> Result<(), SdkError> {
    finite(value, field)?;
    if value <= 0.0 {
        return Err(invalid(format!("{field} must be positive")));
    }
    Ok(())
}
fn unit_interval(value: f64, field: &str) -> Result<(), SdkError> {
    finite(value, field)?;
    if !(0.0..=1.0).contains(&value) {
        return Err(invalid(format!("{field} must be within [0, 1]")));
    }
    Ok(())
}
fn unique_names<'a>(names: impl IntoIterator<Item = &'a str>, field: &str) -> Result<(), SdkError> {
    let mut seen = BTreeSet::new();
    for name in names {
        nonempty(name, field)?;
        if !seen.insert(name) {
            return Err(invalid(format!("repeated {field} {name}")));
        }
    }
    Ok(())
}
fn unit_quaternion(q: &[f64; 4], field: &str) -> Result<(), SdkError> {
    for v in q {
        finite(*v, field)?;
    }
    let norm = q.iter().map(|v| v * v).sum::<f64>().sqrt();
    if (norm - 1.0).abs() > QUATERNION_NORM_TOLERANCE {
        return Err(invalid(format!("{field} must be a unit quaternion")));
    }
    Ok(())
}
fn ordered_resources(resources: &[Resource], field: &str) -> Result<(), SdkError> {
    if resources.is_empty() {
        return Err(invalid(format!("{field} must not be empty")));
    }
    let mut last = None;
    for resource in resources {
        let rank = resource_rank(resource.as_str())
            .ok_or_else(|| invalid(format!("{field}: unknown resource {resource}")))?;
        if last.is_some_and(|l| rank <= l) {
            return Err(invalid(format!("{field} must be unique and ordered base < arm < gripper")));
        }
        last = Some(rank);
    }
    Ok(())
}
fn decimal(part: &str) -> bool {
    !part.is_empty()
        && part.len() <= 9
        && part.bytes().all(|b| b.is_ascii_digit())
        && (part == "0" || !part.starts_with('0'))
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ComponentKind {
    MobileBase,
    Arm,
    Gripper,
}
impl ComponentKind {
    /// The one resource name a component of this kind is offered under.
    pub fn resource(&self) -> &'static str {
        match self {
            Self::MobileBase => "base",
            Self::Arm => "arm",
            Self::Gripper => "gripper",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MobileBaseLimits {
    pub linear_speed_m_s: f64,
    pub angular_speed_rad_s: f64,
    pub reverse_speed_m_s: f64,
}
impl Validate for MobileBaseLimits {
    fn validate(&self) -> Result<(), SdkError> {
        non_negative(self.linear_speed_m_s, "linear_speed_m_s")?;
        non_negative(self.angular_speed_rad_s, "angular_speed_rad_s")?;
        non_negative(self.reverse_speed_m_s, "reverse_speed_m_s")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JointLimit {
    pub name: String,
    pub lower: f64,
    pub upper: f64,
    pub velocity: f64,
}
impl Validate for JointLimit {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.name, "joint name")?;
        finite(self.lower, "joint lower")?;
        finite(self.upper, "joint upper")?;
        if self.lower >= self.upper {
            return Err(invalid(format!("joint {}: lower must be below upper", self.name)));
        }
        positive(self.velocity, "joint velocity")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Workspace {
    pub min: [f64; 3],
    pub max: [f64; 3],
}
impl Validate for Workspace {
    fn validate(&self) -> Result<(), SdkError> {
        for (low, high) in self.min.iter().zip(self.max.iter()) {
            finite(*low, "workspace min")?;
            finite(*high, "workspace max")?;
            if low > high {
                return Err(invalid("workspace min must not exceed max"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArmLimits {
    pub joints: Vec<JointLimit>,
    pub max_relative_step_m: f64,
    pub workspace: Option<Workspace>,
    pub motion_timeout_s: f64,
    pub named_poses: Vec<String>,
}
impl Validate for ArmLimits {
    fn validate(&self) -> Result<(), SdkError> {
        if self.joints.is_empty() {
            return Err(invalid("arm joints required"));
        }
        for joint in &self.joints {
            joint.validate()?;
        }
        unique_names(self.joints.iter().map(|j| j.name.as_str()), "joint")?;
        positive(self.max_relative_step_m, "max_relative_step_m")?;
        if let Some(workspace) = &self.workspace {
            workspace.validate()?;
        }
        positive(self.motion_timeout_s, "motion_timeout_s")?;
        unique_names(self.named_poses.iter().map(String::as_str), "named pose")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GripperKind {
    Gripper,
}

/// A normalized range inside [0, 1] with `min < max`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UnitRange {
    pub min: f64,
    pub max: f64,
}
impl Validate for UnitRange {
    fn validate(&self) -> Result<(), SdkError> {
        unit_interval(self.min, "range min")?;
        unit_interval(self.max, "range max")?;
        if self.min >= self.max {
            return Err(invalid("range min must be below max"));
        }
        Ok(())
    }
}

/// The gripper command range; `open` and `closed` are its two ends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GripperRange {
    pub min: f64,
    pub max: f64,
    pub open: f64,
    pub closed: f64,
}
impl Validate for GripperRange {
    fn validate(&self) -> Result<(), SdkError> {
        UnitRange { min: self.min, max: self.max }.validate()?;
        let ends = [self.min, self.max];
        if !ends.contains(&self.open) || !ends.contains(&self.closed) || self.open == self.closed {
            return Err(invalid("gripper open and closed must be the two ends of its range"));
        }
        Ok(())
    }
}

/// Every field is optional in the model; the gateway fills all four for an `arm_api` 1.0 gripper (spec §2.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GripperLimits {
    pub kind: Option<GripperKind>,
    pub position: Option<GripperRange>,
    pub effort: Option<UnitRange>,
    pub command_timeout_s: Option<f64>,
}
impl Validate for GripperLimits {
    fn validate(&self) -> Result<(), SdkError> {
        if let Some(position) = &self.position {
            position.validate()?;
        }
        if let Some(effort) = &self.effort {
            effort.validate()?;
        }
        if let Some(timeout) = self.command_timeout_s {
            positive(timeout, "command_timeout_s")?;
        }
        Ok(())
    }
}

/// Limits per component kind, keyed by the kind (`{"arm": {...}}`). The key must equal the component's `kind`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ComponentLimits {
    MobileBase(MobileBaseLimits),
    Arm(ArmLimits),
    Gripper(GripperLimits),
}
impl ComponentLimits {
    pub fn kind(&self) -> ComponentKind {
        match self {
            Self::MobileBase(_) => ComponentKind::MobileBase,
            Self::Arm(_) => ComponentKind::Arm,
            Self::Gripper(_) => ComponentKind::Gripper,
        }
    }
}
impl Validate for ComponentLimits {
    fn validate(&self) -> Result<(), SdkError> {
        match self {
            Self::MobileBase(l) => l.validate(),
            Self::Arm(l) => l.validate(),
            Self::Gripper(l) => l.validate(),
        }
    }
}

/// The component's own interface and its `MAJOR.MINOR` version (`nav_api` 1.5, `arm_api` 1.0).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ApiVersion {
    pub name: String,
    pub version: String,
}
impl Validate for ApiVersion {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.name, "api name")?;
        match self.version.split_once('.') {
            Some((major, minor)) if decimal(major) && decimal(minor) => Ok(()),
            _ => Err(invalid("api version must be MAJOR.MINOR")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ComponentDefinition {
    pub resource: Resource,
    pub kind: ComponentKind,
    pub api: ApiVersion,
    /// The component's pinned configuration digest (`config_sha256` or `description_sha256`).
    pub config_digest: String,
    /// The robot frame names this component's frames map to.
    pub frames: Vec<String>,
    pub limits: ComponentLimits,
    /// Base only: whether the base reports an RC (remote control) takeover, which then reaches
    /// `Availability.fault`. `false` also when not yet observed: never count on a report not seen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reports_rc: Option<bool>,
}
impl Validate for ComponentDefinition {
    fn validate(&self) -> Result<(), SdkError> {
        if self.resource.as_str() != self.kind.resource() {
            return Err(invalid(format!(
                "component {} must be offered as resource {}",
                self.resource,
                self.kind.resource()
            )));
        }
        if self.limits.kind() != self.kind {
            return Err(invalid("component limits must match its kind"));
        }
        self.api.validate()?;
        if self.config_digest.len() != 64
            || !self.config_digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid("config_digest must be 64 lowercase hex characters"));
        }
        if self.frames.is_empty() {
            return Err(invalid("component frames required"));
        }
        unique_names(self.frames.iter().map(String::as_str), "component frame")?;
        if (self.kind == ComponentKind::MobileBase) != self.reports_rc.is_some() {
            return Err(invalid("reports_rc is given by the base component, and only by it"));
        }
        self.limits.validate()
    }
}

/// The v1 operation fields plus the resources the operation needs (non-empty, ordered base < arm < gripper).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationDefinitionV2 {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub result_schema: Value,
    pub observation_policy: ObservationMode,
    pub required_permissions: Vec<String>,
    pub resources: Vec<Resource>,
}
impl OperationDefinitionV2 {
    pub fn v1_view(&self) -> OperationDefinition {
        OperationDefinition {
            name: self.name.clone(),
            description: self.description.clone(),
            input_schema: self.input_schema.clone(),
            result_schema: self.result_schema.clone(),
            observation_policy: self.observation_policy.clone(),
            required_permissions: self.required_permissions.clone(),
        }
    }
}
impl Validate for OperationDefinitionV2 {
    fn validate(&self) -> Result<(), SdkError> {
        nonempty(&self.name, "operation.name")?;
        nonempty(&self.description, "operation.description")?;
        if self.required_permissions.is_empty() {
            return Err(invalid("explicit operation permission required"));
        }
        for permission in &self.required_permissions {
            nonempty(permission, "permission")?;
        }
        ordered_resources(&self.resources, "operation.resources")
    }
}

/// The v1 definition fields plus `components`. `static_limits` equals the base component's limits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeviceDefinitionV2 {
    pub robot_id: RobotId,
    pub definition_version: String,
    pub backend_versions: BTreeMap<String, String>,
    pub operations: Vec<OperationDefinitionV2>,
    pub frames: Vec<String>,
    pub units: BTreeMap<String, String>,
    pub static_limits: Limits,
    pub components: Vec<ComponentDefinition>,
}
impl DeviceDefinitionV2 {
    /// What a robot-exec/1 client is shown: the v1 fields, without components or operation resources.
    pub fn v1_view(&self) -> DeviceDefinition {
        DeviceDefinition {
            robot_id: self.robot_id.clone(),
            definition_version: self.definition_version.clone(),
            backend_versions: self.backend_versions.clone(),
            operations: self.operations.iter().map(OperationDefinitionV2::v1_view).collect(),
            frames: self.frames.clone(),
            units: self.units.clone(),
            static_limits: self.static_limits.clone(),
        }
    }
    pub fn component(&self, resource: &str) -> Option<&ComponentDefinition> {
        self.components.iter().find(|c| c.resource.as_str() == resource)
    }
}
impl Validate for DeviceDefinitionV2 {
    fn validate(&self) -> Result<(), SdkError> {
        self.v1_view().validate()?;
        unique_names(self.frames.iter().map(String::as_str), "robot frame")?;
        if self.components.is_empty() {
            return Err(invalid("components required"));
        }
        let mut last = None;
        for component in &self.components {
            component.validate()?;
            let rank = resource_rank(component.resource.as_str()).ok_or_else(|| invalid("unknown component"))?;
            if last.is_some_and(|l| rank <= l) {
                return Err(invalid("components must be unique and ordered base < arm < gripper"));
            }
            last = Some(rank);
            if let Some(frame) = component.frames.iter().find(|f| !self.frames.contains(f)) {
                return Err(invalid(format!("component frame {frame} is not a robot frame")));
            }
        }
        // A robot with a base drives within the base's limits. An arm-only robot (an arm and maybe its gripper, no
        // base: a table-top arm) cannot drive, so its static_limits are zero.
        match self.components.first().map(|c| &c.limits) {
            Some(ComponentLimits::MobileBase(base)) => {
                if base.linear_speed_m_s != self.static_limits.linear_speed_m_s
                    || base.angular_speed_rad_s != self.static_limits.angular_speed_rad_s
                {
                    return Err(invalid("static_limits must equal the base component's limits"));
                }
            }
            Some(ComponentLimits::Arm(_)) => {
                if self.static_limits.linear_speed_m_s != 0.0 || self.static_limits.angular_speed_rad_s != 0.0 {
                    return Err(invalid("a robot without a mobile_base has zero static_limits"));
                }
            }
            _ => return Err(invalid("a robot-exec/2 robot has a mobile_base or an arm component first")),
        }
        if self.component("gripper").is_some() && self.component("arm").is_none() {
            return Err(invalid("a gripper component needs its arm component"));
        }
        for operation in &self.operations {
            operation.validate()?;
            if let Some(r) = operation.resources.iter().find(|r| self.component(r.as_str()).is_none()) {
                return Err(invalid(format!("operation {} needs {r}, which no component offers", operation.name)));
            }
        }
        Ok(())
    }
}

fn arm_common(budget_ns: &U64, valid_until: &Option<SourceTime>) -> Result<(), SdkError> {
    if budget_ns.0 == 0 {
        return Err(invalid("budget must be positive"));
    }
    if let Some(t) = valid_until {
        t.validate()?;
    }
    Ok(())
}

/// Inference tier for a continuous closed-loop `vla_policy` motion (Tier A edge or Tier B cloud).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VlaTier {
    Edge,
    Cloud,
}

/// What one task does. `move_to` is the v1 motion on the base; `vla_policy` runs continuous closed-loop
/// edge/cloud action-chunking on the arm; the others act on the arm or the gripper and each carries
/// `plan_only`, `budget_ns` and `valid_until`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Motion {
    MoveTo(MoveTo),
    ArmNamed {
        name: String,
        plan_only: bool,
        budget_ns: U64,
        valid_until: Option<SourceTime>,
    },
    ArmJoints {
        positions: BTreeMap<String, f64>,
        plan_only: bool,
        budget_ns: U64,
        valid_until: Option<SourceTime>,
    },
    ArmPose {
        position: [f64; 3],
        orientation: Option<[f64; 4]>,
        frame: String,
        plan_only: bool,
        budget_ns: U64,
        valid_until: Option<SourceTime>,
    },
    ArmRelative {
        dx: f64,
        dy: f64,
        dz: f64,
        frame: String,
        plan_only: bool,
        budget_ns: U64,
        valid_until: Option<SourceTime>,
    },
    Gripper {
        position: f64,
        effort: Option<f64>,
        plan_only: bool,
        budget_ns: U64,
        valid_until: Option<SourceTime>,
    },
    /// Continuous closed-loop edge (Tier A) or cloud (Tier B) VLA policy execution on the arm.
    VlaPolicy {
        skill: String,
        policy_id: String,
        tier: VlaTier,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        cloud_timeout_ms: U64,
        handover_duration_s: f64,
        hold_on_revoke: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query_hz: Option<f64>,
        plan_only: bool,
        budget_ns: U64,
        valid_until: Option<SourceTime>,
    },
}
impl Motion {
    /// The kind of component this motion acts on; its resource is `component_kind().resource()`.
    pub fn component_kind(&self) -> ComponentKind {
        match self {
            Self::MoveTo(_) => ComponentKind::MobileBase,
            Self::Gripper { .. } => ComponentKind::Gripper,
            _ => ComponentKind::Arm,
        }
    }
}
impl Validate for Motion {
    fn validate(&self) -> Result<(), SdkError> {
        match self {
            Self::MoveTo(motion) => motion.validate(),
            Self::ArmNamed { name, budget_ns, valid_until, .. } => {
                nonempty(name, "named pose")?;
                arm_common(budget_ns, valid_until)
            }
            Self::ArmJoints { positions, budget_ns, valid_until, .. } => {
                if positions.is_empty() {
                    return Err(invalid("joint positions required"));
                }
                for (joint, value) in positions {
                    nonempty(joint, "joint")?;
                    finite(*value, "joint position")?;
                }
                arm_common(budget_ns, valid_until)
            }
            Self::ArmPose { position, orientation, frame, budget_ns, valid_until, .. } => {
                for v in position {
                    finite(*v, "pose position")?;
                }
                if let Some(q) = orientation {
                    unit_quaternion(q, "pose orientation")?;
                }
                nonempty(frame, "pose frame")?;
                arm_common(budget_ns, valid_until)
            }
            Self::ArmRelative { dx, dy, dz, frame, budget_ns, valid_until, .. } => {
                for v in [dx, dy, dz] {
                    finite(*v, "relative step")?;
                }
                nonempty(frame, "relative frame")?;
                arm_common(budget_ns, valid_until)
            }
            Self::Gripper { position, effort, budget_ns, valid_until, .. } => {
                unit_interval(*position, "gripper position")?;
                if let Some(effort) = effort {
                    unit_interval(*effort, "gripper effort")?;
                }
                arm_common(budget_ns, valid_until)
            }
            Self::VlaPolicy {
                skill,
                policy_id,
                endpoint,
                cloud_timeout_ms,
                handover_duration_s,
                query_hz,
                budget_ns,
                valid_until,
                ..
            } => {
                nonempty(skill, "vla skill")?;
                nonempty(policy_id, "vla policy_id")?;
                if let Some(ep) = endpoint {
                    nonempty(ep, "vla endpoint")?;
                }
                if cloud_timeout_ms.0 == 0 {
                    return Err(invalid("cloud_timeout_ms must be positive"));
                }
                non_negative(*handover_duration_s, "handover_duration_s")?;
                if let Some(hz) = query_hz {
                    finite(*hz, "query_hz")?;
                    if !(0.2..=30.0).contains(hz) {
                        return Err(invalid("query_hz must be within [0.2, 30.0]"));
                    }
                }
                arm_common(budget_ns, valid_until)
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PlanSummary {
    pub duration_s: f64,
    pub points: u32,
    pub max_joint_change_rad: f64,
    /// The plan's last point by joint name (arm_api `plan.final_joints`, named by the provider).
    pub final_joints: BTreeMap<String, f64>,
}
/// The arm's measured joint positions when the motion ended: one source sample (`arm_controller_contract` 1.2
/// `seq` and boot-monotonic stamp), and the goal tolerance every joint is within.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MeasuredJoints {
    pub source_id: String,
    pub seq: U64,
    pub sampled_at: SourceTime,
    pub positions: BTreeMap<String, f64>,
    pub tolerance_rad: f64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GripperOutcome {
    Reached,
    Blocked,
}
/// Final measured arm joint sample when a continuous `vla_policy` motion ends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MeasuredVlaStop {
    pub source_id: String,
    pub seq: U64,
    pub sampled_at: SourceTime,
    pub positions: BTreeMap<String, f64>,
}
/// A task's result per motion kind. `executed` is false for a `plan_only` arm motion.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskResult {
    Navigation(NavigationResult),
    /// `measured` is present exactly when the motion executed; a `plan_only` motion has only its plan.
    ArmMotion {
        executed: bool,
        plan: PlanSummary,
        measured: Option<MeasuredJoints>,
    },
    /// `measured` is present exactly when the gripper moved; a `plan_only` command has none.
    Gripper {
        executed: bool,
        measured: Option<MeasuredGripper>,
    },
    /// Continuous closed-loop Tier A/B VLA policy execution result; `measured` is present exactly when executed.
    VlaPolicy {
        executed: bool,
        policy_id: String,
        tier: VlaTier,
        chunks_accepted: U64,
        chunks_dropped: U64,
        safe_hold_count: U64,
        avg_rtt_ms: f64,
        max_joint_step_rad: f64,
        measured: Option<MeasuredVlaStop>,
    },
}
/// The gripper's outcome and measured opening (0 closed .. 1 open) from one stamped source sample
/// (`arm_controller_contract` 1.2 `arm_status`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MeasuredGripper {
    pub outcome: GripperOutcome,
    pub position: f64,
    pub source_id: String,
    pub seq: U64,
    pub sampled_at: SourceTime,
}
impl TaskResult {
    /// The resource a result of this kind belongs to.
    pub fn resource(&self) -> &'static str {
        match self {
            Self::Navigation(_) => "base",
            Self::ArmMotion { .. } | Self::VlaPolicy { .. } => "arm",
            Self::Gripper { .. } => "gripper",
        }
    }
}
impl Validate for TaskResult {
    fn validate(&self) -> Result<(), SdkError> {
        match self {
            Self::Navigation(result) => result.validate(),
            Self::ArmMotion { executed, plan, measured } => {
                non_negative(plan.duration_s, "plan duration")?;
                non_negative(plan.max_joint_change_rad, "plan joint change")?;
                if plan.final_joints.is_empty() {
                    return Err(invalid("plan final joints required"));
                }
                for (joint, value) in &plan.final_joints {
                    nonempty(joint, "joint")?;
                    finite(*value, "planned final joint")?;
                }
                match (executed, measured) {
                    (false, None) => Ok(()),
                    (true, Some(m)) => {
                        nonempty(&m.source_id, "measured source_id")?;
                        m.sampled_at.validate()?;
                        non_negative(m.tolerance_rad, "joint tolerance")?;
                        if m.positions.keys().ne(plan.final_joints.keys()) {
                            return Err(invalid("measured joints are the planned joints"));
                        }
                        for (joint, value) in &m.positions {
                            finite(*value, "measured joint")?;
                            if (value - plan.final_joints[joint]).abs() > m.tolerance_rad {
                                return Err(invalid(format!("joint {joint} ended outside its tolerance")));
                            }
                        }
                        Ok(())
                    }
                    _ => Err(invalid("an executed arm motion has measured joints; a plan_only one has none")),
                }
            }
            Self::Gripper { executed, measured } => match (executed, measured) {
                (false, None) => Ok(()),
                (true, Some(m)) => {
                    nonempty(&m.source_id, "gripper source_id")?;
                    m.sampled_at.validate()?;
                    unit_interval(m.position, "gripper position")
                }
                _ => Err(invalid("an executed gripper command has a measured result; a plan_only one has none")),
            },
            Self::VlaPolicy {
                executed,
                policy_id,
                avg_rtt_ms,
                max_joint_step_rad,
                measured,
                ..
            } => {
                nonempty(policy_id, "vla policy_id")?;
                non_negative(*avg_rtt_ms, "avg_rtt_ms")?;
                non_negative(*max_joint_step_rad, "max_joint_step_rad")?;
                match (executed, measured) {
                    (false, None) => Ok(()),
                    (true, Some(m)) => {
                        nonempty(&m.source_id, "vla measured source_id")?;
                        m.sampled_at.validate()?;
                        if m.positions.is_empty() {
                            return Err(invalid("vla measured joint positions required"));
                        }
                        for (joint, value) in &m.positions {
                            nonempty(joint, "joint")?;
                            finite(*value, "vla measured joint")?;
                        }
                        Ok(())
                    }
                    _ => Err(invalid("an executed vla_policy has a measured stop sample; a plan_only one has none")),
                }
            }
        }
    }
}

/// A task's evidence on robot-exec/2: not executed, or stopped with its resource's own stop evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "evidence", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskEvidenceV2 {
    NotExecuted(NotExecutedEvidence),
    Stopped(StopEvidenceV2),
}

/// A task on robot-exec/2: the v1 fields plus its `resource`, a `TaskResult` of that resource's kind (only once
/// succeeded), and evidence of that resource for the task's own robot and epoch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskSnapshotV2 {
    pub handle: TaskHandle,
    pub resource: Resource,
    pub phase: TaskPhase,
    pub stop_status: StopStatus,
    pub control_epoch: ControlEpoch,
    pub backend_goal_id: BackendGoalId,
    pub cursor: Cursor,
    pub result: Option<TaskResult>,
    pub evidence: Option<TaskEvidenceV2>,
    pub error: Option<SdkError>,
}
impl Validate for TaskSnapshotV2 {
    fn validate(&self) -> Result<(), SdkError> {
        if resource_rank(self.resource.as_str()).is_none() {
            return Err(invalid("a task acts on base, arm or gripper"));
        }
        if self.phase == TaskPhase::Succeeded && self.result.is_none() {
            return Err(invalid("a succeeded task carries its result"));
        }
        if let Some(result) = &self.result {
            result.validate()?;
            if result.resource() != self.resource.as_str() {
                return Err(invalid("a task's result is of its resource's kind"));
            }
            if self.phase != TaskPhase::Succeeded {
                return Err(invalid("a task has a result only once it succeeded"));
            }
        }
        match &self.evidence {
            None => Ok(()),
            Some(TaskEvidenceV2::NotExecuted(e)) => {
                if e.task_id != self.handle.task_id || e.control_epoch != self.control_epoch {
                    return Err(invalid("not-executed evidence names this task and its epoch"));
                }
                Ok(())
            }
            Some(TaskEvidenceV2::Stopped(e)) => {
                e.validate()?;
                let (robot, resource, epoch) = e.scope();
                if *robot != self.handle.robot_id || *resource != self.resource || *epoch != self.control_epoch {
                    return Err(invalid("stop evidence is the task's own resource, robot and epoch"));
                }
                Ok(())
            }
        }
    }
}

/// The motion of an arm or gripper task: a robot-exec/2 motion of that component, never `move_to`.
fn component_motion(motion: &Motion, resource: &Resource) -> Result<(), SdkError> {
    motion.validate()?;
    if matches!(motion, Motion::MoveTo(_)) {
        return Err(invalid("move_to acts on the base; its records are robot-exec/1's DispatchRecord"));
    }
    if motion.component_kind().resource() != resource.as_str() {
        return Err(invalid("the motion's component is the task's resource"));
    }
    Ok(())
}

/// Gateway-internal: what an arm or gripper task asks its provider to do (the base keeps robot-exec/1's
/// `DispatchIntent`, whose motion is a `MoveTo`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DispatchIntentV2 {
    pub backend_instance: BackendInstance,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub boot_id: BootId,
    pub motion: Motion,
    pub hard_deadline_ns: U64,
}
impl Validate for DispatchIntentV2 {
    fn validate(&self) -> Result<(), SdkError> {
        component_motion(&self.motion, &self.resource)
    }
}

/// Gateway-internal: the durable record of an accepted arm or gripper task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DispatchRecordV2 {
    pub task: TaskHandle,
    pub request_id: RequestId,
    pub backend_goal_id: BackendGoalId,
    pub backend_instance: BackendInstance,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub boot_id: BootId,
    pub motion: Motion,
    pub hard_deadline_ns: U64,
}
impl Validate for DispatchRecordV2 {
    fn validate(&self) -> Result<(), SdkError> {
        component_motion(&self.motion, &self.resource)
    }
}

/// Gateway-internal: one lease renewal of an arm or gripper task (no MoveTo speed limits).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LeaseRenewalV2 {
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
}
impl Validate for LeaseRenewalV2 {
    fn validate(&self) -> Result<(), SdkError> {
        if !matches!(self.resource.as_str(), "arm" | "gripper") {
            return Err(invalid("an arm-exec/2 lease renews an arm or gripper task"));
        }
        if self.valid_until_ns > self.hard_deadline_ns {
            return Err(invalid("lease cannot exceed hard deadline"));
        }
        Ok(())
    }
}

/// `{"robot": true}` stops the whole robot; `{"resource": r}` stops one resource. Exactly one is present.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StopScope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub robot: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<Resource>,
}
impl StopScope {
    pub fn robot() -> Self {
        Self { robot: Some(true), resource: None }
    }
    pub fn resource_only(resource: Resource) -> Self {
        Self { robot: None, resource: Some(resource) }
    }
    pub fn is_robot(&self) -> bool {
        self.robot == Some(true) && self.resource.is_none()
    }
    pub fn resource(&self) -> Option<&Resource> {
        self.resource.as_ref()
    }
}
impl Validate for StopScope {
    fn validate(&self) -> Result<(), SdkError> {
        match (self.robot, &self.resource) {
            (Some(true), None) | (None, Some(_)) => Ok(()),
            _ => Err(invalid("stop scope is exactly one of {robot: true} and {resource}")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AdapterStopState {
    Confirmed,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AdapterStop {
    pub id: String,
    pub state: AdapterStopState,
}
/// The arm stopped: the adapter confirmed the stop after the fence, and joint samples over the window are
/// contiguous. The stillness threshold, window and maximum gap are the gateway's (not chosen in the model).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArmStopEvidence {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub source_id: String,
    pub adapter_stop: AdapterStop,
    pub window_start: SourceTime,
    pub window_end: SourceTime,
    pub first_seq: U64,
    pub last_seq: U64,
    pub samples: U64,
    pub max_gap_ns: U64,
    pub joint_position_range_rad: BTreeMap<String, f64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GripperState {
    Idle,
    Moving,
    Reached,
    Blocked,
    Failed,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GripperStopEvidence {
    pub robot_id: RobotId,
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub source_id: String,
    pub sampled_at: SourceTime,
    pub state: GripperState,
    pub fault: Option<String>,
}
/// Stop evidence per resource kind (spec §2.2). `base` is the v1 evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StopEvidenceV2 {
    Base(StopEvidence),
    Arm(ArmStopEvidence),
    Gripper(GripperStopEvidence),
}
impl Validate for StopEvidenceV2 {
    fn validate(&self) -> Result<(), SdkError> {
        match self {
            Self::Base(e) => {
                if e.resource.as_str() != "base" {
                    return Err(invalid("base evidence names the base resource"));
                }
                nonempty(&e.source_id, "source_id")?;
                e.sampled_at.validate()?;
                e.confirmed_at.validate()?;
                finite(e.linear_speed_m_s, "linear speed")?;
                finite(e.angular_speed_rad_s, "angular speed")
            }
            Self::Arm(e) => {
                if e.resource.as_str() != "arm" {
                    return Err(invalid("arm evidence names the arm resource"));
                }
                nonempty(&e.source_id, "source_id")?;
                nonempty(&e.adapter_stop.id, "adapter stop id")?;
                e.window_start.validate()?;
                e.window_end.validate()?;
                if e.window_start.clock_domain != e.window_end.clock_domain
                    || e.window_end.value_ns < e.window_start.value_ns
                {
                    return Err(invalid("stop window must be ordered in one clock domain"));
                }
                let contiguous = e.last_seq.0.checked_sub(e.first_seq.0).and_then(|d| d.checked_add(1));
                if contiguous != Some(e.samples.0) || e.samples.0 < 2 {
                    return Err(invalid("stop window samples must be contiguous, at least two"));
                }
                if e.joint_position_range_rad.is_empty() {
                    return Err(invalid("joint position ranges required"));
                }
                for (joint, range) in &e.joint_position_range_rad {
                    nonempty(joint, "joint")?;
                    non_negative(*range, "joint position range")?;
                }
                Ok(())
            }
            Self::Gripper(e) => {
                if e.resource.as_str() != "gripper" {
                    return Err(invalid("gripper evidence names the gripper resource"));
                }
                nonempty(&e.source_id, "source_id")?;
                e.sampled_at.validate()?;
                match (&e.state, e.fault.as_deref()) {
                    (GripperState::Idle | GripperState::Reached | GripperState::Blocked, _) => Ok(()),
                    (GripperState::Failed, Some("stopped" | "estop")) => Ok(()),
                    _ => Err(invalid("a stopped gripper is idle, reached, blocked, or failed by stop or estop")),
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JointState {
    pub names: Vec<String>,
    pub positions: Vec<f64>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolPose {
    pub position: [f64; 3],
    pub orientation: [f64; 4],
    pub frame: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GripperReading {
    pub position: f64,
    pub state: GripperState,
}
/// The arm part of the robot state, with its own source timestamp and validity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArmState {
    pub joints: JointState,
    pub tool_pose: Option<ToolPose>,
    pub gripper: Option<GripperReading>,
    pub source_timestamp: SourceTime,
    pub source_id: String,
    pub valid: bool,
}
impl Validate for ArmState {
    fn validate(&self) -> Result<(), SdkError> {
        unique_names(self.joints.names.iter().map(String::as_str), "joint")?;
        if self.joints.names.is_empty() || self.joints.names.len() != self.joints.positions.len() {
            return Err(invalid("joint names and positions must pair up"));
        }
        for v in &self.joints.positions {
            finite(*v, "joint position")?;
        }
        if let Some(pose) = &self.tool_pose {
            for v in pose.position {
                finite(v, "tool position")?;
            }
            unit_quaternion(&pose.orientation, "tool orientation")?;
            nonempty(&pose.frame, "tool frame")?;
        }
        if let Some(gripper) = &self.gripper {
            finite(gripper.position, "gripper position")?;
        }
        nonempty(&self.source_id, "source_id")?;
        self.source_timestamp.validate()
    }
}
/// The v1 base state plus an optional arm part.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RobotStateV2 {
    pub robot_id: RobotId,
    pub frame: String,
    pub x: f64,
    pub y: f64,
    pub yaw: f64,
    pub source_timestamp: SourceTime,
    pub source_id: String,
    pub valid: bool,
    pub availability: Availability,
    #[serde(default)]
    pub arm: Option<ArmState>,
}
impl RobotStateV2 {
    /// What a robot-exec/1 client is shown: the base state.
    pub fn v1_view(&self) -> RobotState {
        RobotState {
            robot_id: self.robot_id.clone(),
            frame: self.frame.clone(),
            x: self.x,
            y: self.y,
            yaw: self.yaw,
            source_timestamp: self.source_timestamp.clone(),
            source_id: self.source_id.clone(),
            valid: self.valid,
            availability: self.availability.clone(),
        }
    }
}
impl Validate for RobotStateV2 {
    fn validate(&self) -> Result<(), SdkError> {
        self.v1_view().validate()?;
        if let Some(arm) = &self.arm {
            arm.validate()?;
        }
        Ok(())
    }
}

/// One resource's control state as the gateway holds it: its control epoch, and whether it is latched (stopped
/// until a stop-proof rearm, which moves the epoch on). A stop latches the resource's whole stop domain.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceControl {
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
    pub latched: bool,
}

/// The state of a robot without a base (an arm-only robot, such as a table-top arm): its arm part, `null` while
/// the arm reports no stamped sample, and the control state of each of its resources (arm, gripper). There is no
/// base pose to report, so none is invented; a robot with a base answers `RobotStateV2`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArmRobotStateV2 {
    pub robot_id: RobotId,
    pub arm: Option<ArmState>,
    pub resources: Vec<ResourceControl>,
}
impl Validate for ArmRobotStateV2 {
    fn validate(&self) -> Result<(), SdkError> {
        if let Some(arm) = &self.arm {
            arm.validate()?;
        }
        if self.resources.is_empty() {
            return Err(invalid("an arm-only robot reports at least its arm's control state"));
        }
        unique_names(self.resources.iter().map(|r| r.resource.as_str()), "resource")
    }
}

/// A robot-exec/2 request. A v2 session is robot-wide: `open_session` names no resource and `claim` names the set.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RequestV2 {
    pub schema: SchemaVersionV2,
    pub call_id: CallId,
    pub robot_id: Option<RobotId>,
    pub operation: OperationV2,
}
/// The v1 operations without `submit_move_to`; `claim` and `stop` take sets and scopes; `submit_motion` is new.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", content = "params", rename_all = "snake_case", deny_unknown_fields)]
pub enum OperationV2 {
    Discover {},
    Describe {},
    ReadState {},
    SubscribeState {
        cursor: Option<Cursor>,
    },
    OpenSession {},
    Claim {
        session_id: SessionId,
        resources: Vec<Resource>,
    },
    Heartbeat {
        session_id: SessionId,
        sequence: U64,
    },
    ReleaseSession {
        session_id: SessionId,
    },
    GetSession {
        session_id: SessionId,
    },
    SubmitMotion {
        session_id: SessionId,
        control_epoch: ControlEpoch,
        request_id: RequestId,
        definition_version: String,
        resource: Resource,
        motion: Motion,
    },
    LookupSubmission {
        request_id: RequestId,
    },
    GetTask {
        task_id: TaskId,
    },
    WatchTask {
        task_id: TaskId,
        cursor: Option<Cursor>,
    },
    RequestCancel {
        task_id: TaskId,
        service_epoch: ServiceEpoch,
        cancel_request_id: CancelRequestId,
    },
    Stop {
        scope: StopScope,
        stop_request_id: StopRequestId,
    },
    GetStop {
        stop_request_id: StopRequestId,
    },
    Rearm {
        resource: Resource,
        expected_epoch: ControlEpoch,
        reason: String,
    },
}
impl Validate for RequestV2 {
    fn validate(&self) -> Result<(), SdkError> {
        if !matches!(self.operation, OperationV2::Discover {}) && self.robot_id.is_none() {
            return Err(invalid("robot_id required"));
        }
        match &self.operation {
            OperationV2::Claim { resources, .. } => ordered_resources(resources, "claim.resources"),
            OperationV2::SubmitMotion { definition_version, resource, motion, .. } => {
                nonempty(definition_version, "definition_version")?;
                motion.validate()?;
                if resource.as_str() != motion.component_kind().resource() {
                    return Err(invalid(format!(
                        "this motion acts on resource {}, not {resource}",
                        motion.component_kind().resource()
                    )));
                }
                Ok(())
            }
            OperationV2::Stop { scope, .. } => scope.validate(),
            OperationV2::Rearm { reason, .. } => nonempty(reason, "reason"),
            _ => Ok(()),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplyV2 {
    pub schema: SchemaVersionV2,
    pub call_id: CallId,
    pub outcome: Response,
}
/// One robot in a robot-exec/2 `discover` reply: the schemas it is served with, and its v2 definition when one of
/// them is robot-exec/2 (a robot-exec/1 robot is described on the v1 route).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryEntry {
    pub robot_id: RobotId,
    pub schemas: Vec<String>,
    pub definition: Option<DeviceDefinitionV2>,
}
impl Validate for DiscoveryEntry {
    fn validate(&self) -> Result<(), SdkError> {
        if self.schemas.is_empty()
            || !self.schemas.iter().all(|s| s == "robot-exec/1" || s == "robot-exec/2")
        {
            return Err(invalid("schemas must name robot-exec/1 or robot-exec/2"));
        }
        unique_names(self.schemas.iter().map(String::as_str), "schema")?;
        let v2 = self.schemas.iter().any(|s| s == "robot-exec/2");
        match &self.definition {
            Some(definition) if v2 => {
                definition.validate()?;
                if definition.robot_id != self.robot_id {
                    return Err(invalid("discovery definition names another robot"));
                }
                Ok(())
            }
            None if !v2 => Ok(()),
            _ => Err(invalid("a v2 definition is listed exactly for a robot-exec/2 robot")),
        }
    }
}

/// One resource a robot-exec/2 session holds, at the control epoch it was claimed in.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceClaim {
    pub resource: Resource,
    pub control_epoch: ControlEpoch,
}

/// A robot-exec/2 session (spec §3.2). It is robot-wide: `open_session {}` names no resource, `claim` adds an
/// ordered set, and while it holds any claim it holds the robot's controller slot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionV2 {
    pub session_id: SessionId,
    pub robot_id: RobotId,
    pub namespace_id: NamespaceId,
    pub heartbeat_interval_ns: U64,
    pub expires_at_ns: U64,
    pub boot_id: BootId,
    /// Ordered base < arm < gripper, each resource once; empty while nothing is claimed.
    pub claims: Vec<ResourceClaim>,
}
impl Validate for SessionV2 {
    fn validate(&self) -> Result<(), SdkError> {
        if self.claims.is_empty() {
            return Ok(());
        }
        let resources: Vec<Resource> = self.claims.iter().map(|c| c.resource.clone()).collect();
        ordered_resources(&resources, "claims")
    }
}

/// A robot-exec/2 session with its release state. Releasing ends every claim; each claimed resource then has the
/// stop handle of its release.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionSnapshotV2 {
    pub session: SessionV2,
    pub released: bool,
    pub stop_handles: Vec<StopHandle>,
}
impl Validate for SessionSnapshotV2 {
    fn validate(&self) -> Result<(), SdkError> {
        self.session.validate()?;
        if self.released && !self.session.claims.is_empty() {
            return Err(invalid("a released session holds no claims"));
        }
        if self.stop_handles.iter().any(|h| h.robot_id != self.session.robot_id) {
            return Err(invalid("stop handles belong to the session's robot"));
        }
        Ok(())
    }
}

impl StopEvidenceV2 {
    /// The robot, resource and control epoch the evidence is about.
    pub fn scope(&self) -> (&RobotId, &Resource, &ControlEpoch) {
        match self {
            Self::Base(e) => (&e.robot_id, &e.resource, &e.control_epoch),
            Self::Arm(e) => (&e.robot_id, &e.resource, &e.control_epoch),
            Self::Gripper(e) => (&e.robot_id, &e.resource, &e.control_epoch),
        }
    }
}

/// The rank of a stop status: unknown < stopping < confirmed (spec §3.3). `not_executed` is a task's, never a stop's.
pub fn stop_rank(status: &StopStatus) -> Option<u8> {
    match status {
        StopStatus::Unknown => Some(0),
        StopStatus::Stopping => Some(1),
        StopStatus::Confirmed => Some(2),
        StopStatus::NotExecuted => None,
    }
}

/// One resource's part of a stop: the epoch it stopped, its status and, once confirmed, its own evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceStop {
    pub control_epoch: ControlEpoch,
    pub stop_status: StopStatus,
    pub evidence: Option<StopEvidenceV2>,
}

/// The resources a stop covers, keyed by resource (spec §3.3 `per_resource`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceStops {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<ResourceStop>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arm: Option<ResourceStop>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gripper: Option<ResourceStop>,
}
impl ResourceStops {
    pub fn entries(&self) -> Vec<(&'static str, &ResourceStop)> {
        [("base", &self.base), ("arm", &self.arm), ("gripper", &self.gripper)]
            .into_iter()
            .filter_map(|(name, entry)| entry.as_ref().map(|e| (name, e)))
            .collect()
    }
}

/// A robot-exec/2 stop (spec §3.3). The robot-level status is the weakest resource's, so it is `confirmed` only when
/// every resource is confirmed with its own evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StopSnapshotV2 {
    pub robot_id: RobotId,
    pub stop_request_id: StopRequestId,
    pub scope: StopScope,
    pub stop_status: StopStatus,
    pub per_resource: ResourceStops,
}
impl Validate for StopSnapshotV2 {
    fn validate(&self) -> Result<(), SdkError> {
        self.scope.validate()?;
        let entries = self.per_resource.entries();
        if entries.is_empty() {
            return Err(invalid("a stop covers at least one resource"));
        }
        if let Some(resource) = self.scope.resource() {
            if !entries.iter().any(|(name, _)| *name == resource.as_str()) {
                return Err(invalid("a resource stop covers its resource"));
            }
        }
        let mut weakest = u8::MAX;
        for (name, entry) in &entries {
            let rank = stop_rank(&entry.stop_status)
                .ok_or_else(|| invalid("a resource stop is unknown, stopping or confirmed"))?;
            weakest = weakest.min(rank);
            match (&entry.stop_status, &entry.evidence) {
                (StopStatus::Confirmed, None) => return Err(invalid("a confirmed resource carries its own evidence")),
                (StopStatus::Confirmed, Some(evidence)) => {
                    evidence.validate()?;
                    let (robot, resource, epoch) = evidence.scope();
                    if robot != &self.robot_id || resource.as_str() != *name || epoch != &entry.control_epoch {
                        return Err(invalid("evidence is the resource's own, for the epoch it stopped"));
                    }
                }
                (_, Some(_)) => return Err(invalid("evidence only once the resource is confirmed")),
                (_, None) => {}
            }
        }
        if stop_rank(&self.stop_status) != Some(weakest) {
            return Err(invalid("the robot stop status is the weakest resource's"));
        }
        Ok(())
    }
}

/// An event on robot-exec/2: the task snapshot, the v2 robot state (`arm_state` for a robot without a base), or a
/// gap in the cursor sequence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case", deny_unknown_fields)]
pub enum WireEventV2 {
    Task(TaskSnapshotV2),
    State(RobotStateV2),
    ArmState(ArmRobotStateV2),
    Gap { cursor: Option<Cursor> },
}
impl Validate for WireEventV2 {
    fn validate(&self) -> Result<(), SdkError> {
        match self {
            Self::Task(task) => task.validate(),
            Self::State(state) => state.validate(),
            Self::ArmState(state) => state.validate(),
            Self::Gap { .. } => Ok(()),
        }
    }
}

/// Decode and validate one robot-exec/2 request: the v1 limits (1 MiB, no duplicate keys, no trailing JSON).
pub fn validate_request_v2(raw: &[u8]) -> Result<RequestV2, SdkError> {
    let request: RequestV2 = decode_strict(raw)?;
    request.validate()?;
    Ok(request)
}
pub fn encode_request_v2(request: &RequestV2) -> Result<Vec<u8>, SdkError> {
    request.validate()?;
    encode(request)
}

pub fn validate_definition_v2(raw: &[u8]) -> Result<DeviceDefinitionV2, SdkError> {
    let definition: DeviceDefinitionV2 = decode_strict(raw)?;
    definition.validate()?;
    Ok(definition)
}

/// The robot-exec/2 schema bundle (`contracts/execution-v2/schema.json`), generated from these types.
pub fn contract_schemas_v2() -> Value {
    serde_json::json!({
        "request": schemars::schema_for!(RequestV2),
        "reply": schemars::schema_for!(ReplyV2),
        "discovery": schemars::schema_for!(DiscoveryEntry),
        "event": schemars::schema_for!(WireEventV2),
        "session": schemars::schema_for!(SessionV2),
        "session_snapshot": schemars::schema_for!(SessionSnapshotV2),
        "stop_snapshot": schemars::schema_for!(StopSnapshotV2),
        "definition": schemars::schema_for!(DeviceDefinitionV2),
        "component_limits": schemars::schema_for!(ComponentLimits),
        "motion": schemars::schema_for!(Motion),
        "task_result": schemars::schema_for!(TaskResult),
        "task": schemars::schema_for!(TaskSnapshotV2),
        "stop_scope": schemars::schema_for!(StopScope),
        "stop_evidence": schemars::schema_for!(StopEvidenceV2),
        "state": schemars::schema_for!(RobotStateV2),
        "arm_state": schemars::schema_for!(ArmRobotStateV2),
        "dispatch_intent": schemars::schema_for!(DispatchIntentV2),
        "dispatch": schemars::schema_for!(DispatchRecordV2),
        "lease": schemars::schema_for!(LeaseRenewalV2)
    })
}
