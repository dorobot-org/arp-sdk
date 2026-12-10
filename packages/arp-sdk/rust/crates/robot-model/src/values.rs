//! Named model validation for embedding services. The binding supplies no schema.
use crate::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
fn typed<T: DeserializeOwned + Serialize>(value: Value) -> Result<Value, SdkError> {
    let model: T = serde_json::from_value(value).map_err(|e| SdkError::invalid(e.to_string()))?;
    encode_value(model)
}
fn checked<T: DeserializeOwned + Serialize + Validate>(value: Value) -> Result<Value, SdkError> {
    let model: T = serde_json::from_value(value).map_err(|e| SdkError::invalid(e.to_string()))?;
    model.validate()?;
    encode_value(model)
}
fn encode_value<T: Serialize>(model: T) -> Result<Value, SdkError> {
    serde_json::to_value(model).map_err(|e| SdkError::invalid(e.to_string()))
}
pub fn validate_value(kind: &str, value: Value) -> Result<Value, SdkError> {
    match kind {
        "Request" => checked::<Request>(value),
        "Reply" => typed::<Reply>(value),
        "Submission" => typed::<Submission>(value),
        "SdkError" => typed::<SdkError>(value),
        "MoveTo" => checked::<MoveTo>(value),
        "NavigationResult" => checked::<NavigationResult>(value),
        "Limits" => checked::<Limits>(value),
        "DeviceDefinition" => checked::<DeviceDefinition>(value),
        "DispatchIntent" => checked::<DispatchIntent>(value),
        "DispatchRecord" => checked::<DispatchRecord>(value),
        "RequestId" => typed::<RequestId>(value),
        "Cursor" => typed::<Cursor>(value),
        "SourceTime" => checked::<SourceTime>(value),
        "ObservationRef" => checked::<ObservationRef>(value),
        "TaskHandle" => typed::<TaskHandle>(value),
        "CancelRequestId" => typed::<CancelRequestId>(value),
        "TaskFenceReceipt" => typed::<TaskFenceReceipt>(value),
        "BackendReceipt" => typed::<BackendReceipt>(value),
        "BackendSnapshot" => checked::<BackendSnapshot>(value),
        "RobotState" => checked::<RobotState>(value),
        "Session" => typed::<Session>(value),
        "SessionSnapshot" => typed::<SessionSnapshot>(value),
        "LeaseRenewal" => checked::<LeaseRenewal>(value),
        "FenceReceipt" => typed::<FenceReceipt>(value),
        "StopEvidence" => typed::<StopEvidence>(value),
        "Revoke" => typed::<Revoke>(value),
        "RearmReceipt" => typed::<RearmReceipt>(value),
        "StopHandle" => typed::<StopHandle>(value),
        "TaskSnapshot" => checked::<TaskSnapshot>(value),
        "StopSnapshot" => typed::<StopSnapshot>(value),
        "WireEvent" => typed::<WireEvent>(value),
        "RequestV2" => checked::<v2::RequestV2>(value),
        "ReplyV2" => typed::<v2::ReplyV2>(value),
        "DiscoveryEntry" => checked::<v2::DiscoveryEntry>(value),
        "WireEventV2" => checked::<v2::WireEventV2>(value),
        "SessionV2" => checked::<v2::SessionV2>(value),
        "SessionSnapshotV2" => checked::<v2::SessionSnapshotV2>(value),
        "StopSnapshotV2" => checked::<v2::StopSnapshotV2>(value),
        "TaskSnapshotV2" => checked::<v2::TaskSnapshotV2>(value),
        "DeviceDefinitionV2" => checked::<v2::DeviceDefinitionV2>(value),
        "ComponentDefinition" => checked::<v2::ComponentDefinition>(value),
        "ComponentLimits" => checked::<v2::ComponentLimits>(value),
        "OperationDefinitionV2" => checked::<v2::OperationDefinitionV2>(value),
        "Motion" => checked::<v2::Motion>(value),
        "TaskResult" => checked::<v2::TaskResult>(value),
        "StopScope" => checked::<v2::StopScope>(value),
        "StopEvidenceV2" => checked::<v2::StopEvidenceV2>(value),
        "RobotStateV2" => checked::<v2::RobotStateV2>(value),
        "ArmRobotStateV2" => checked::<v2::ArmRobotStateV2>(value),
        "ArmState" => checked::<v2::ArmState>(value),
        "DispatchIntentV2" => checked::<v2::DispatchIntentV2>(value),
        "DispatchRecordV2" => checked::<v2::DispatchRecordV2>(value),
        "LeaseRenewalV2" => checked::<v2::LeaseRenewalV2>(value),
        _ => Err(SdkError::invalid("unknown model kind")),
    }
}
