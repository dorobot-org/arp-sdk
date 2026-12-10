use crate::*;
use schemars::JsonSchema;
use serde::{
    de::{DeserializeOwned, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer, Serialize,
};
use serde_json::Value;

pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum SchemaVersion {
    #[serde(rename = "robot-exec/1")]
    V1,
}
/// robot-exec/2 has its own version marker; `SchemaVersion` keeps its single v1 variant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum SchemaVersionV2 {
    #[serde(rename = "robot-exec/2")]
    V2,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub schema: SchemaVersion,
    pub call_id: CallId,
    pub robot_id: Option<RobotId>,
    pub operation: Operation,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "op",
    content = "params",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Operation {
    Discover {},
    Describe {},
    ReadState {},
    SubscribeState {
        cursor: Option<Cursor>,
    },
    OpenSession {
        resource: Resource,
    },
    Claim {
        session_id: SessionId,
        resource: Resource,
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
    SubmitMoveTo {
        session_id: SessionId,
        control_epoch: ControlEpoch,
        request_id: RequestId,
        definition_version: String,
        resource: Resource,
        motion: MoveTo,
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
        resource: Resource,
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
impl Validate for Request {
    fn validate(&self) -> Result<(), SdkError> {
        if !matches!(self.operation, Operation::Discover {}) && self.robot_id.is_none() {
            return Err(SdkError::invalid("robot_id required"));
        }
        match &self.operation {
            Operation::SubmitMoveTo {
                motion,
                definition_version,
                ..
            } => {
                nonempty(definition_version, "definition_version")?;
                motion.validate()
            }
            Operation::Rearm { reason, .. } => nonempty(reason, "reason"),
            _ => Ok(()),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Reply {
    pub schema: SchemaVersion,
    pub call_id: CallId,
    pub outcome: Response,
}
/// The client decodes an OK value to the expected operation-specific model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    Ok { value: Value },
    Error { error: SdkError },
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum WireEvent {
    Task(TaskSnapshot),
    State(RobotState),
    Gap { cursor: Option<Cursor> },
}

pub fn validate_request(raw: &[u8]) -> Result<Request, SdkError> {
    let r: Request = decode_strict(raw)?;
    r.validate()?;
    Ok(r)
}
pub fn encode_request(r: &Request) -> Result<Vec<u8>, SdkError> {
    r.validate()?;
    encode(r)
}
pub fn validate_definition(raw: &[u8]) -> Result<DeviceDefinition, SdkError> {
    let d: DeviceDefinition = decode_strict(raw)?;
    d.validate()?;
    Ok(d)
}
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, SdkError> {
    let raw = serde_json::to_vec(value).map_err(|e| SdkError::invalid(e.to_string()))?;
    if raw.len() > MAX_MESSAGE_BYTES {
        return Err(SdkError::invalid("message too large"));
    }
    Ok(raw)
}
pub fn semantic_bytes(motion: &MoveTo) -> Result<Vec<u8>, SdkError> {
    motion.validate()?;
    let mut canonical = motion.clone();
    fn z(v: f64) -> f64 {
        if v == 0.0 {
            0.0
        } else {
            v
        }
    }
    canonical.x = z(canonical.x);
    canonical.y = z(canonical.y);
    canonical.yaw = canonical.yaw.map(z);
    canonical.limits.linear_speed_m_s = z(canonical.limits.linear_speed_m_s);
    canonical.limits.angular_speed_rad_s = z(canonical.limits.angular_speed_rad_s);
    encode(&canonical)
}

// serde_json::Value normally silently collapses duplicate object keys. Reject
// duplicates before selecting any tagged variant, including keys inside schemas.
struct UniqueValue(Value);
impl<'de> Deserialize<'de> for UniqueValue {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct UniqueVisitor;
        impl<'de> Visitor<'de> for UniqueVisitor {
            type Value = UniqueValue;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("JSON without duplicate keys")
            }
            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Bool(v)))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(UniqueValue(v.into()))
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(UniqueValue(v.into()))
            }
            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
                serde_json::Number::from_f64(v)
                    .map(|n| UniqueValue(Value::Number(n)))
                    .ok_or_else(|| E::custom("non-finite number"))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(UniqueValue(v.into()))
            }
            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(UniqueValue(v.into()))
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Null))
            }
            fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                self.visit_unit()
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
                let mut v = Vec::new();
                while let Some(x) = a.next_element::<UniqueValue>()? {
                    v.push(x.0);
                }
                Ok(UniqueValue(Value::Array(v)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
                let mut v = serde_json::Map::new();
                while let Some(k) = a.next_key::<String>()? {
                    if v.contains_key(&k) {
                        return Err(serde::de::Error::custom("duplicate object key"));
                    }
                    v.insert(k, a.next_value::<UniqueValue>()?.0);
                }
                Ok(UniqueValue(Value::Object(v)))
            }
        }
        d.deserialize_any(UniqueVisitor)
    }
}
pub fn decode_strict<T: DeserializeOwned>(raw: &[u8]) -> Result<T, SdkError> {
    if raw.len() > MAX_MESSAGE_BYTES {
        return Err(SdkError::invalid("message too large"));
    }
    let value: UniqueValue =
        serde_json::from_slice(raw).map_err(|e| SdkError::invalid(e.to_string()))?;
    serde_json::from_value(value.0).map_err(|e| SdkError::invalid(e.to_string()))
}

/// Schema bundle contains named roots, all generated from the same Rust types.
pub fn contract_schemas() -> Value {
    serde_json::json!({
        "navigation_result":schemars::schema_for!(NavigationResult),
        "request":schemars::schema_for!(Request),"reply":schemars::schema_for!(Reply),
        "definition":schemars::schema_for!(DeviceDefinition),"state":schemars::schema_for!(RobotState),
        "session":schemars::schema_for!(SessionSnapshot),"task":schemars::schema_for!(TaskSnapshot),
        "stop":schemars::schema_for!(StopSnapshot),"dispatch":schemars::schema_for!(DispatchRecord),
        "dispatch_intent":schemars::schema_for!(DispatchIntent),
        "task_fence":schemars::schema_for!(TaskFenceReceipt),"submission_semantics":schemars::schema_for!(SubmissionSemantics),
        "revoke":schemars::schema_for!(Revoke),"rearm_receipt":schemars::schema_for!(RearmReceipt),
        "lease":schemars::schema_for!(LeaseRenewal),"backend_receipt":schemars::schema_for!(BackendReceipt),
        "backend_snapshot":schemars::schema_for!(BackendSnapshot),"fence":schemars::schema_for!(FenceReceipt),
        "event":schemars::schema_for!(WireEvent)
    })
}
