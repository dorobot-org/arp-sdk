use crate::SdkError;
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{borrow::Cow, fmt};

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(&b))
}
macro_rules! id {
    ($($name:ident),+ $(,)?) => {$ (
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);
        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self,SdkError> {
                let value=value.into();
                if valid_id(&value) { Ok(Self(value)) } else { Err(SdkError::invalid(concat!("invalid ",stringify!($name)))) }
            }
            pub fn as_str(&self)->&str { &self.0 }
        }
        impl fmt::Display for $name { fn fmt(&self,f:&mut fmt::Formatter<'_>)->fmt::Result { self.0.fmt(f) } }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D:Deserializer<'de>>(d:D)->Result<Self,D::Error> {
                Self::new(String::deserialize(d)?).map_err(serde::de::Error::custom)
            }
        }
        impl JsonSchema for $name {
            fn schema_name()->Cow<'static,str> { stringify!($name).into() }
            fn json_schema(_: &mut SchemaGenerator)->Schema {
                schemars::json_schema!({"type":"string","minLength":1,"maxLength":128,"pattern":"^[A-Za-z0-9_.:-]+$"})
            }
        }
    )+ };
}
id!(
    RobotId,
    TaskId,
    SessionId,
    StopRequestId,
    CancelRequestId,
    BackendGoalId,
    ServiceEpoch,
    BootId,
    BackendInstance,
    Resource,
    NamespaceId,
    CallId
);

/// Lossless u64 in JSON, including values above JavaScript's exact integer range.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct U64(pub u64);
pub type ControlEpoch = U64;
impl Serialize for U64 {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0.to_string())
    }
}
impl<'de> Deserialize<'de> for U64 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s.is_empty()
            || (s.len() > 1 && s.starts_with('0'))
            || !s.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(serde::de::Error::custom(
                "expected canonical unsigned decimal string",
            ));
        }
        s.parse::<u64>().map(Self).map_err(serde::de::Error::custom)
    }
}
impl JsonSchema for U64 {
    fn schema_name() -> Cow<'static, str> {
        "U64".into()
    }
    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        schemars::json_schema!({"type":"string","pattern":"^(0|[1-9][0-9]{0,19})$","description":"Canonical decimal u64; values above 18446744073709551615 rejected by the validator."})
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RequestId {
    pub namespace_id: NamespaceId,
    pub sequence: U64,
}
