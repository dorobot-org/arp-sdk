use crate::{RequestId, TaskId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionState {
    NotSubmitted,
    Unknown,
    Accepted,
    Rejected,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RetryAdvice {
    Never,
    Query,
    RetrySameRequest,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SdkError {
    pub code: String,
    pub category: String,
    pub retry_advice: RetryAdvice,
    pub submission: SubmissionState,
    pub request_id: Option<RequestId>,
    pub task_id: Option<TaskId>,
    pub detail: String,
}
impl SdkError {
    pub fn invalid(detail: impl Into<String>) -> Self {
        Self::new("INVALID_ARGUMENT", "validation", detail)
    }
    pub fn new(
        code: impl Into<String>,
        category: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            category: category.into(),
            detail: detail.into(),
            retry_advice: RetryAdvice::Never,
            submission: SubmissionState::NotSubmitted,
            request_id: None,
            task_id: None,
        }
    }
    pub fn unknown(detail: impl Into<String>, request_id: Option<RequestId>) -> Self {
        Self {
            retry_advice: RetryAdvice::Query,
            submission: SubmissionState::Unknown,
            request_id,
            ..Self::new("SUBMISSION_UNKNOWN", "transport", detail)
        }
    }
}
impl std::fmt::Display for SdkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.detail)
    }
}
impl std::error::Error for SdkError {}
