use robot_client::Client;
use robot_model::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(
    tag = "method",
    content = "args",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Call {
    Discover {},
    Describe {
        robot_id: RobotId,
    },
    ReadState {
        robot_id: RobotId,
    },
    OpenSession {
        robot_id: RobotId,
        resource: Resource,
    },
    Claim {
        session: Session,
    },
    Heartbeat {
        session: Session,
        sequence: U64,
    },
    GetSession {
        robot_id: RobotId,
        session_id: SessionId,
    },
    ReleaseSession {
        session: Session,
    },
    SubmitMoveTo {
        session: Session,
        request_id: RequestId,
        definition_version: String,
        motion: MoveTo,
    },
    LookupSubmission {
        robot_id: RobotId,
        request_id: RequestId,
    },
    GetTask {
        handle: TaskHandle,
    },
    RequestCancel {
        handle: TaskHandle,
        cancel_request_id: CancelRequestId,
    },
    Stop {
        robot_id: RobotId,
        resource: Resource,
        stop_request_id: StopRequestId,
    },
    GetStop {
        handle: StopHandle,
    },
    Rearm {
        robot_id: RobotId,
        resource: Resource,
        expected_epoch: U64,
        reason: String,
    },
    WaitTask {
        handle: TaskHandle,
        timeout_s: f64,
    },
    WaitStopped {
        target: StopTarget,
        timeout_s: f64,
    },
    Close {
        timeout_s: f64,
    },
}
pub fn duration(value: f64) -> Result<Duration, SdkError> {
    Duration::try_from_secs_f64(value)
        .map_err(|_| SdkError::invalid("timeout must be finite and nonnegative"))
}
fn value<T: Serialize>(r: Result<T, SdkError>) -> Result<Value, SdkError> {
    serde_json::to_value(r?).map_err(|e| SdkError::invalid(e.to_string()))
}
impl Call {
    pub async fn run(self, c: Client) -> Result<Value, SdkError> {
        use Call::*;
        match self {
            Discover {} => value(c.discover().await),
            Describe { robot_id } => value(c.describe(robot_id).await),
            ReadState { robot_id } => value(c.read_state(robot_id).await),
            OpenSession { robot_id, resource } => value(c.open_session(robot_id, resource).await),
            Claim { session } => value(c.claim(&session).await),
            Heartbeat { session, sequence } => value(c.heartbeat(&session, sequence).await),
            GetSession {
                robot_id,
                session_id,
            } => value(c.get_session(robot_id, session_id).await),
            ReleaseSession { session } => value(c.release_session(&session).await),
            SubmitMoveTo {
                session,
                request_id,
                definition_version,
                motion,
            } => value(
                c.submit_move_to(&session, request_id, definition_version, motion)
                    .await,
            ),
            LookupSubmission {
                robot_id,
                request_id,
            } => value(c.lookup_submission(robot_id, request_id).await),
            GetTask { handle } => value(c.get_task(&handle).await),
            RequestCancel {
                handle,
                cancel_request_id,
            } => value(c.request_cancel(&handle, cancel_request_id).await),
            Stop {
                robot_id,
                resource,
                stop_request_id,
            } => value(c.stop(robot_id, resource, stop_request_id).await),
            GetStop { handle } => value(c.get_stop(&handle).await),
            Rearm {
                robot_id,
                resource,
                expected_epoch,
                reason,
            } => Ok(Value::from(
                c.rearm(robot_id, resource, expected_epoch, reason).await?.0,
            )),
            WaitTask { handle, timeout_s } => {
                value(c.wait_task(handle, duration(timeout_s)?).await)
            }
            WaitStopped { target, timeout_s } => {
                value(c.wait_stopped(target, duration(timeout_s)?).await)
            }
            Close { timeout_s } => value(Ok(c.close(duration(timeout_s)?).await)),
        }
    }
}
