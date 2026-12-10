use super::*;
impl Client {
    pub async fn submit_move_to(
        &self,
        session: &Session,
        request_id: RequestId,
        definition_version: String,
        motion: MoveTo,
    ) -> Result<Submission, SdkError> {
        if !session.claimed {
            return Err(SdkError::new(
                "NO_CONTROL",
                "authorization",
                "session has no motion claim",
            ));
        }
        let operation = Operation::SubmitMoveTo {
            session_id: session.session_id.clone(),
            control_epoch: session.control_epoch,
            request_id: request_id.clone(),
            definition_version,
            resource: session.resource.clone(),
            motion,
        };
        match self.rpc(Some(session.robot_id.clone()), operation).await {
            Err(e) if e.submission == SubmissionState::Unknown && e.code != "INTERNAL_ERROR" => {
                Ok(Submission::Unknown(request_id))
            }
            result => result,
        }
    }
    pub async fn lookup_submission(
        &self,
        robot_id: RobotId,
        request_id: RequestId,
    ) -> Result<SubmissionLookup, SdkError> {
        self.rpc(Some(robot_id), Operation::LookupSubmission { request_id })
            .await
    }
    pub async fn get_task(&self, handle: &TaskHandle) -> Result<TaskSnapshot, SdkError> {
        let s: TaskSnapshot = self
            .rpc(
                Some(handle.robot_id.clone()),
                Operation::GetTask {
                    task_id: handle.task_id.clone(),
                },
            )
            .await?;
        s.validate()?;
        if &s.handle != handle {
            return Err(protocol("task identity mismatch"));
        }
        Ok(s)
    }
    pub async fn request_cancel(
        &self,
        handle: &TaskHandle,
        cancel_request_id: CancelRequestId,
    ) -> Result<TaskSnapshot, SdkError> {
        self.rpc(
            Some(handle.robot_id.clone()),
            Operation::RequestCancel {
                task_id: handle.task_id.clone(),
                service_epoch: handle.service_epoch.clone(),
                cancel_request_id,
            },
        )
        .await
    }
    pub async fn stop(
        &self,
        robot_id: RobotId,
        resource: Resource,
        stop_request_id: StopRequestId,
    ) -> Result<StopHandle, SdkError> {
        let h: StopHandle = self
            .rpc(
                Some(robot_id.clone()),
                Operation::Stop {
                    resource: resource.clone(),
                    stop_request_id: stop_request_id.clone(),
                },
            )
            .await?;
        if h.robot_id != robot_id || h.resource != resource || h.stop_request_id != stop_request_id
        {
            return Err(protocol("stop identity mismatch"));
        }
        Ok(h)
    }
    pub async fn get_stop(&self, handle: &StopHandle) -> Result<StopSnapshot, SdkError> {
        let s: StopSnapshot = self
            .rpc(
                Some(handle.robot_id.clone()),
                Operation::GetStop {
                    stop_request_id: handle.stop_request_id.clone(),
                },
            )
            .await?;
        if &s.handle != handle || s.stop_status == StopStatus::NotExecuted {
            return Err(protocol("invalid stop snapshot"));
        }
        Ok(s)
    }
    pub async fn wait_task(
        &self,
        handle: TaskHandle,
        timeout: Duration,
    ) -> Result<TaskSnapshot, SdkError> {
        tokio::time::timeout(timeout, async {
            loop {
                let snapshot = self.get_task(&handle).await?;
                if snapshot.phase.is_terminal() {
                    return Ok(snapshot);
                }
                tokio::time::sleep(self.inner.options.poll_interval).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let mut error = wait_timeout();
            error.submission = SubmissionState::Accepted;
            error.task_id = Some(handle.task_id.clone());
            Err(error)
        })
    }
    pub async fn wait_stopped(
        &self,
        target: StopTarget,
        timeout: Duration,
    ) -> Result<StopOutcome, SdkError> {
        tokio::time::timeout(timeout, async {
            loop {
                match &target {
                    StopTarget::Task(handle) => {
                        let s = self.get_task(handle).await?;
                        match (s.stop_status, s.evidence) {
                            (StopStatus::NotExecuted, Some(Evidence::NotExecuted(e)))
                                if e.task_id == handle.task_id
                                    && e.control_epoch == s.control_epoch
                                    && e.dispatch_fenced =>
                            {
                                return Ok(StopOutcome::NotExecuted(e))
                            }
                            (StopStatus::Confirmed, Some(Evidence::Stopped(e)))
                                if e.robot_id == handle.robot_id
                                    && e.control_epoch == s.control_epoch =>
                            {
                                return Ok(StopOutcome::Confirmed(e))
                            }
                            (StopStatus::NotExecuted | StopStatus::Confirmed, _) => {
                                return Err(protocol("missing or mismatched stop evidence"))
                            }
                            _ => {}
                        }
                    }
                    StopTarget::Stop(handle) => {
                        let s = self.get_stop(handle).await?;
                        if s.stop_status == StopStatus::Confirmed {
                            let e = s
                                .evidence
                                .ok_or_else(|| protocol("missing stop evidence"))?;
                            if e.robot_id != handle.robot_id
                                || e.resource != handle.resource
                                || e.control_epoch != handle.control_epoch
                            {
                                return Err(protocol("stop evidence identity mismatch"));
                            }
                            return Ok(StopOutcome::Confirmed(e));
                        }
                    }
                }
                tokio::time::sleep(self.inner.options.poll_interval).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let mut error = wait_timeout();
            error.submission = SubmissionState::Accepted;
            if let StopTarget::Task(handle) = &target {
                error.task_id = Some(handle.task_id.clone());
            }
            Err(error)
        })
    }
}
