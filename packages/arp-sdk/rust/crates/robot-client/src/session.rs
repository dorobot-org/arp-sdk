use super::*;
impl Client {
    pub async fn open_session(
        &self,
        robot_id: RobotId,
        resource: Resource,
    ) -> Result<Session, SdkError> {
        let session: Session = self
            .rpc(
                Some(robot_id.clone()),
                Operation::OpenSession {
                    resource: resource.clone(),
                },
            )
            .await?;
        if session.robot_id != robot_id
            || session.resource != resource
            || session.heartbeat_interval_ns.0 == 0
        {
            return Err(protocol("invalid session identity or heartbeat interval"));
        }
        self.ensure_usable()?;
        let weak = Arc::downgrade(&self.inner);
        let owned = session.clone();
        let heartbeat = self
            .inner
            .io
            .spawn(async move {
                let mut sequence = 0_u64;
                loop {
                    tokio::time::sleep(Duration::from_nanos(owned.heartbeat_interval_ns.0)).await;
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    let client = Client {
                        inner,
                        _owner: None,
                    };
                    if client.ensure_usable().is_err() {
                        break;
                    }
                    let Some(next) = sequence.checked_add(1) else {
                        break;
                    };
                    sequence = next;
                    let result: Result<SessionSnapshot, _> = client
                        .rpc(
                            Some(owned.robot_id.clone()),
                            Operation::Heartbeat {
                                session_id: owned.session_id.clone(),
                                sequence: U64(sequence),
                            },
                        )
                        .await;
                    if result.is_err() {
                        break;
                    }
                }
            })
            .abort_handle();
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                session.session_id.clone(),
                OwnedSession {
                    session: session.clone(),
                    heartbeat,
                },
            );
        Ok(session)
    }
    pub async fn claim(&self, session: &Session) -> Result<Session, SdkError> {
        let claimed: Session = self
            .rpc(
                Some(session.robot_id.clone()),
                Operation::Claim {
                    session_id: session.session_id.clone(),
                    resource: session.resource.clone(),
                },
            )
            .await?;
        if claimed.session_id != session.session_id
            || claimed.robot_id != session.robot_id
            || claimed.resource != session.resource
            || !claimed.claimed
        {
            return Err(protocol("invalid claim response"));
        }
        if let Some(owned) = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&session.session_id)
        {
            owned.session = claimed.clone();
        }
        Ok(claimed)
    }
    pub async fn heartbeat(
        &self,
        session: &Session,
        sequence: U64,
    ) -> Result<SessionSnapshot, SdkError> {
        self.rpc(
            Some(session.robot_id.clone()),
            Operation::Heartbeat {
                session_id: session.session_id.clone(),
                sequence,
            },
        )
        .await
    }
    pub async fn get_session(
        &self,
        robot_id: RobotId,
        session_id: SessionId,
    ) -> Result<SessionSnapshot, SdkError> {
        self.rpc(Some(robot_id), Operation::GetSession { session_id })
            .await
    }
    pub async fn release_session(&self, session: &Session) -> Result<SessionSnapshot, SdkError> {
        self.check_process()?;
        if let Some(owned) = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&session.session_id)
        {
            owned.heartbeat.abort();
        }
        self.rpc(
            Some(session.robot_id.clone()),
            Operation::ReleaseSession {
                session_id: session.session_id.clone(),
            },
        )
        .await
    }
    pub async fn close(&self, timeout: Duration) -> CloseResult {
        // Never touch inherited Rust locks in a fork child. Binding raises first.
        if self.check_process().is_err() {
            return CloseResult {
                local_closed: false,
                release_outcomes: vec![],
            };
        }
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return self
                .inner
                .close_result
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or(CloseResult {
                    local_closed: true,
                    release_outcomes: vec![],
                });
        }
        let sessions: Vec<Session> = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, s)| {
                s.heartbeat.abort();
                s.session
            })
            .collect();
        self.inner.shutdown.notify_waiters();
        let deadline = Instant::now() + timeout;
        let mut result = CloseResult {
            local_closed: true,
            release_outcomes: sessions
                .iter()
                .map(|s| ReleaseOutcome {
                    session_id: s.session_id.clone(),
                    acknowledged: false,
                    stop_handle: None,
                })
                .collect(),
        };
        *self
            .inner
            .close_result
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(result.clone());
        for (session, outcome) in sessions.iter().zip(result.release_outcomes.iter_mut()) {
            let response = tokio::time::timeout_at(
                deadline,
                self.rpc_inner::<SessionSnapshot>(
                    Some(session.robot_id.clone()),
                    Operation::ReleaseSession {
                        session_id: session.session_id.clone(),
                    },
                    true,
                ),
            )
            .await;
            if let Ok(Ok(s)) = response {
                if s.session.session_id == session.session_id
                    && s.session.robot_id == session.robot_id
                    && s.released
                {
                    outcome.acknowledged = true;
                    outcome.stop_handle = s.stop_handle;
                }
            }
        }
        let _ = tokio::time::timeout_at(deadline, self.inner.transport.close()).await;
        *self
            .inner
            .close_result
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(result.clone());
        result
    }
}
