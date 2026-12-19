use super::*;
use native::{CaptureAdmission, CaptureCancellation, CaptureCommand};
use std::time::Instant;

fn elapsed(start: Instant) -> u64 {
    start.elapsed().as_millis() as u64
}

fn report_error(code: BridgeErrorCode) -> BridgeResult {
    BridgeResult::Error {
        code,
        block_reason: None,
    }
}

fn rpc_failure(command: &mut CaptureCommand, error: &connectrpc::ConnectError) -> BridgeErrorCode {
    command.error_id = error
        .message
        .as_deref()
        .and_then(|s| s.strip_prefix("operation failed; error_id="))
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .map(|id| id.to_string());
    if is_uncertain_connect_error(error) {
        BridgeErrorCode::Unconfirmed
    } else {
        match error.code {
            connectrpc::ErrorCode::NotFound => BridgeErrorCode::NotFound,
            connectrpc::ErrorCode::InvalidArgument => BridgeErrorCode::InvalidRequest,
            connectrpc::ErrorCode::AlreadyExists
            | connectrpc::ErrorCode::Aborted
            | connectrpc::ErrorCode::FailedPrecondition => BridgeErrorCode::Conflict,
            _ => BridgeErrorCode::Failed,
        }
    }
}

fn new_command(command_id: String) -> CaptureCommand {
    CaptureCommand {
        command_id,
        admission: CaptureAdmission::Unsent,
        source_ms: None,
        submit_ms: None,
        start_ms: None,
        cancel_ms: None,
        cancellation: None,
        error: None,
        error_id: None,
    }
}

fn matches_job(job: &Job, command: &CaptureCommand, source: &Source) -> bool {
    job.command_id == command.command_id
        && job.source_id == source.id
        && job.provider_id == source.provider
}

impl BridgeRuntime {
    pub(super) async fn handle_submit_capture(
        &self,
        target_node_id: &str,
        route_mode: Option<&str>,
        capture: trove_browser_contract::Capture,
        command_ids: Vec<String>,
    ) -> BridgeResult {
        let origin = Instant::now();
        let Ok(received_at_ms) = unix_ms() else {
            return report_error(BridgeErrorCode::Failed);
        };
        let (target, plugins, route) = if target_node_id == self.local_node_id {
            if self.local_workspace_id().is_none() {
                return report_error(BridgeErrorCode::InvalidRequest);
            }
            (
                ExternalTarget::Local,
                self.management.plugins().await,
                route_choice_from_mode(route_mode, &self.local_destination.route),
            )
        } else {
            let Some(remote) = self.remotes.iter().find(|r| r.node_id == target_node_id) else {
                return report_error(BridgeErrorCode::NotFound);
            };
            if Self::remote_workspace_id(remote).is_none() {
                return report_error(BridgeErrorCode::InvalidRequest);
            }
            let Ok(Ok(plugins)) =
                tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_plugins(Empty::default())).await
            else {
                return report_error(BridgeErrorCode::NodeOffline);
            };
            (
                ExternalTarget::Remote(remote),
                plugins.into_owned(),
                route_choice_from_mode(
                    route_mode.or(remote.default_route_mode.as_deref()),
                    &RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                ),
            )
        };
        let plugins = plugin_map(&plugins.plugins);
        if !plugins.contains_key(&format!("trove.{}", capture.provider)) {
            return report_error(BridgeErrorCode::MissingPlugin);
        }
        let Ok(planned) = dispatch::plan_capture(&capture, &plugins, received_at_ms) else {
            return report_error(BridgeErrorCode::InvalidRequest);
        };
        if planned.is_empty() || planned.len() != command_ids.len() {
            return report_error(BridgeErrorCode::InvalidRequest);
        }
        let artifact_digest = planned
            .first()
            .map(|item| blake3::hash(item.artifact.as_bytes()).to_hex().to_string());
        let plan_ms = elapsed(origin);
        let mut commands: Vec<_> = command_ids.into_iter().map(new_command).collect();
        let mut executions = Vec::new();
        let expires = capture.expires_at_ms;
        let capture_id = capture.capture_id.clone();
        drop(capture);
        for (item, cmd) in planned.into_iter().zip(&mut commands) {
            let outcome = self.admit_command(target, &route, item, cmd, expires).await;
            match outcome {
                Ok(Some(exec)) => executions.push(exec),
                Ok(None) => {}
                Err(code) => {
                    cmd.error = Some(code);
                    if cmd.submit_ms.is_some() {
                        if code == BridgeErrorCode::Unconfirmed {
                            cmd.admission = CaptureAdmission::Unknown;
                        } else if cmd.start_ms.is_none() {
                            cmd.admission = CaptureAdmission::Rejected;
                        }
                    }
                    break;
                }
            }
        }
        if commands.iter().any(|c| c.error.is_some()) {
            // Local dispatch rolls back all admitted children. A remote failure
            // leaves earlier admissions alone and compensates the failed start.
            for cmd in &mut commands {
                if cmd.start_ms.is_none()
                    || (matches!(target, ExternalTarget::Remote(_)) && cmd.error.is_none())
                {
                    continue;
                }
                let started = Instant::now();
                let result = self
                    .handle_job_action(target_node_id, &cmd.command_id, BridgeJobAction::Cancel)
                    .await;
                cmd.cancel_ms = Some(elapsed(started));
                cmd.cancellation = Some(match result {
                    BridgeResult::JobUpdated { job } if job.command_id == cmd.command_id => {
                        match job.state {
                            BridgeJobState::Cancelled => CaptureCancellation::Cancelled,
                            BridgeJobState::Completed | BridgeJobState::Failed => {
                                CaptureCancellation::AlreadySettled
                            }
                            _ => CaptureCancellation::Unknown,
                        }
                    }
                    BridgeResult::Error {
                        code: BridgeErrorCode::Unconfirmed,
                        ..
                    } => CaptureCancellation::Unknown,
                    _ => CaptureCancellation::Failed,
                });
            }
            for exec in executions {
                let _ = exec.wait().await;
            }
        }
        // Management owns admitted executions. Dropping the observer cannot cancel them.
        BridgeResult::CaptureReport {
            target_node_id: target_node_id.to_owned(),
            capture_id,
            received_at_ms,
            plan_ms,
            elapsed_ms: elapsed(origin),
            artifact_digest,
            commands,
        }
    }

    async fn admit_command(
        &self,
        target: ExternalTarget<'_>,
        route: &RouteChoice,
        item: dispatch::DispatchItem,
        cmd: &mut CaptureCommand,
        expires: u64,
    ) -> std::result::Result<Option<trove_management::Execution>, BridgeErrorCode> {
        if unix_ms().map_or(true, |now| now >= expires) {
            return Err(BridgeErrorCode::Expired);
        }
        let timer = Instant::now();
        let (source, max_file_bytes) = match target {
            ExternalTarget::Local => (
                self.ensure_local_source(&item.plugin_id, &item.remote_id, &item.display_name)
                    .await,
                self.local_destination.max_file_bytes,
            ),
            ExternalTarget::Remote(remote) => (
                self.ensure_remote_source(
                    remote,
                    &item.plugin_id,
                    &item.remote_id,
                    &item.display_name,
                )
                .await,
                remote.max_file_bytes,
            ),
        };
        cmd.source_ms = Some(elapsed(timer));
        let source = source.map_err(|error| match error {
            Error::Core(error) => rpc_failure(cmd, &error),
            Error::Invalid("remote source mutation timed out") => BridgeErrorCode::Unconfirmed,
            _ => BridgeErrorCode::Failed,
        })?;
        if source.provider != item.plugin_id || source.remote_id != item.remote_id {
            return Err(BridgeErrorCode::Conflict);
        }
        if unix_ms().map_or(true, |now| now >= expires) {
            return Err(BridgeErrorCode::Expired);
        }
        let submit = Submit {
            start: Some(false),
            command_id: cmd.command_id.clone(),
            source_id: source.id.clone(),
            artifact: item.artifact,
            max_file_bytes,
            ..Default::default()
        };
        let timer = Instant::now();
        let submitted = match target {
            ExternalTarget::Local => self.management.submit(submit).await.map_err(|e| match e {
                trove_management::Error::Closed => BridgeErrorCode::Unconfirmed,
                trove_management::Error::Invalid(_) => BridgeErrorCode::InvalidRequest,
                trove_management::Error::Conflict => BridgeErrorCode::Conflict,
                _ => BridgeErrorCode::Failed,
            }),
            ExternalTarget::Remote(remote) => {
                match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.submit_job(submit)).await {
                    Ok(result) => result
                        .map(|j| j.into_owned())
                        .map_err(|e| rpc_failure(cmd, &e)),
                    Err(_) => Err(BridgeErrorCode::Unconfirmed),
                }
            }
        };
        cmd.submit_ms = Some(elapsed(timer));
        if !matches_job(&submitted?, cmd, &source) {
            return Err(BridgeErrorCode::Unconfirmed);
        }
        cmd.admission = CaptureAdmission::Submitted;
        let start = Start {
            command_id: cmd.command_id.clone(),
            anonymous: true,
            route: Some(route.clone()).into(),
            return_on_admission: true,
            captured_file: Some(CapturedFileInput {
                capture_v1_json: item.capture_bytes,
                media_id: item.remote_id,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        let timer = Instant::now();
        let started = match target {
            ExternalTarget::Local => {
                self.management
                    .start(start)
                    .await
                    .map(Some)
                    .map_err(|e| match e {
                        trove_management::Error::Invalid(_) => BridgeErrorCode::InvalidRequest,
                        trove_management::Error::Conflict => BridgeErrorCode::Conflict,
                        _ => BridgeErrorCode::Failed,
                    })
            }
            ExternalTarget::Remote(remote) => {
                match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.start_job(start)).await {
                    Ok(Ok(job)) => matches_job(&job.into_owned(), cmd, &source)
                        .then_some(None)
                        .ok_or(BridgeErrorCode::Unconfirmed),
                    Ok(Err(e)) => Err(rpc_failure(cmd, &e)),
                    _ => Err(BridgeErrorCode::Unconfirmed),
                }
            }
        };
        cmd.start_ms = Some(elapsed(timer));
        let execution = started?;
        let target_node_id = match target {
            ExternalTarget::Local => self.local_node_id.as_str(),
            ExternalTarget::Remote(remote) => remote.node_id.as_str(),
        };
        self.observations
            .mark_capture_command(target_node_id, &cmd.command_id);
        cmd.admission = CaptureAdmission::Admitted;
        Ok(execution)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_identity_and_error_projection_do_not_trust_remote_text() {
        let mut command = new_command(uuid::Uuid::now_v7().to_string());
        let source = Source {
            id: "source".into(),
            provider: "trove.example".into(),
            ..Default::default()
        };
        let mut job = Job {
            command_id: command.command_id.clone(),
            source_id: source.id.clone(),
            provider_id: source.provider.clone(),
            ..Default::default()
        };
        assert!(matches_job(&job, &command, &source));
        job.provider_id = "trove.other".into();
        assert!(!matches_job(&job, &command, &source));
        let id = uuid::Uuid::now_v7().to_string();
        let error =
            connectrpc::ConnectError::unavailable(format!("operation failed; error_id={id}"));
        assert_eq!(
            rpc_failure(&mut command, &error),
            BridgeErrorCode::Unconfirmed
        );
        assert_eq!(command.error_id.as_deref(), Some(id.as_str()));
        let error = connectrpc::ConnectError::invalid_argument("private response");
        assert_eq!(
            rpc_failure(&mut command, &error),
            BridgeErrorCode::InvalidRequest
        );
        assert!(command.error_id.is_none());
        assert!(!serde_json::to_string(&command).unwrap().contains("private"));
    }
}
