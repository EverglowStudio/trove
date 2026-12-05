use super::*;

pub(super) async fn observe<T>(
    client: &ManagementServiceClient<T>,
    command_id: String,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let key = JobKey {
        command_id,
        ..Default::default()
    };
    let mut stream = client.watch_job_progress(key.clone()).await?;
    let mut last = None;
    loop {
        let message = tokio::select! {
            message = stream.message() => message?,
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(|_| Failure::Local("无法监听中断"))?;
                return Err(Failure::Local("已停止观察；原任务继续执行"));
            }
        };
        let Some(message) = message else {
            break;
        };
        let snapshot = message.to_owned_message();
        write_progress(&mut io::stderr().lock(), &snapshot)?;
        last = Some(snapshot);
    }
    let last = last.ok_or(Failure::Local("进度流未返回状态"))?;
    if last.result.is_none() && last.state == TaskState::Unobserved {
        return output(&client.get_job(key).await?.into_owned());
    }
    output(&observed_result(last)?)
}

fn observed_result(snapshot: JobProgress) -> Result<Job, Failure> {
    // This payload is projected from the stream's original Completion<Job>.
    // A fresh command-ID lookup could select a later admitted execution.
    match snapshot.result {
        Some(job_progress::Result::Job(job)) => Ok(*job),
        Some(job_progress::Result::Failure(code)) => {
            let code = connectrpc::ErrorCode::from_grpc_code(code.to_i32() as u32)
                .ok_or(Failure::Local("进度流终态错误码无效"))?;
            let id = snapshot
                .error_id
                .ok_or(Failure::Local("进度流终态缺少原错误标识"))?;
            Err(
                connectrpc::ConnectError::new(code, format!("operation failed; error_id={id}"))
                    .into(),
            )
        }
        None => Err(Failure::Local("进度流提前结束；任务结果未知")),
    }
}

fn percentage(stage: &TaskStage) -> Option<f64> {
    if !matches!(
        stage.total_kind.as_known(),
        Some(TaskTotalKind::Exact | TaskTotalKind::Estimated)
    ) || !matches!(
        stage.unit.as_known(),
        Some(TaskUnit::Bytes | TaskUnit::Items | TaskUnit::MediaMicroseconds)
    ) || stage.stage_state == TaskStageState::Reused
    {
        return None;
    }
    let total = stage
        .total
        .filter(|total| *total != 0 && stage.completed <= *total)?;
    Some(stage.completed as f64 / total as f64 * 100.0)
}

fn write_stage(out: &mut impl Write, stage: &TaskStage) -> io::Result<()> {
    write!(
        out,
        " {:?}/{:?} {:?} completed={} total=",
        stage.phase, stage.unit, stage.stage_state, stage.completed
    )?;
    match stage.total {
        Some(total) => write!(out, "{total}"),
        None => write!(out, "unknown"),
    }?;
    write!(
        out,
        " {:?} stage={}",
        stage.total_kind, stage.stage_instance
    )?;
    if let Some(percent) = percentage(stage) {
        write!(out, " {percent:.1}%")?;
    }
    Ok(())
}

fn write_progress(out: &mut impl Write, snapshot: &JobProgress) -> Result<(), Failure> {
    let result = (|| -> io::Result<()> {
        // Debug quotes arbitrary identities; provider text/control characters
        // cannot become terminal instructions. Stage names are typed enums.
        write!(
            out,
            "task={:?}/{:?} node={:?} attempt={:?} target={:?} {:?} p12={:?}",
            snapshot.namespace,
            snapshot.command_id,
            snapshot.execution_node_id,
            snapshot.attempt,
            snapshot.target_key,
            snapshot.state,
            snapshot.p12_state
        )?;
        if let Some(stage) = snapshot.stage.as_option() {
            write_stage(out, stage)?;
        } else {
            write!(out, " stage=unknown")?;
        }
        if let Some(provider) = snapshot.provider.as_option() {
            write!(out, " provider={:?}", provider.availability)?;
        }
        if !snapshot.active_targets.is_empty() {
            write!(out, " active_targets={}", snapshot.active_targets.len())?;
        }
        writeln!(
            out,
            " received_bytes={} received_total={:?}",
            snapshot.received_bytes, snapshot.received_total
        )
    })();
    result.map_err(|_| Failure::Local("无法输出任务进度"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observed_result_preserves_the_original_job_json_and_failure_envelope() {
        let job = Job {
            command_id: uuid::Uuid::now_v7().to_string(),
            source_id: uuid::Uuid::now_v7().to_string(),
            state: "completed".into(),
            attempt: Some(3),
            revision: Some(7),
            targets: 2,
            published_files: 2,
            published_bytes: 123,
            ..Default::default()
        };
        let observed = observed_result(JobProgress {
            state: TaskState::Succeeded.into(),
            result: Some(job_progress::Result::Job(job.clone().into())),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            serde_json::to_vec(&observed).unwrap(),
            serde_json::to_vec(&job).unwrap()
        );

        let id = uuid::Uuid::now_v7().to_string();
        for code in [
            connectrpc::ErrorCode::Unavailable,
            connectrpc::ErrorCode::Unauthenticated,
            connectrpc::ErrorCode::Canceled,
            connectrpc::ErrorCode::Internal,
        ] {
            let error = observed_result(JobProgress {
                state: TaskState::Failed.into(),
                p12_state: IngestState::Succeeded.into(),
                durable_state: Some(DurableJobState::Completed.into()),
                result: Some(job_progress::Result::Failure(
                    (code.grpc_code() as i32).into(),
                )),
                error_id: Some(id.clone()),
                ..Default::default()
            })
            .unwrap_err();
            let Failure::Remote(error) = error else {
                panic!("the original failure must stay remote");
            };
            assert_eq!(error.code, code);
            assert_eq!(
                error.message,
                Some(format!("operation failed; error_id={id}"))
            );
        }
    }

    #[test]
    fn terminal_state_or_completed_row_without_original_result_is_not_success() {
        for state in [TaskState::Succeeded, TaskState::Failed, TaskState::Draining] {
            assert!(matches!(
                observed_result(JobProgress {
                    state: state.into(),
                    p12_state: IngestState::Succeeded.into(),
                    durable_state: Some(DurableJobState::Completed.into()),
                    ..Default::default()
                }),
                Err(Failure::Local(_))
            ));
        }
        for (code, error_id) in [(0, Some(uuid::Uuid::now_v7().to_string())), (13, None)] {
            assert!(matches!(
                observed_result(JobProgress {
                    result: Some(job_progress::Result::Failure(code.into())),
                    error_id,
                    ..Default::default()
                }),
                Err(Failure::Local(_))
            ));
        }
    }

    #[test]
    fn percentages_require_a_known_nonzero_stage_denominator() {
        let mut stage = TaskStage {
            phase: TaskPhase::SourceDownload.into(),
            unit: TaskUnit::Bytes.into(),
            total_kind: TaskTotalKind::Exact.into(),
            stage_state: TaskStageState::Running.into(),
            completed: 5,
            total: Some(10),
            stage_instance: 1,
            ..Default::default()
        };
        assert_eq!(percentage(&stage), Some(50.0));
        stage.total_kind = TaskTotalKind::Estimated.into();
        assert_eq!(percentage(&stage), Some(50.0));
        stage.total_kind = TaskTotalKind::Unknown.into();
        assert_eq!(percentage(&stage), None);
        stage.total_kind = TaskTotalKind::Exact.into();
        for total in [None, Some(0), Some(4)] {
            stage.total = total;
            assert_eq!(percentage(&stage), None);
        }
        stage.total = Some(10);
        stage.stage_state = TaskStageState::Reused.into();
        assert_eq!(percentage(&stage), None);
        stage.stage_state = TaskStageState::Running.into();
        stage.unit = TaskUnit::None.into();
        assert_eq!(percentage(&stage), None);
    }

    #[test]
    fn observation_is_explicit_and_progress_does_not_write_final_json() {
        let cli = Cli::try_parse_from([
            "trove",
            "--socket",
            "/fixture.sock",
            "job",
            "observe",
            "command",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Job(JobCommand::Observe { .. })
        ));
        let snapshot = JobProgress {
            state: TaskState::Draining.into(),
            p12_state: IngestState::Succeeded.into(),
            command_id: "\u{1b}[31m\nidentity".into(),
            stage: Some(TaskStage {
                phase: TaskPhase::Transfer.into(),
                unit: TaskUnit::Bytes.into(),
                total_kind: TaskTotalKind::Exact.into(),
                total: Some(0),
                stage_state: TaskStageState::Reused.into(),
                ..Default::default()
            })
            .into(),
            received_bytes: 12,
            received_total: Some(12),
            ..Default::default()
        };
        let mut stderr = Vec::new();
        write_progress(&mut stderr, &snapshot).unwrap();
        let text = String::from_utf8(stderr).unwrap();
        assert!(text.contains("TASK_STATE_DRAINING"));
        assert!(text.contains("TASK_STAGE_STATE_REUSED"));
        assert!(!text.contains('%'));
        assert!(!text.contains('\u{1b}'));
        assert_eq!(text.lines().count(), 1);
        assert!(serde_json::from_str::<Job>(&text).is_err());
    }
}
