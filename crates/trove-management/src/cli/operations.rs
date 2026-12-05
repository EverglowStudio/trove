use super::*;
use std::collections::BTreeMap;

/// Generous upper bound for cursor pagination (256 * 128 = 32,768 entries);
/// any further pages are surfaced explicitly via `truncated` flags.
const MAX_PAGINATION_PAGES: usize = 256;
const MAX_ACTIVE_JOBS_INSPECTED: usize = 32;

#[derive(Args)]
pub(super) struct DigestArgs {
    #[arg(long, default_value = "", conflicts_with = "active")]
    after_subscription: String,
    #[arg(long, default_value = "", conflicts_with = "active")]
    after_account: String,
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(0..=128))]
    limit: u32,
    #[arg(long, help = "聚合在跑/排队作业、活跃目标、插件健康与三卷水位紧凑总览")]
    pub(super) active: bool,
    #[arg(
        long,
        requires = "active",
        help = "可选工作区 ID，用于补充订阅活跃命令状态"
    )]
    workspace: Option<String>,
}

impl From<DigestArgs> for StatusDigestRequest {
    fn from(args: DigestArgs) -> Self {
        Self {
            after_subscription: args.after_subscription,
            after_account: args.after_account,
            limit: args.limit,
            ..Default::default()
        }
    }
}

pub(super) fn job_target_filter(value: &str) -> Result<JobTargetFilter, &'static str> {
    match value {
        "all" => Ok(JobTargetFilter::All),
        "active" => Ok(JobTargetFilter::Active),
        "failed" => Ok(JobTargetFilter::Failed),
        _ => Err("过滤条件必须为 active、failed 或 all"),
    }
}

#[derive(Args)]
pub(super) struct LogArgs {
    #[arg(long, help = "含起点的 Unix 毫秒时间戳")]
    since_ms: Option<i64>,
    #[arg(long, help = "含终点的 Unix 毫秒时间戳")]
    until_ms: Option<i64>,
    #[arg(long, value_parser = log_level, value_name = "trace|debug|info|warn|error")]
    level: Option<LogLevel>,
    #[arg(long)]
    provider_id: Option<String>,
    #[arg(long)]
    subscription_id: Option<String>,
    #[arg(long)]
    job_id: Option<String>,
    #[arg(
        long,
        default_value = "",
        help = "从给定游标之后读取；tail 省略时只跟随新日志"
    )]
    after: String,
}

fn log_level(value: &str) -> Result<LogLevel, &'static str> {
    match value {
        "trace" => Ok(LogLevel::Trace),
        "debug" => Ok(LogLevel::Debug),
        "info" => Ok(LogLevel::Info),
        "warn" => Ok(LogLevel::Warn),
        "error" => Ok(LogLevel::Error),
        _ => Err("日志级别必须为 trace、debug、info、warn 或 error"),
    }
}

impl LogArgs {
    pub fn into_filter_and_cursor(self) -> (HostLogFilter, String) {
        (
            HostLogFilter {
                since_ms: self.since_ms,
                until_ms: self.until_ms,
                level: self.level.map(Into::into),
                provider_id: self.provider_id,
                subscription_id: self.subscription_id,
                job_id: self.job_id,
                ..Default::default()
            },
            self.after,
        )
    }
}

pub(super) async fn tail<T>(
    client: &ManagementServiceClient<T>,
    args: LogArgs,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let (filter, after) = args.into_filter_and_cursor();
    let follow = async {
        let mut entries = client
            .tail_logs(TailLogsRequest {
                filter: Some(filter).into(),
                after,
                ..Default::default()
            })
            .await?;
        while let Some(entry) = entries.message().await? {
            output(&entry.to_owned_message())?;
        }
        Ok(())
    };
    tokio::select! {
        result = follow => result,
        signal = tokio::signal::ctrl_c() => signal.map_err(|_| Failure::Local("无法监听中断")),
    }
}

async fn collect_jobs_by_state<T>(
    client: &ManagementServiceClient<T>,
    state: &str,
) -> Result<(Vec<Job>, bool), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let mut jobs = Vec::new();
    let mut after = String::new();
    let mut truncated = false;
    for _ in 0..MAX_PAGINATION_PAGES {
        let page = client
            .list_jobs(JobPage {
                after: after.clone(),
                limit: 128,
                state: Some(state.to_owned()),
                ..Default::default()
            })
            .await?
            .into_owned();
        jobs.extend(page.jobs);
        if page.next.is_empty() {
            truncated = false;
            break;
        }
        if page.next == after {
            truncated = true;
            break;
        }
        after = page.next;
        truncated = true;
    }
    Ok((jobs, truncated))
}

fn phase_label(phase: buffa::EnumValue<TaskPhase>) -> &'static str {
    match phase.as_known() {
        Some(TaskPhase::Queued) => "queued",
        Some(TaskPhase::Discover) => "discover",
        Some(TaskPhase::Resolve) => "resolve",
        Some(TaskPhase::Probe) => "probe",
        Some(TaskPhase::SourceDownload) => "source_download",
        Some(TaskPhase::Remux) => "remux",
        Some(TaskPhase::Transcode) => "transcode",
        Some(TaskPhase::Transfer) => "transfer",
        Some(TaskPhase::Verify) => "verify",
        Some(TaskPhase::Seal) => "seal",
        Some(TaskPhase::Publish) => "publish",
        Some(TaskPhase::Cleanup) => "cleanup",
        Some(TaskPhase::Done) => "done",
        Some(TaskPhase::Paused) => "paused",
        Some(TaskPhase::Cancelled) => "cancelled",
        Some(TaskPhase::Failed) => "failed",
        Some(TaskPhase::Unspecified) | None => "unknown",
    }
}

fn volume_json(
    available: Option<u64>,
    total: Option<u64>,
    extra: serde_json::Map<String, serde_json::Value>,
) -> serde_json::Value {
    let mut map = extra;
    match (available, total) {
        (Some(available_bytes), Some(total_bytes)) => {
            map.insert("state".into(), serde_json::json!("observed"));
            map.insert("available_bytes".into(), serde_json::json!(available_bytes));
            map.insert("total_bytes".into(), serde_json::json!(total_bytes));
        }
        _ => {
            map.insert("state".into(), serde_json::json!("unobserved"));
        }
    }
    serde_json::Value::Object(map)
}

fn format_plugin(plugin: &Plugin) -> serde_json::Value {
    let cache_stats = match plugin.cache_stats.as_option() {
        Some(stats) => serde_json::json!({
            "cache_hits": stats.cache_hits,
            "cache_misses": stats.cache_misses,
            "cache_evictions": stats.cache_evictions,
            "cold_rebuilds": stats.cold_rebuilds,
            "cache_entries": stats.cache_entries,
            "cache_bytes": stats.cache_bytes,
        }),
        None => serde_json::json!("unobserved"),
    };
    serde_json::json!({
        "plugin_id": plugin.plugin_id,
        "artifact": plugin.artifact,
        "instance_id": plugin.instance_id,
        "healthy": plugin.healthy,
        "quarantined": plugin.quarantined,
        "restart_count": plugin.restart_count,
        "last_failure_label": plugin.last_failure_label,
        "cache_stats": cache_stats,
    })
}

fn format_storage(storage: &HostStorageDigest) -> serde_json::Value {
    let mut cas_extra = serde_json::Map::new();
    cas_extra.insert(
        "ready_bytes".into(),
        serde_json::json!(storage.cas_ready_bytes),
    );

    let mut scratch_extra = serde_json::Map::new();
    if let Some(used_bytes) = storage.scratch_volume_used_bytes {
        scratch_extra.insert("used_bytes".into(), serde_json::json!(used_bytes));
    }

    let mut db_extra = serde_json::Map::new();
    db_extra.insert(
        "database_bytes".into(),
        serde_json::json!(storage.database_bytes),
    );

    serde_json::json!({
        "cas": volume_json(
            storage.cas_volume_available_bytes,
            storage.cas_volume_total_bytes,
            cas_extra,
        ),
        "scratch": volume_json(
            storage.scratch_volume_available_bytes,
            storage.scratch_volume_total_bytes,
            scratch_extra,
        ),
        "database": volume_json(
            storage.database_volume_available_bytes,
            storage.database_volume_total_bytes,
            db_extra,
        ),
        "load_one_minute": storage.load_one_minute,
    })
}

fn stage_state_label(state: buffa::EnumValue<TaskStageState>) -> Option<&'static str> {
    match state.as_known() {
        Some(TaskStageState::Running) => Some("active"),
        Some(TaskStageState::Finished) => Some("completed"),
        Some(TaskStageState::Reused) => Some("reused"),
        Some(TaskStageState::Unspecified) | None => None,
    }
}

/// Format one running/queued job for `trove status-digest --active`.
/// Live download slots come strictly from `JobProgress.active_targets` (keyed by
/// `target_key`, never filenames); unfinished DB target rows stay distinct and
/// belong only to explicit `trove job targets` responses.
fn format_active_job(job: &Job, progress: Option<&JobProgress>) -> serde_json::Value {
    let active_targets: Vec<_> = progress
        .map(|progress| {
            progress
                .active_targets
                .iter()
                .map(|active| {
                    let stage = active.stage.as_option();
                    serde_json::json!({
                        "target_key": active.target_key,
                        "phase": stage.map(|s| phase_label(s.phase)).unwrap_or("active"),
                        "stage_state": stage.and_then(|s| stage_state_label(s.stage_state)),
                        "completed": stage.map(|s| s.completed).unwrap_or(0),
                        "total": stage.and_then(|s| s.total),
                        "received_bytes": active.received_bytes,
                        "received_total": active.received_total,
                        "duration_ms": active.duration_ms,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let lifetime_publish_ratio = (job.bytes_done_total > 0)
        .then(|| job.published_bytes as f64 / job.bytes_done_total as f64);
    let total_files = if job.files_known > 0 {
        job.files_known
    } else {
        job.targets
    };
    let unfinished_files = total_files.saturating_sub(job.published_files);
    serde_json::json!({
        "command_id": job.command_id,
        "source_id": job.source_id,
        "provider_id": job.provider_id,
        "state": job.state,
        "phase": progress.map(|p| phase_label(p.phase)).unwrap_or(job.state.as_str()),
        "published_files": job.published_files,
        "unfinished_files": unfinished_files,
        "total_files": total_files,
        "targets": job.targets,
        "files_known": job.files_known,
        "files_without_size": job.files_without_size,
        "directories_pending": job.directories_pending,
        "confirmed_skips": job.confirmed_skips,
        "published_bytes": job.published_bytes,
        "bytes_done_total": job.bytes_done_total,
        "bytes_retried": job.bytes_retried,
        "known_bytes": job.known_bytes,
        "lifetime_publish_ratio": lifetime_publish_ratio,
        "percent": progress.and_then(|p| p.percent),
        "active_targets": active_targets,
    })
}

fn format_workload(
    workload: &WorkloadDigest,
    active_published_bytes: u64,
    active_bytes_done_total: u64,
    active_bytes_retried: u64,
) -> serde_json::Value {
    let lifetime_publish_ratio = (active_bytes_done_total > 0)
        .then(|| active_published_bytes as f64 / active_bytes_done_total as f64);
    // Single-snapshot digest has no matched delta interval for publication rate;
    // never fabricate a rate by multiplying current transfer rate by lifetime ratio.
    serde_json::json!({
        "active_jobs": workload.active_jobs,
        "queued_jobs": workload.queued_jobs,
        "registered_providers": workload.registered_providers,
        "transfer_bytes_per_second": workload.received_bytes_per_second,
        "effective_publish_bytes_per_second": "unobserved",
        "lifetime_publish_ratio": lifetime_publish_ratio,
        "active_published_bytes": active_published_bytes,
        "active_bytes_done_total": active_bytes_done_total,
        "active_bytes_retried": active_bytes_retried,
    })
}

pub(super) async fn active_digest<T>(
    client: &ManagementServiceClient<T>,
    args: DigestArgs,
    default_workspace: Option<String>,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let first_digest = client
        .get_status_digest(StatusDigestRequest {
            limit: 128,
            ..Default::default()
        })
        .await?
        .into_owned();
    let mut subscriptions = first_digest.subscriptions;
    let mut after_subscription = first_digest.next_subscription;
    let mut subscriptions_truncated = !after_subscription.is_empty();
    for _ in 1..MAX_PAGINATION_PAGES {
        if after_subscription.is_empty() {
            subscriptions_truncated = false;
            break;
        }
        let prev = after_subscription.clone();
        let page = client
            .get_status_digest(StatusDigestRequest {
                after_subscription,
                limit: 128,
                ..Default::default()
            })
            .await?
            .into_owned();
        subscriptions.extend(page.subscriptions);
        if page.next_subscription.is_empty() {
            subscriptions_truncated = false;
            break;
        }
        if page.next_subscription == prev {
            subscriptions_truncated = true;
            break;
        }
        after_subscription = page.next_subscription;
        subscriptions_truncated = true;
    }

    let (running_jobs, running_truncated) = collect_jobs_by_state(client, "running").await?;
    let (queued_jobs, queued_truncated) = collect_jobs_by_state(client, "pending").await?;
    let plugins = client.list_plugins(Empty::default()).await?.into_owned();

    // Optional workspace enrichment correlates subscriptions with active_command_id
    // across all pages rather than silently stopping after page 4.
    let mut active_sub_commands = BTreeMap::<String, Option<String>>::new();
    let mut workspace_subscriptions_truncated = false;
    let selected_workspace = args
        .workspace
        .or(default_workspace)
        .filter(|value| !value.is_empty());
    if let Some(workspace_id) = selected_workspace {
        let mut after = String::new();
        for _ in 0..MAX_PAGINATION_PAGES {
            let Ok(page) = client
                .list_subscriptions(ListSubscriptionsRequest {
                    workspace_id: workspace_id.clone(),
                    after: after.clone(),
                    limit: 128,
                    ..Default::default()
                })
                .await
            else {
                workspace_subscriptions_truncated = true;
                break;
            };
            let page = page.into_owned();
            for entry in page.entries {
                if let Some(key) = entry.key.as_option() {
                    let active_cmd = entry
                        .runtime
                        .as_option()
                        .and_then(|runtime| runtime.active_command_id.clone());
                    active_sub_commands.insert(key.item_id.clone(), active_cmd);
                }
            }
            if page.next.is_empty() {
                workspace_subscriptions_truncated = false;
                break;
            }
            if page.next == after {
                workspace_subscriptions_truncated = true;
                break;
            }
            after = page.next;
            workspace_subscriptions_truncated = true;
        }
    }

    let mut running_rows = Vec::with_capacity(running_jobs.len());
    let mut active_published_bytes = 0u64;
    let mut active_bytes_done_total = 0u64;
    let mut active_bytes_retried = 0u64;
    for (index, job) in running_jobs.iter().enumerate() {
        active_published_bytes = active_published_bytes.saturating_add(job.published_bytes);
        active_bytes_done_total = active_bytes_done_total.saturating_add(job.bytes_done_total);
        active_bytes_retried = active_bytes_retried.saturating_add(job.bytes_retried);
        let progress = if index < MAX_ACTIVE_JOBS_INSPECTED {
            client
                .get_job_progress(JobKey {
                    command_id: job.command_id.clone(),
                    ..Default::default()
                })
                .await
                .ok()
                .map(|response| response.into_owned())
        } else {
            None
        };
        running_rows.push(format_active_job(job, progress.as_ref()));
    }

    let queued_rows: Vec<_> = queued_jobs
        .iter()
        .map(|job| format_active_job(job, None))
        .collect();

    let active_source_ids: std::collections::BTreeSet<&str> = running_jobs
        .iter()
        .chain(queued_jobs.iter())
        .map(|job| job.source_id.as_str())
        .collect();
    let subscription_rows: Vec<_> = subscriptions
        .iter()
        .filter(|sub| {
            active_source_ids.contains(sub.subscription_id.as_str())
                || active_sub_commands
                    .get(&sub.subscription_id)
                    .is_some_and(Option::is_some)
                || sub.backfill_pending > 0
                || sub.paused_for_credentials
                || sub.last_error.is_some()
        })
        .map(|sub| {
            serde_json::json!({
                "subscription_id": sub.subscription_id,
                "provider_id": sub.provider_id,
                "active_command_id": active_sub_commands.get(&sub.subscription_id).cloned().flatten(),
                "last_run_at_ms": sub.last_run_at_ms,
                "next_run_at_ms": sub.next_run_at_ms,
                "paused_for_credentials": sub.paused_for_credentials,
                "backfill_pending": sub.backfill_pending,
                "backfill_completed": sub.backfill_completed,
                "last_error": sub.last_error,
                "last_diagnostic_label": sub.last_diagnostic_label,
            })
        })
        .collect();

    let summary = serde_json::json!({
        "workload": format_workload(
            &first_digest.workload,
            active_published_bytes,
            active_bytes_done_total,
            active_bytes_retried,
        ),
        "routes": {
            "generation": first_digest.routes.generation,
            "direct_enabled": first_digest.routes.direct_enabled,
            "enabled_nodes": first_digest.routes.enabled_nodes,
            "total_nodes": first_digest.routes.total_nodes,
            "active_leases": first_digest.routes.active_leases,
            "queued_leases": first_digest.routes.queued_leases,
            "closed": first_digest.routes.closed,
            "failed": first_digest.routes.failed,
        },
        "volumes": format_storage(&first_digest.storage),
        "plugins": plugins.plugins.iter().map(format_plugin).collect::<Vec<_>>(),
        "subscriptions": subscription_rows,
        "running_jobs": running_rows,
        "queued_jobs": queued_rows,
        "truncated": {
            "subscriptions": subscriptions_truncated || workspace_subscriptions_truncated,
            "running_jobs": running_truncated,
            "queued_jobs": queued_truncated,
            "active_job_progress": running_jobs.len() > MAX_ACTIVE_JOBS_INSPECTED,
        },
    });
    output(&summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_query_preserves_all_filters_cursor_and_tail_flag() {
        let cli = Cli::try_parse_from([
            "trove",
            "--socket",
            "fixture.sock",
            "logs",
            "query",
            "--since-ms",
            "3",
            "--until-ms",
            "5",
            "--level",
            "warn",
            "--provider-id",
            "example",
            "--subscription-id",
            "subscription",
            "--job-id",
            "job",
            "--after",
            "opaque",
            "--limit",
            "1",
            "--tail",
        ])
        .unwrap();
        let Command::Logs(LogCommand::Query {
            filters,
            limit,
            tail,
        }) = cli.command
        else {
            panic!("expected log query")
        };
        let (filter, after) = filters.into_filter_and_cursor();
        assert_eq!((after.as_str(), limit, tail), ("opaque", 1, true));
        assert_eq!((filter.since_ms, filter.until_ms), (Some(3), Some(5)));
        assert_eq!(
            filter.level.and_then(|level| level.as_known()),
            Some(LogLevel::Warn)
        );
        assert_eq!(filter.provider_id.as_deref(), Some("example"));
        assert_eq!(filter.subscription_id.as_deref(), Some("subscription"));
        assert_eq!(filter.job_id.as_deref(), Some("job"));
    }

    #[test]
    fn job_list_and_targets_and_active_digest_flags_parse() {
        let list = Cli::try_parse_from([
            "trove",
            "--socket",
            "fixture.sock",
            "job",
            "list",
            "--state",
            "running",
            "--provider",
            "provider.example",
            "--limit",
            "16",
        ])
        .unwrap();
        let Command::Job(JobCommand::List {
            state,
            provider,
            limit,
            ..
        }) = list.command
        else {
            panic!("expected job list")
        };
        assert_eq!(state.as_deref(), Some("running"));
        assert_eq!(provider.as_deref(), Some("provider.example"));
        assert_eq!(limit, 16);

        let targets = Cli::try_parse_from([
            "trove",
            "--socket",
            "fixture.sock",
            "job",
            "targets",
            "01900000-0000-7000-8000-000000000001",
            "--filter",
            "active",
            "--limit",
            "64",
            "--after",
            "a".repeat(64).as_str(),
        ])
        .unwrap();
        let Command::Job(JobCommand::Targets {
            command_id,
            filter,
            limit,
            after,
        }) = targets.command
        else {
            panic!("expected job targets")
        };
        assert_eq!(command_id, "01900000-0000-7000-8000-000000000001");
        assert_eq!(filter, JobTargetFilter::Active);
        assert_eq!(limit, 64);
        assert_eq!(after.len(), 64);

        let digest = Cli::try_parse_from([
            "trove",
            "--socket",
            "fixture.sock",
            "status-digest",
            "--active",
        ])
        .unwrap();
        let Command::StatusDigest(args) = digest.command else {
            panic!("expected status-digest")
        };
        assert!(args.active);
    }

    #[test]
    fn unobserved_plugin_cache_stats_and_volumes_never_render_zero() {
        let plugin = Plugin {
            plugin_id: "provider.fixture".into(),
            artifact: "art-1".into(),
            instance_id: "inst-1".into(),
            healthy: true,
            quarantined: false,
            restart_count: 1,
            last_failure_label: Some("plugin.crashed".into()),
            cache_stats: None.into(),
            ..Default::default()
        };
        let rendered = format_plugin(&plugin);
        assert_eq!(rendered["cache_stats"], serde_json::json!("unobserved"));
        assert_eq!(rendered["healthy"], serde_json::json!(true));
        assert_eq!(rendered["quarantined"], serde_json::json!(false));
        assert_eq!(rendered["restart_count"], serde_json::json!(1));

        let storage = HostStorageDigest {
            database_bytes: 1024,
            cas_ready_bytes: 2048,
            cas_volume_available_bytes: Some(100),
            cas_volume_total_bytes: Some(200),
            scratch_volume_available_bytes: None,
            scratch_volume_total_bytes: None,
            scratch_volume_used_bytes: None,
            database_volume_available_bytes: None,
            database_volume_total_bytes: None,
            ..Default::default()
        };
        let volumes = format_storage(&storage);
        assert_eq!(volumes["cas"]["state"], serde_json::json!("observed"));
        assert_eq!(volumes["scratch"]["state"], serde_json::json!("unobserved"));
        assert!(volumes["scratch"].get("available_bytes").is_none());
        assert_eq!(
            volumes["database"]["state"],
            serde_json::json!("unobserved")
        );
        assert!(volumes["database"].get("available_bytes").is_none());
    }

    #[test]
    fn active_digest_separates_live_slots_from_unfinished_counts_and_never_fabricates_publish_bps()
    {
        let job = Job {
            command_id: "01900000-0000-7000-8000-000000000001".into(),
            source_id: "01900000-0000-7000-8000-000000000002".into(),
            provider_id: "archive:v2".into(),
            state: "running".into(),
            targets: 10,
            files_known: 10,
            published_files: 3,
            published_bytes: 5_000,
            bytes_done_total: 10_000,
            ..Default::default()
        };
        let target_key = "d".repeat(64);
        let progress = JobProgress {
            phase: TaskPhase::Remux.into(),
            active_targets: vec![ActiveTargetProgress {
                target_key: target_key.clone(),
                stage: Some(TaskStage {
                    phase: TaskPhase::Remux.into(),
                    stage_state: TaskStageState::Running.into(),
                    completed: 100,
                    total: Some(200),
                    ..Default::default()
                })
                .into(),
                received_bytes: 100,
                received_total: Some(200),
                duration_ms: 42,
                ..Default::default()
            }],
            ..Default::default()
        };
        let row = format_active_job(&job, Some(&progress));
        assert_eq!(row["unfinished_files"], serde_json::json!(7));
        let slots = row["active_targets"].as_array().unwrap();
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0]["target_key"], serde_json::json!(target_key));
        assert_eq!(slots[0]["phase"], serde_json::json!("remux"));
        assert_eq!(slots[0]["stage_state"], serde_json::json!("active"));
        assert_eq!(slots[0]["duration_ms"], serde_json::json!(42));
        assert!(
            slots[0].get("name").is_none(),
            "status-digest --active must never expose target filenames"
        );

        let workload = format_workload(
            &WorkloadDigest {
                active_jobs: 1,
                queued_jobs: 2,
                registered_providers: 1,
                received_bytes_per_second: 1_000_000.0,
                ..Default::default()
            },
            5_000,
            10_000,
            0,
        );
        assert_eq!(
            workload["effective_publish_bytes_per_second"],
            serde_json::json!("unobserved")
        );
        assert_eq!(
            workload["transfer_bytes_per_second"],
            serde_json::json!(1_000_000.0)
        );
        assert_eq!(workload["lifetime_publish_ratio"], serde_json::json!(0.5));
    }
}
