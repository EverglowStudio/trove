use super::*;
use api::{JobProgress, TaskPhase, TaskTotalKind};
use futures::{StreamExt, stream};
use native::BridgeProgress;

const JOBS_PER_NODE: usize = 32;

// Unfiltered pages are oldest first. Query active states independently so a
// full history page cannot hide a new admission. Deduplicate within this node.
pub(super) async fn snapshot_jobs<F, Fut>(list: F) -> Vec<Job>
where
    F: Fn(JobPage) -> Fut,
    Fut: Future<Output = Option<api::Jobs>>,
{
    let active = |state: &str| JobPage {
        state: Some(state.into()),
        limit: JOBS_PER_NODE as u32,
        ..Default::default()
    };
    let (pending, running) = tokio::join!(list(active("pending")), list(active("running")));
    let mut seen = HashSet::new();
    let mut jobs = Vec::with_capacity(JOBS_PER_NODE);
    // Prefer running if a command advanced between the two queries.
    for page in [running, pending].into_iter().flatten() {
        for job in page.jobs {
            if matches!(job.state.as_str(), "pending" | "running")
                && seen.insert(job.command_id.clone())
            {
                jobs.push(job);
                if jobs.len() == JOBS_PER_NODE {
                    return jobs;
                }
            }
        }
    }

    // A history page can overlap active rows. One extra full page covers
    // all such overlaps without scanning the full history on every poll.
    let mut after = String::new();
    for limit in [JOBS_PER_NODE - jobs.len(), JOBS_PER_NODE] {
        let Some(page) = list(JobPage {
            after,
            limit: limit as u32,
            ..Default::default()
        })
        .await
        else {
            break;
        };
        for job in page.jobs {
            if seen.insert(job.command_id.clone()) {
                jobs.push(job);
                if jobs.len() == JOBS_PER_NODE {
                    return jobs;
                }
            }
        }
        if page.next.is_empty() {
            break;
        }
        after = page.next;
    }
    jobs
}

#[derive(Default)]
pub(super) struct JobObservations(std::sync::Mutex<HashMap<(String, String), BridgeJobStatus>>);

impl JobObservations {
    pub(super) fn observe(&self, mut current: BridgeJobStatus, now: u64) -> BridgeJobStatus {
        let mut prior = self.0.lock().expect("bridge job observations");
        let key = (current.node_id.clone(), current.command_id.clone());
        if let Some(last) = prior.get(&key) {
            // A stage mean falls during a stall even when no progress event arrived.
            current.updated_at_ms = last.updated_at_ms;
            let speed = std::mem::replace(&mut current.speed_bps, last.speed_bps);
            let unchanged = *last == current;
            current.speed_bps = speed;
            if unchanged {
                return current;
            }
        } else if prior.len() >= native::MAX_BRIDGE_JOBS * 2
            && let Some(oldest) = prior
                .iter()
                .min_by_key(|(_, j)| j.updated_at_ms)
                .map(|(k, _)| k.clone())
        {
            prior.remove(&oldest);
        }
        current.updated_at_ms = now;
        prior.insert(key, current.clone());
        current
    }
}

impl BridgeRuntime {
    pub(super) async fn project_jobs(&self, jobs: Vec<(String, Job)>) -> Vec<BridgeJobStatus> {
        let mut remaining = 0;
        let mut observed = stream::iter(
            jobs.into_iter()
                .map(|(node, job)| async move { self.observe_job(&node, &job).await }),
        )
        .buffered(8);
        let mut out = Vec::new();
        // Leave space for the full frame envelope. Individual commands remain queryable.
        while let Some(job) = observed.next().await {
            remaining +=
                serde_json::to_vec(&job).map_or(native::MAX_CONTROL_BYTES, |v| v.len() + 1);
            if remaining > native::MAX_CONTROL_BYTES {
                break;
            }
            out.push(job);
        }
        out
    }

    async fn observe_job(&self, node: &str, job: &Job) -> BridgeJobStatus {
        let progress = if matches!(job.state.as_str(), "running" | "pending") {
            tokio::time::timeout(Duration::from_millis(1200), async {
                if node == self.local_node_id {
                    self.management.progress(&job.command_id).await.ok()
                } else {
                    let remote = self.remotes.iter().find(|r| r.node_id == node)?;
                    remote
                        .rpc
                        .get_job_progress(JobKey {
                            command_id: job.command_id.clone(),
                            workspace_id: Some(remote.workspace_id.clone()),
                            ..Default::default()
                        })
                        .await
                        .ok()
                        .map(|r| r.into_owned())
                }
            })
            .await
            .ok()
            .flatten()
        } else {
            None
        };
        self.observations.observe(
            project_job(node, job, progress.as_ref()),
            unix_ms().unwrap_or(0),
        )
    }

    // Resolve an entry name only for an exact command lookup. The periodic
    // node-wide snapshot must not enumerate source names or fetch each source.
    async fn job_title(&self, node: &str, job: &Job) -> Option<String> {
        let key = api::Key {
            kind: "source".into(),
            id: job.source_id.clone(),
            ..Default::default()
        };
        let (record, workspace) = if node == self.local_node_id {
            (
                self.management.store.get(key).await.ok()?,
                &self.local_destination.workspace_id,
            )
        } else {
            let remote = self.remotes.iter().find(|r| r.node_id == node)?;
            let record = tokio::time::timeout(Duration::from_millis(1200), remote.rpc.get(key))
                .await
                .ok()?
                .ok()?
                .into_owned();
            (record, &remote.workspace_id)
        };
        let record::Value::Source(source) = record.value? else {
            return None;
        };
        let name = source.entry_name.trim();
        (source.id == job.source_id
            && source.provider == job.provider_id
            && source.workspace_id == *workspace
            && !name.is_empty()
            && name.len() <= 240
            && !name.contains(['/', '\\', ':', '?', '#', '='])
            && !name.contains(char::is_control))
        .then(|| name.to_owned())
    }

    pub(super) async fn get_job(&self, node: &str, command_id: &str) -> BridgeResult {
        let job = if node == self.local_node_id {
            self.management.job(command_id).await.ok()
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == node) {
            match tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.get_job(JobKey {
                    command_id: command_id.to_owned(),
                    workspace_id: Some(remote.workspace_id.clone()),
                    ..Default::default()
                }),
            )
            .await
            {
                Ok(Ok(job)) => Some(job.into_owned()),
                Ok(Err(error)) => {
                    return BridgeResult::Error {
                        code: map_connect_error(error),
                        block_reason: None,
                    };
                }
                Err(_) => {
                    return BridgeResult::Error {
                        code: BridgeErrorCode::NodeOffline,
                        block_reason: None,
                    };
                }
            }
        } else {
            None
        };
        match job {
            Some(job) if job.command_id == command_id => {
                let (mut job, title) =
                    tokio::join!(self.observe_job(node, &job), self.job_title(node, &job));
                if let Some(title) = title {
                    job.title = title;
                }
                BridgeResult::JobUpdated { job }
            }
            _ => BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            },
        }
    }
}

fn phase_label(value: &JobProgress) -> &'static str {
    match value.phase.as_known() {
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
        _ => "unobserved",
    }
}

pub(super) fn project_job(
    node_id: &str,
    job: &Job,
    progress: Option<&JobProgress>,
) -> BridgeJobStatus {
    let state = match job.state.as_str() {
        "pending" => BridgeJobState::Pending,
        "running" => BridgeJobState::Running,
        "completed" => BridgeJobState::Completed,
        "cancelled" => BridgeJobState::Cancelled,
        "paused" => BridgeJobState::Paused,
        "failed" => BridgeJobState::Failed,
        _ => BridgeJobState::Unknown,
    };
    let active = matches!(state, BridgeJobState::Pending | BridgeJobState::Running);
    let live = progress.filter(|p| {
        active
            && p.command_id == job.command_id
            && p.execution_node_id == node_id
            && !p.restored
            && p.state != api::TaskState::Unobserved
            && !matches!((p.attempt, job.attempt), (Some(a), Some(b)) if a != b)
    });
    let source = live.and_then(|p| p.source_download.as_option());
    let phase = live.map(phase_label).unwrap_or(match state {
        BridgeJobState::Completed => "done",
        BridgeJobState::Failed => "failed",
        BridgeJobState::Cancelled => "cancelled",
        BridgeJobState::Paused => "paused",
        _ => "unobserved",
    });
    let done = state == BridgeJobState::Completed;
    let provider = if !job.provider_id.is_empty()
        && job.provider_id.len() <= 128
        && job
            .provider_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        job.provider_id.clone()
    } else {
        "unknown".into()
    };
    BridgeJobStatus {
        command_id: job.command_id.clone(),
        node_id: node_id.to_owned(),
        provider,
        title: job.command_id.clone(),
        state,
        phase: phase.into(),
        percent: if done {
            Some(100)
        } else {
            live.and_then(|p| p.percent)
                .filter(|&n| n <= 100)
                .map(|n| n as u8)
        },
        bytes_done: if done {
            job.published_bytes
        } else {
            live.map_or(job.bytes_done_total, |p| p.bytes_done_total)
        },
        bytes_total: live.and_then(|p| p.bytes_total),
        speed_bps: source
            .and_then(|s| s.bytes_per_second)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map(|v| v.round() as u64),
        items_done: live
            .map_or(job.published_files, |p| p.targets_done)
            .min(u32::MAX as u64) as u32,
        items_total: live
            .map_or(job.files_known.max(job.published_files), |p| {
                p.targets_known
            })
            .min(u32::MAX as u64) as u32,
        error_code: job.failure_kind.clone().filter(|code| {
            code.len() <= 64 && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        }),
        can_retry: false,
        can_cancel: active,
        local_date_type_path: None,
        updated_at_ms: 0,
        progress: BridgeProgress {
            attempt: live.and_then(|p| p.attempt).or(job.attempt),
            sequence: live.map(|p| p.sequence),
            targets_final: done || live.is_some_and(|p| p.targets_final),
            estimated: live.is_some_and(|p| p.total_kind == TaskTotalKind::Estimated),
            source_bytes: source.map(|s| s.completed_bytes),
            source_total: source.and_then(|s| s.total_bytes),
            source_estimated: source.is_some_and(|s| s.total_kind == TaskTotalKind::Estimated),
            error_id: live
                .and_then(|p| p.error_id.as_ref())
                .or(job.error_id.as_ref())
                .and_then(|v| uuid::Uuid::parse_str(v).ok())
                .map(|id| id.to_string()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: usize, state: &str) -> Job {
        Job {
            command_id: format!("cmd-{id:03}"),
            state: state.into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn local_snapshot_includes_a_pending_command_after_a_full_history_page() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("library"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        let runtime = BridgeRuntime {
            observations: Default::default(),
            local_node_id: host.files.owner().identity().to_owned(),
            local_label: "Test".into(),
            local_destination: Destination {
                workspace_id: "ws-local".into(),
                parent_item_id: None,
                route: RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                },
                max_file_bytes: 1024 * 1024,
            },
            management: host.management(),
            remotes: Vec::new(),
        };
        let source = runtime
            .ensure_local_source("trove.browser", "media:fixture", "sample")
            .await
            .unwrap();
        let mut ids: Vec<_> = (0..=JOBS_PER_NODE)
            .map(|_| uuid::Uuid::now_v7().to_string())
            .collect();
        ids.sort();
        for (index, id) in ids.iter().enumerate() {
            runtime
                .management
                .submit(Submit {
                    start: Some(false),
                    command_id: id.clone(),
                    source_id: source.id.clone(),
                    artifact: "fixture-v1".into(),
                    max_file_bytes: 4096,
                    ..Default::default()
                })
                .await
                .unwrap();
            if index < JOBS_PER_NODE {
                assert_eq!(
                    runtime.management.cancel(id).await.unwrap().state,
                    "cancelled"
                );
            }
        }
        let snapshot = runtime.collect_snapshot().await;
        assert_eq!(snapshot.jobs.len(), JOBS_PER_NODE);
        assert_eq!(snapshot.jobs[0].node_id, runtime.local_node_id);
        assert_eq!(snapshot.jobs[0].command_id, ids[JOBS_PER_NODE]);
        assert_eq!(snapshot.jobs[0].state, BridgeJobState::Pending);
        assert!(
            snapshot.jobs[1..]
                .iter()
                .all(|job| job.state == BridgeJobState::Cancelled)
        );
        runtime
            .management
            .cancel(&ids[JOBS_PER_NODE])
            .await
            .unwrap();
        let last = &ids[JOBS_PER_NODE];
        assert!(
            !runtime
                .collect_snapshot()
                .await
                .jobs
                .iter()
                .any(|job| &job.command_id == last)
        );
        let BridgeResult::JobUpdated { job } = runtime.get_job(&runtime.local_node_id, last).await
        else {
            panic!("missing capture outside the history page");
        };
        assert_eq!(job.title, "sample");
        assert_eq!(job.state, BridgeJobState::Cancelled);
        assert_eq!(&job.command_id, last);
        let mut original = runtime.management.job(last).await.unwrap();
        original.provider_id = "other".into();
        assert_eq!(
            runtime.job_title(&runtime.local_node_id, &original).await,
            None
        );
        let sensitive = runtime
            .ensure_local_source(
                "trove.browser",
                "media:masked",
                "https://fixture.example/file?sig=private",
            )
            .await
            .unwrap();
        original.provider_id = sensitive.provider;
        original.source_id = sensitive.id;
        assert_eq!(
            runtime.job_title(&runtime.local_node_id, &original).await,
            None
        );
        drop(runtime);
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn transition_and_history_overlap_preserve_one_slot_per_command() {
        let jobs = snapshot_jobs(|page| {
            let (jobs, next) = match page.state.as_deref() {
                Some("running") => (vec![row(0, "running")], ""),
                Some("pending") => (vec![row(0, "pending"), row(1, "pending")], ""),
                None if page.after.is_empty() => {
                    let rows = (0..page.limit as usize)
                        .map(|id| row(id, "completed"))
                        .collect();
                    (rows, "cmd-029")
                }
                None if page.after == "cmd-029" => {
                    (vec![row(30, "completed"), row(31, "completed")], "")
                }
                _ => panic!("unexpected job page"),
            };
            std::future::ready(Some(api::Jobs {
                jobs,
                next: next.into(),
                ..Default::default()
            }))
        })
        .await;
        assert_eq!(jobs[0].state, "running");
        assert_eq!(jobs[1].state, "pending");
        assert_eq!(
            jobs.iter()
                .map(|j| &j.command_id)
                .collect::<HashSet<_>>()
                .len(),
            JOBS_PER_NODE
        );
        assert_eq!(jobs.len(), JOBS_PER_NODE);
    }

    #[test]
    fn live_projection_preserves_unknowns_and_does_not_refresh_on_poll_or_rate_decay() {
        let job = Job {
            command_id: "cmd".into(),
            provider_id: "trove.example".into(),
            state: "running".into(),
            source_id: "private".into(),
            published_files: 1,
            targets: 2,
            attempt: Some(2),
            ..Default::default()
        };
        let mut progress = JobProgress {
            command_id: "cmd".into(),
            execution_node_id: "node".into(),
            phase: TaskPhase::SourceDownload.into(),
            state: api::TaskState::Running.into(),
            attempt: Some(2),
            bytes_done_total: 10,
            source_download: Some(api::SourceDownloadProgress {
                completed_bytes: 30,
                total_bytes: Some(100),
                bytes_per_second: Some(42.0),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        let prior = JobObservations::default();
        let observed = prior.observe(project_job("node", &job, Some(&progress)), 10);
        assert_eq!(observed.provider, "trove.example");
        assert_eq!(observed.phase, "source_download");
        assert_eq!(
            (observed.bytes_done, observed.progress.source_bytes),
            (10, Some(30))
        );
        assert_eq!(
            (observed.percent, observed.bytes_total, observed.speed_bps),
            (None, None, Some(42))
        );
        assert!(
            !serde_json::to_string(&observed)
                .unwrap()
                .contains("private")
        );
        progress
            .source_download
            .as_option_mut()
            .unwrap()
            .bytes_per_second = Some(21.0);
        assert_eq!(
            prior
                .observe(project_job("node", &job, Some(&progress)), 20)
                .updated_at_ms,
            10
        );
        progress.sequence += 1;
        assert_eq!(
            prior
                .observe(project_job("node", &job, Some(&progress)), 30)
                .updated_at_ms,
            30
        );
        progress.attempt = Some(1);
        assert_eq!(
            project_job("node", &job, Some(&progress)).phase,
            "unobserved"
        );
        assert_eq!(project_job("other", &job, Some(&progress)).speed_bps, None);
    }

    #[test]
    fn non_live_projection_counts_files_without_directory_containers() {
        // Completed single-file work inside a directory container: targets=2, files_known=1, published_files=1 -> 1/1.
        let single_file_work = Job {
            command_id: "cmd-single".into(),
            provider_id: "trove.example".into(),
            state: "completed".into(),
            targets: 2,
            files_known: 1,
            published_files: 1,
            published_bytes: 1024,
            ..Default::default()
        };
        let projected = project_job("node", &single_file_work, None);
        assert_eq!((projected.items_done, projected.items_total), (1, 1));
        assert_eq!(projected.percent, Some(100));

        // Completed multi-file work inside a directory container: targets=35, files_known=34, published_files=34 -> 34/34.
        let multi_file_work = Job {
            command_id: "cmd-multi".into(),
            provider_id: "trove.example".into(),
            state: "completed".into(),
            targets: 35,
            files_known: 34,
            published_files: 34,
            published_bytes: 4096,
            ..Default::default()
        };
        let projected = project_job("node", &multi_file_work, None);
        assert_eq!((projected.items_done, projected.items_total), (34, 34));

        // Directory-only work with zero files must not report 0/1.
        let zero_file_dir = Job {
            command_id: "cmd-dir-only".into(),
            provider_id: "trove.example".into(),
            state: "completed".into(),
            targets: 1,
            files_known: 0,
            published_files: 0,
            ..Default::default()
        };
        let projected = project_job("node", &zero_file_dir, None);
        assert_eq!((projected.items_done, projected.items_total), (0, 0));

        // Failed job after discovering 10 files and publishing 3: targets=11, files_known=10 -> 3/10.
        let failed_partial = Job {
            command_id: "cmd-failed".into(),
            provider_id: "trove.example".into(),
            state: "failed".into(),
            targets: 11,
            files_known: 10,
            published_files: 3,
            ..Default::default()
        };
        let projected = project_job("node", &failed_partial, None);
        assert_eq!((projected.items_done, projected.items_total), (3, 10));

        // If files_known is absent on a completed wire row, clamp total to published_files so done <= total.
        let missing_files_known = Job {
            command_id: "cmd-legacy".into(),
            provider_id: "trove.example".into(),
            state: "completed".into(),
            targets: 2,
            files_known: 0,
            published_files: 1,
            ..Default::default()
        };
        let projected = project_job("node", &missing_files_known, None);
        assert_eq!((projected.items_done, projected.items_total), (1, 1));
    }
}
