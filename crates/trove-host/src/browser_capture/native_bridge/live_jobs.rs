use super::*;
use api::{
    ActiveTargetProgress, JobProgress, JobTarget, JobTargetFilter, ListJobTargetsRequest,
    ListJobTargetsResponse, ProgressWaitingReason, PublicationFailureKind, StageMetering,
    TaskPhase, TaskTotalKind, TaskUnit,
};
use futures::{StreamExt, stream};
use native::{
    BridgeEtaKind, BridgeJobTarget, BridgeObservationWatermark, BridgeProgress, BridgeStageMeter,
    BridgeTotalKind, MAX_BRIDGE_JOB_TARGETS, MAX_BRIDGE_STAGE_METERS,
};

const JOBS_PER_NODE: usize = 32;
const JS_MAX_SAFE_INT: u64 = (1u64 << 53) - 1;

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
            let rate = std::mem::replace(&mut current.progress.rate_per_sec, last.progress.rate_per_sec);
            let unchanged = *last == current;
            current.speed_bps = speed;
            current.progress.rate_per_sec = rate;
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

    pub(super) async fn observe_job(&self, node: &str, job: &Job) -> BridgeJobStatus {
        self.observe_job_with_options(node, job, false).await
    }

    async fn observe_job_with_options(
        &self,
        node: &str,
        job: &Job,
        include_terminal_targets: bool,
    ) -> BridgeJobStatus {
        let is_active = matches!(job.state.as_str(), "running" | "pending");
        let fetch_targets = is_active
            || job.state == "paused"
            || (include_terminal_targets && job.state == "failed");
        let progress_fut = async {
            if !is_active {
                return None;
            }
            tokio::time::timeout(Duration::from_millis(1200), async {
                if node == self.local_node_id {
                    self.management
                        .progress_in_workspace(
                            &job.command_id,
                            Some(&self.local_destination.workspace_id),
                        )
                        .await
                        .ok()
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
        };
        let targets_fut = async {
            if !fetch_targets {
                return None;
            }
            tokio::time::timeout(Duration::from_millis(1200), async {
                if node == self.local_node_id {
                    self.management
                        .job_targets(ListJobTargetsRequest {
                            command_id: job.command_id.clone(),
                            after_target_key: String::new(),
                            limit: MAX_BRIDGE_JOB_TARGETS as u32,
                            filter: JobTargetFilter::All.into(),
                            workspace_id: Some(self.local_destination.workspace_id.clone()),
                            ..Default::default()
                        })
                        .await
                        .ok()
                } else {
                    let remote = self.remotes.iter().find(|r| r.node_id == node)?;
                    remote
                        .rpc
                        .list_job_targets(ListJobTargetsRequest {
                            command_id: job.command_id.clone(),
                            after_target_key: String::new(),
                            limit: MAX_BRIDGE_JOB_TARGETS as u32,
                            filter: JobTargetFilter::All.into(),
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
        };
        let (progress, targets) = tokio::join!(progress_fut, targets_fut);
        self.observations.observe(
            project_job_with_targets(node, job, progress.as_ref(), targets.as_ref()),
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
            self.management
                .job_in_workspace(command_id, Some(&self.local_destination.workspace_id))
                .await
                .ok()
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
                let (mut job, title) = tokio::join!(
                    self.observe_job_with_options(node, &job, true),
                    self.job_title(node, &job)
                );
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

fn task_phase_label(phase: buffa::EnumValue<TaskPhase>) -> &'static str {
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
        _ => "unobserved",
    }
}

fn task_unit_label(unit: buffa::EnumValue<TaskUnit>) -> &'static str {
    match unit.as_known() {
        Some(TaskUnit::Bytes) => "bytes",
        Some(TaskUnit::Items) => "items",
        Some(TaskUnit::MediaMicroseconds) => "media_microseconds",
        _ => "none",
    }
}

fn total_kind_to_bridge(kind: buffa::EnumValue<TaskTotalKind>) -> BridgeTotalKind {
    match kind.as_known() {
        Some(TaskTotalKind::Exact) => BridgeTotalKind::Exact,
        Some(TaskTotalKind::Estimated) => BridgeTotalKind::Estimated,
        _ => BridgeTotalKind::Unknown,
    }
}

fn waiting_reason_label(reason: buffa::EnumValue<ProgressWaitingReason>) -> Option<&'static str> {
    match reason.as_known() {
        Some(ProgressWaitingReason::None) => Some("none"),
        Some(ProgressWaitingReason::Queued) => Some("queued"),
        Some(ProgressWaitingReason::Paused) => Some("paused"),
        Some(ProgressWaitingReason::Backoff) => Some("backoff"),
        Some(ProgressWaitingReason::Stalled) => Some("stalled"),
        Some(ProgressWaitingReason::Reused) => Some("reused"),
        Some(ProgressWaitingReason::Disconnected) => Some("disconnected"),
        Some(ProgressWaitingReason::Estimating) => Some("estimating"),
        _ => None,
    }
}

fn classify_eta_kind(
    state: BridgeJobState,
    phase: Option<TaskPhase>,
    waiting: Option<ProgressWaitingReason>,
    eta_seconds: Option<u64>,
    total_kind: BridgeTotalKind,
) -> Option<BridgeEtaKind> {
    if state == BridgeJobState::Completed || phase == Some(TaskPhase::Done) {
        return Some(BridgeEtaKind::Done);
    }
    if state == BridgeJobState::Paused
        || phase == Some(TaskPhase::Paused)
        || waiting == Some(ProgressWaitingReason::Paused)
    {
        return Some(BridgeEtaKind::Paused);
    }
    match waiting {
        Some(ProgressWaitingReason::Disconnected) => return Some(BridgeEtaKind::Disconnected),
        Some(ProgressWaitingReason::Backoff) => return Some(BridgeEtaKind::Backoff),
        Some(ProgressWaitingReason::Stalled) => return Some(BridgeEtaKind::Stalled),
        Some(ProgressWaitingReason::Queued) => return Some(BridgeEtaKind::Queued),
        Some(ProgressWaitingReason::Reused) => return Some(BridgeEtaKind::Reused),
        Some(ProgressWaitingReason::Estimating) => return Some(BridgeEtaKind::Estimating),
        _ => {}
    }
    if eta_seconds.is_some() {
        return Some(match total_kind {
            BridgeTotalKind::Exact => BridgeEtaKind::Exact,
            BridgeTotalKind::Estimated => BridgeEtaKind::Estimated,
            BridgeTotalKind::Unknown => BridgeEtaKind::Unknown,
        });
    }
    match state {
        BridgeJobState::Failed | BridgeJobState::Cancelled => None,
        BridgeJobState::Pending => Some(BridgeEtaKind::Queued),
        BridgeJobState::Running => {
            if phase == Some(TaskPhase::Queued) {
                Some(BridgeEtaKind::Queued)
            } else {
                Some(BridgeEtaKind::Unknown)
            }
        }
        _ => None,
    }
}

fn sanitize_js_u64(value: u64) -> u64 {
    value.min(JS_MAX_SAFE_INT)
}

fn sanitize_eta(value: Option<u64>) -> Option<u64> {
    value.map(sanitize_js_u64)
}

fn sanitize_percent(value: Option<f64>) -> Option<f64> {
    value.filter(|v| v.is_finite() && (0.0..=100.0).contains(v))
}

fn sanitize_rate(value: Option<f64>) -> Option<f64> {
    value.filter(|v| v.is_finite() && *v >= 0.0)
}

fn sanitize_text(raw: &str, max_bytes: usize) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.len() <= max_bytes {
        return Some(trimmed.to_owned());
    }
    let mut end = max_bytes;
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    let truncated = trimmed[..end].trim_end();
    (!truncated.is_empty()).then(|| truncated.to_owned())
}

fn infer_media_kind(name: &str, directory: bool) -> String {
    if directory {
        return "directory".into();
    }
    let ext = name
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase());
    match ext.as_deref() {
        Some("mp4" | "mkv" | "mov" | "webm" | "m4v" | "avi" | "ts" | "flv" | "wmv") => {
            "video".into()
        }
        Some(
            "jpg" | "jpeg" | "png" | "webp" | "gif" | "avif" | "heic" | "heif" | "bmp" | "tiff"
            | "tif" | "svg" | "jxl",
        ) => "image".into(),
        Some("mp3" | "flac" | "m4a" | "aac" | "ogg" | "opus" | "wav" | "alac" | "aiff") => {
            "audio".into()
        }
        Some("zip" | "rar" | "7z" | "tar" | "gz" | "bz2" | "xz" | "cbz" | "cbr") => {
            "archive".into()
        }
        _ => "other".into(),
    }
}

fn publication_failure_label(failure: &api::PublicationFailure) -> Option<String> {
    if let Some(label) = failure
        .diagnostic_label
        .as_deref()
        .and_then(|v| sanitize_text(v, 256))
    {
        return Some(label);
    }
    match failure.kind.as_known() {
        Some(PublicationFailureKind::Authentication) => return Some("authentication".into()),
        Some(PublicationFailureKind::Route) => return Some("route".into()),
        Some(PublicationFailureKind::Provider) => return Some("provider".into()),
        Some(PublicationFailureKind::Protocol) => return Some("protocol".into()),
        Some(PublicationFailureKind::SourceChanged) => return Some("source_changed".into()),
        Some(PublicationFailureKind::Disk) => return Some("disk".into()),
        Some(PublicationFailureKind::Database) => return Some("database".into()),
        Some(PublicationFailureKind::Item) => return Some("item".into()),
        Some(PublicationFailureKind::Capacity) => return Some("capacity".into()),
        Some(PublicationFailureKind::Worker) => return Some("worker".into()),
        _ => {}
    }
    sanitize_text(&failure.operation, 256)
}

fn project_stage_meter(meter: &StageMetering) -> BridgeStageMeter {
    let total_kind = total_kind_to_bridge(meter.total_kind);
    let eta_seconds = sanitize_eta(meter.eta_seconds);
    let stage_state = match meter.phase.as_known() {
        Some(TaskPhase::Done) => BridgeJobState::Completed,
        Some(TaskPhase::Failed) => BridgeJobState::Failed,
        Some(TaskPhase::Cancelled) => BridgeJobState::Cancelled,
        Some(TaskPhase::Paused) => BridgeJobState::Paused,
        Some(TaskPhase::Queued) => BridgeJobState::Pending,
        _ => BridgeJobState::Running,
    };
    BridgeStageMeter {
        phase: task_phase_label(meter.phase).into(),
        unit: task_unit_label(meter.unit).into(),
        stage_instance: sanitize_js_u64(meter.stage_instance),
        completed: meter.completed,
        total: meter.total,
        total_kind,
        percent: sanitize_percent(meter.percent),
        rate_per_sec: sanitize_rate(meter.rate_per_sec),
        eta_seconds,
        eta_kind: classify_eta_kind(
            stage_state,
            meter.phase.as_known(),
            meter.waiting_reason.as_known(),
            eta_seconds,
            total_kind,
        ),
        eta_basis: sanitize_text(&meter.eta_basis, 128).unwrap_or_default(),
        waiting_reason: waiting_reason_label(meter.waiting_reason).map(str::to_owned),
        bytes_retried: meter.bytes_retried,
    }
}

fn target_status_from_phase(
    phase: Option<TaskPhase>,
    waiting: Option<ProgressWaitingReason>,
    has_failure: bool,
    projected: bool,
    job_state: BridgeJobState,
) -> BridgeJobState {
    if has_failure || phase == Some(TaskPhase::Failed) {
        BridgeJobState::Failed
    } else if projected || phase == Some(TaskPhase::Done) {
        BridgeJobState::Completed
    } else if phase == Some(TaskPhase::Cancelled) || job_state == BridgeJobState::Cancelled {
        BridgeJobState::Cancelled
    } else if phase == Some(TaskPhase::Paused)
        || waiting == Some(ProgressWaitingReason::Paused)
        || job_state == BridgeJobState::Paused
    {
        BridgeJobState::Paused
    } else if phase == Some(TaskPhase::Queued) || waiting == Some(ProgressWaitingReason::Queued) {
        BridgeJobState::Pending
    } else if matches!(job_state, BridgeJobState::Running | BridgeJobState::Pending) {
        BridgeJobState::Running
    } else {
        job_state
    }
}

fn project_target_from_active(
    active: &ActiveTargetProgress,
    job_state: BridgeJobState,
    default_observation_id: Option<&str>,
) -> Option<BridgeJobTarget> {
    let target_key = sanitize_text(&active.target_key, 512)?;
    let stage = active.stage.as_option();
    let phase_enum = stage
        .map(|s| s.phase)
        .unwrap_or_else(|| TaskPhase::Unspecified.into());
    let unit_enum = stage
        .map(|s| s.unit)
        .unwrap_or_else(|| TaskUnit::None.into());
    let total_kind_enum = if active.total_kind != TaskTotalKind::Unspecified {
        active.total_kind
    } else {
        stage
            .map(|s| s.total_kind)
            .unwrap_or_else(|| TaskTotalKind::Unknown.into())
    };
    let total_kind = total_kind_to_bridge(total_kind_enum);
    let stage_instance = sanitize_js_u64(if active.stage_instance != 0 {
        active.stage_instance
    } else {
        stage.map_or(0, |s| s.stage_instance)
    });
    let completed = stage.map_or(active.received_bytes, |s| s.completed);
    let total = stage.and_then(|s| s.total).or(active.received_total);
    let percent = sanitize_percent(stage.and_then(|s| s.percent));
    let rate_per_sec = sanitize_rate(
        active
            .rate_per_sec
            .or_else(|| stage.and_then(|s| s.source_bytes_per_second)),
    );
    let eta_seconds = sanitize_eta(active.eta_seconds);
    let status = target_status_from_phase(
        phase_enum.as_known(),
        active.waiting_reason.as_known(),
        false,
        false,
        job_state,
    );
    let eta_kind = classify_eta_kind(
        status,
        phase_enum.as_known(),
        active.waiting_reason.as_known(),
        eta_seconds,
        total_kind,
    );
    let obs_id = sanitize_text(&active.observation_id, 128)
        .or_else(|| default_observation_id.and_then(|v| sanitize_text(v, 128)))
        .unwrap_or_default();
    let watermark = (active.attempt > 0
        || active.generation > 0
        || active.sequence > 0
        || stage_instance > 0
        || !obs_id.is_empty())
    .then(|| BridgeObservationWatermark {
        attempt: sanitize_js_u64(u64::from(active.attempt)),
        generation: sanitize_js_u64(active.generation),
        sequence: sanitize_js_u64(active.sequence),
        stage_instance,
        observation_id: obs_id,
    });
    let stage_meters = active
        .stage_meters
        .iter()
        .take(MAX_BRIDGE_STAGE_METERS)
        .map(project_stage_meter)
        .collect();
    Some(BridgeJobTarget {
        media_kind: infer_media_kind(&target_key, false),
        name: target_key.clone(),
        target_key,
        directory: false,
        phase: task_phase_label(phase_enum).into(),
        stage_instance,
        unit: task_unit_label(unit_enum).into(),
        completed,
        total,
        total_kind,
        percent,
        rate_per_sec,
        eta_seconds,
        eta_kind,
        eta_basis: sanitize_text(&active.eta_basis, 128),
        status,
        waiting_reason: waiting_reason_label(active.waiting_reason).map(str::to_owned),
        bytes_retried: active.bytes_retried,
        sealed: false,
        projected: false,
        excluded: false,
        observation_stale: active.observation_stale,
        failure_label: None,
        watermark,
        stage_meters,
    })
}

fn project_target_from_durable(
    target: &JobTarget,
    active: Option<&ActiveTargetProgress>,
    job_state: BridgeJobState,
    default_observation_id: Option<&str>,
) -> Option<BridgeJobTarget> {
    let target_key = sanitize_text(&target.target_key, 512)?;
    let name = sanitize_text(&target.name, 512).unwrap_or_else(|| target_key.clone());
    let media_kind = infer_media_kind(&name, target.directory);
    let failure_label = target
        .failure
        .as_option()
        .and_then(publication_failure_label);

    let prefer_active = active.is_some_and(|a| {
        (a.attempt, a.generation, a.sequence)
            > (target.attempt, target.generation, target.sequence)
            || (target.stage_meters.is_empty() && !a.stage_meters.is_empty())
    });

    if prefer_active
        && let Some(a) = active
        && let Some(mut projected) =
            project_target_from_active(a, job_state, default_observation_id)
    {
        projected.target_key = target_key;
        projected.name = name;
        projected.media_kind = media_kind;
        projected.directory = target.directory;
        projected.sealed = target.sealed;
        projected.projected = target.projected;
        projected.excluded = target.excluded;
        projected.failure_label = failure_label;
        if target.failure.is_set() {
            projected.status = BridgeJobState::Failed;
        } else if target.projected {
            projected.status = BridgeJobState::Completed;
            projected.eta_kind = Some(BridgeEtaKind::Done);
        }
        return Some(projected);
    }

    let total_kind = total_kind_to_bridge(target.total_kind);
    let stage_instance = sanitize_js_u64(target.stage_instance);
    let eta_seconds = sanitize_eta(target.eta_seconds);
    let status = target_status_from_phase(
        target.phase.as_known(),
        target.waiting_reason.as_known(),
        target.failure.is_set(),
        target.projected,
        job_state,
    );
    let eta_kind = classify_eta_kind(
        status,
        target.phase.as_known(),
        target.waiting_reason.as_known(),
        eta_seconds,
        total_kind,
    );
    let obs_id = sanitize_text(&target.observation_id, 128).unwrap_or_default();
    let watermark = (target.sequence > 0 || stage_instance > 0 || !obs_id.is_empty()).then(|| {
        BridgeObservationWatermark {
            attempt: sanitize_js_u64(u64::from(target.attempt)),
            generation: sanitize_js_u64(target.generation),
            sequence: sanitize_js_u64(target.sequence),
            stage_instance,
            observation_id: obs_id,
        }
    });
    let stage_meters = target
        .stage_meters
        .iter()
        .take(MAX_BRIDGE_STAGE_METERS)
        .map(project_stage_meter)
        .collect();
    Some(BridgeJobTarget {
        target_key,
        name,
        media_kind,
        directory: target.directory,
        phase: task_phase_label(target.phase).into(),
        stage_instance,
        unit: task_unit_label(target.unit).into(),
        completed: target.completed,
        total: target.total,
        total_kind,
        percent: sanitize_percent(target.percent),
        rate_per_sec: sanitize_rate(target.rate_per_sec),
        eta_seconds,
        eta_kind,
        eta_basis: sanitize_text(&target.eta_basis, 128),
        status,
        waiting_reason: waiting_reason_label(target.waiting_reason).map(str::to_owned),
        bytes_retried: target.bytes_retried,
        sealed: target.sealed,
        projected: target.projected,
        excluded: target.excluded,
        observation_stale: target.observation_stale,
        failure_label,
        watermark,
        stage_meters,
    })
}

#[cfg(test)]
pub(super) fn project_job(
    node_id: &str,
    job: &Job,
    progress: Option<&JobProgress>,
) -> BridgeJobStatus {
    project_job_with_targets(node_id, job, progress, None)
}

pub(super) fn project_job_with_targets(
    node_id: &str,
    job: &Job,
    progress: Option<&JobProgress>,
    targets_response: Option<&ListJobTargetsResponse>,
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
    let phase = live
        .map(|p| task_phase_label(p.phase))
        .unwrap_or(match state {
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

    let exact_percent = if done {
        Some(100.0)
    } else {
        sanitize_percent(live.and_then(|p| p.exact_percent))
    };
    let percent = if done {
        Some(100)
    } else {
        live.and_then(|p| p.percent)
            .filter(|&n| n <= 100)
            .map(|n| n as u8)
            .or_else(|| exact_percent.map(|p| (p.floor() as u8).min(99)))
    };
    let rate_per_sec = sanitize_rate(live.and_then(|p| p.rate_per_sec));
    let speed_bps = rate_per_sec
        .or_else(|| sanitize_rate(source.and_then(|s| s.bytes_per_second)))
        .map(|v| v.round() as u64);
    let total_kind = live.map(|p| total_kind_to_bridge(p.total_kind));
    let eta_seconds = live.and_then(|p| sanitize_eta(p.eta_seconds));
    let eta_kind = if let Some(p) = live {
        classify_eta_kind(
            state,
            p.phase.as_known(),
            p.waiting_reason.as_known(),
            eta_seconds,
            total_kind_to_bridge(p.total_kind),
        )
    } else if done {
        Some(BridgeEtaKind::Done)
    } else if state == BridgeJobState::Paused {
        Some(BridgeEtaKind::Paused)
    } else if state == BridgeJobState::Pending {
        Some(BridgeEtaKind::Queued)
    } else {
        None
    };

    let observation_id = live
        .and_then(|p| p.observation_id.as_deref())
        .and_then(|s| sanitize_text(s, 128));
    let watermark = live.map(|p| BridgeObservationWatermark {
        attempt: sanitize_js_u64(p.attempt.or(job.attempt).unwrap_or(0)),
        generation: sanitize_js_u64(p.generation),
        sequence: sanitize_js_u64(p.sequence),
        stage_instance: sanitize_js_u64(p.stage_instance),
        observation_id: observation_id.clone().unwrap_or_default(),
    });
    let stage_meters = live
        .map(|p| {
            p.stage_meters
                .iter()
                .take(MAX_BRIDGE_STAGE_METERS)
                .map(project_stage_meter)
                .collect()
        })
        .unwrap_or_default();

    let active_by_key: HashMap<&str, &ActiveTargetProgress> = live
        .map(|p| {
            p.active_targets
                .iter()
                .map(|t| (t.target_key.as_str(), t))
                .collect()
        })
        .unwrap_or_default();
    let mut targets = Vec::new();
    let mut seen_target_keys = HashSet::new();
    let mut has_more_targets = false;
    let mut next_target_cursor = None;

    if let Some(resp) = targets_response {
        has_more_targets = !resp.next_target_key.is_empty();
        next_target_cursor = sanitize_text(&resp.next_target_key, 512);
        for target in &resp.targets {
            if targets.len() >= MAX_BRIDGE_JOB_TARGETS {
                has_more_targets = true;
                break;
            }
            let active_slot = active_by_key.get(target.target_key.as_str()).copied();
            if let Some(projected) = project_target_from_durable(
                target,
                active_slot,
                state,
                observation_id.as_deref(),
            ) && seen_target_keys.insert(projected.target_key.clone())
            {
                targets.push(projected);
            }
        }
    }
    if let Some(p) = live {
        for active_slot in &p.active_targets {
            if seen_target_keys.contains(active_slot.target_key.as_str()) {
                continue;
            }
            if targets.len() >= MAX_BRIDGE_JOB_TARGETS {
                has_more_targets = true;
                break;
            }
            if let Some(projected) =
                project_target_from_active(active_slot, state, observation_id.as_deref())
                && seen_target_keys.insert(projected.target_key.clone())
            {
                targets.push(projected);
            }
        }
    }

    let targets_known = live.map(|p| p.targets_known).or_else(|| {
        (job.files_known > 0 || job.published_files > 0 || done)
            .then_some(job.files_known.max(job.published_files))
    });
    let targets_done = live
        .map(|p| p.targets_done)
        .or_else(|| (job.published_files > 0 || done).then_some(job.published_files));

    BridgeJobStatus {
        command_id: job.command_id.clone(),
        node_id: node_id.to_owned(),
        provider,
        title: job.command_id.clone(),
        state,
        phase: phase.into(),
        percent,
        bytes_done: if done {
            job.published_bytes
        } else {
            live.map_or(job.bytes_done_total, |p| p.bytes_done_total)
        },
        bytes_total: live.and_then(|p| p.bytes_total),
        speed_bps,
        eta_seconds,
        eta_kind,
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
        can_cancel: matches!(
            state,
            BridgeJobState::Pending | BridgeJobState::Running | BridgeJobState::Paused
        ),
        can_pause: active,
        can_resume: state == BridgeJobState::Paused,
        local_date_type_path: None,
        updated_at_ms: 0,
        progress: BridgeProgress {
            attempt: live.and_then(|p| p.attempt).or(job.attempt).map(sanitize_js_u64),
            sequence: live.map(|p| sanitize_js_u64(p.sequence)),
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
            generation: live.map(|p| sanitize_js_u64(p.generation)),
            stage_instance: live.map(|p| sanitize_js_u64(p.stage_instance)),
            observation_id,
            watermark,
            total_kind,
            exact_percent,
            display_percent: percent,
            rate_per_sec,
            eta_seconds,
            eta_kind,
            eta_basis: live.and_then(|p| sanitize_text(&p.eta_basis, 128)),
            waiting_reason: live
                .and_then(|p| waiting_reason_label(p.waiting_reason))
                .map(str::to_owned),
            bytes_retried: live.map_or(job.bytes_retried, |p| p.bytes_retried),
            observation_stale: live.is_some_and(|p| p.observation_stale),
            targets_known,
            targets_done,
            last_sample_at_ms: live
                .and_then(|p| p.sampled_at_ms)
                .filter(|&ms| ms >= 0)
                .map(|ms| sanitize_js_u64(ms as u64)),
            stage_meters,
        },
        targets,
        has_more_targets,
        next_target_cursor,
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

    #[test]
    fn three_target_running_job_populates_full_wire_progress_eta_and_stage_meters() {
        const MIB: u64 = 1024 * 1024;
        let command_id = uuid::Uuid::now_v7().to_string();
        let job = Job {
            command_id: command_id.clone(),
            provider_id: "trove.site-alpha".into(),
            state: "running".into(),
            source_id: "source-hidden-id".into(),
            attempt: Some(1),
            targets: 3,
            files_known: 3,
            published_files: 0,
            bytes_done_total: 100 * MIB,
            bytes_retried: 4 * MIB,
            workspace_id: "ws-d01".into(),
            ..Default::default()
        };
        let progress = JobProgress {
            command_id: command_id.clone(),
            execution_node_id: "nas-remote-1".into(),
            attempt: Some(1),
            sequence: 14,
            generation: 1,
            stage_instance: 20,
            observation_id: Some("obs-d01-1".into()),
            state: api::TaskState::Running.into(),
            phase: TaskPhase::SourceDownload.into(),
            percent: Some(25),
            exact_percent: Some(25.0),
            bytes_done_total: 100 * MIB,
            bytes_total: Some(400 * MIB),
            bytes_retried: 4 * MIB,
            total_kind: TaskTotalKind::Exact.into(),
            targets_known: 3,
            targets_done: 0,
            targets_final: true,
            rate_per_sec: Some(12.0 * MIB as f64),
            eta_seconds: Some(25),
            eta_basis: "source_download:bytes".into(),
            waiting_reason: ProgressWaitingReason::None.into(),
            observation_stale: false,
            sampled_at_ms: Some(1_741_564_800_000),
            source_download: Some(api::SourceDownloadProgress {
                targets: 2,
                completed_bytes: 100 * MIB,
                total_bytes: Some(400 * MIB),
                total_kind: TaskTotalKind::Exact.into(),
                percent: Some(25.0),
                bytes_per_second: Some(12.0 * MIB as f64),
                ..Default::default()
            })
            .into(),
            stage_meters: vec![StageMetering {
                phase: TaskPhase::SourceDownload.into(),
                unit: TaskUnit::Bytes.into(),
                stage_instance: 20,
                completed: 100 * MIB,
                total: Some(400 * MIB),
                total_kind: TaskTotalKind::Exact.into(),
                percent: Some(25.0),
                rate_per_sec: Some(12.0 * MIB as f64),
                eta_seconds: Some(25),
                eta_basis: "source_download:bytes".into(),
                waiting_reason: ProgressWaitingReason::None.into(),
                bytes_retried: 4 * MIB,
                ..Default::default()
            }],
            ..Default::default()
        };
        let targets = ListJobTargetsResponse {
            targets: vec![
                JobTarget {
                    target_key: "target-1".into(),
                    name: "episode-01.mp4".into(),
                    directory: false,
                    high_water_bytes: 60 * MIB,
                    attempt: 1,
                    stage_instance: 10,
                    observation_id: "obs-d01-1".into(),
                    sequence: 14,
                    generation: 1,
                    bytes_retried: 0,
                    total_kind: TaskTotalKind::Exact.into(),
                    rate_per_sec: Some(8.0 * MIB as f64),
                    eta_seconds: Some(12),
                    eta_basis: "source_download:bytes".into(),
                    waiting_reason: ProgressWaitingReason::None.into(),
                    phase: TaskPhase::SourceDownload.into(),
                    unit: TaskUnit::Bytes.into(),
                    completed: 60 * MIB,
                    total: Some(150 * MIB),
                    percent: Some(40.0),
                    observation_stale: false,
                    stage_meters: vec![StageMetering {
                        phase: TaskPhase::SourceDownload.into(),
                        unit: TaskUnit::Bytes.into(),
                        stage_instance: 10,
                        completed: 60 * MIB,
                        total: Some(150 * MIB),
                        total_kind: TaskTotalKind::Exact.into(),
                        percent: Some(40.0),
                        rate_per_sec: Some(8.0 * MIB as f64),
                        eta_seconds: Some(12),
                        eta_basis: "source_download:bytes".into(),
                        waiting_reason: ProgressWaitingReason::None.into(),
                        bytes_retried: 0,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                JobTarget {
                    target_key: "target-2".into(),
                    name: "episode-02.mp4".into(),
                    directory: false,
                    high_water_bytes: 40 * MIB,
                    attempt: 1,
                    stage_instance: 20,
                    observation_id: "obs-d01-1".into(),
                    sequence: 14,
                    generation: 1,
                    bytes_retried: 4 * MIB,
                    total_kind: TaskTotalKind::Exact.into(),
                    rate_per_sec: Some(4.0 * MIB as f64),
                    eta_seconds: Some(28),
                    eta_basis: "source_download:bytes".into(),
                    waiting_reason: ProgressWaitingReason::None.into(),
                    phase: TaskPhase::SourceDownload.into(),
                    unit: TaskUnit::Bytes.into(),
                    completed: 40 * MIB,
                    total: Some(150 * MIB),
                    percent: Some(26.67),
                    observation_stale: false,
                    stage_meters: vec![StageMetering {
                        phase: TaskPhase::SourceDownload.into(),
                        unit: TaskUnit::Bytes.into(),
                        stage_instance: 20,
                        completed: 40 * MIB,
                        total: Some(150 * MIB),
                        total_kind: TaskTotalKind::Exact.into(),
                        percent: Some(26.67),
                        rate_per_sec: Some(4.0 * MIB as f64),
                        eta_seconds: Some(28),
                        eta_basis: "source_download:bytes".into(),
                        waiting_reason: ProgressWaitingReason::None.into(),
                        bytes_retried: 4 * MIB,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                JobTarget {
                    target_key: "target-3".into(),
                    name: "episode-03.mp4".into(),
                    directory: false,
                    attempt: 1,
                    generation: 1,
                    total_kind: TaskTotalKind::Exact.into(),
                    eta_basis: "queued".into(),
                    waiting_reason: ProgressWaitingReason::Queued.into(),
                    phase: TaskPhase::Queued.into(),
                    unit: TaskUnit::Bytes.into(),
                    completed: 0,
                    total: Some(100 * MIB),
                    percent: Some(0.0),
                    ..Default::default()
                },
            ],
            next_target_key: String::new(),
            ..Default::default()
        };

        let projected =
            project_job_with_targets("nas-remote-1", &job, Some(&progress), Some(&targets));

        // Must pass the receiver wire schema validator cleanly!
        let snapshot = BridgeStateSnapshot {
            host_connected: true,
            nodes: Vec::new(),
            preferences: Default::default(),
            jobs: vec![projected.clone()],
        };
        snapshot
            .validate()
            .expect("projected 3-target BridgeJobStatus must pass bridge wire validation");

        assert_eq!(projected.state, BridgeJobState::Running);
        assert_eq!(projected.phase, "source_download");
        assert_eq!(projected.percent, Some(25));
        assert_eq!(projected.bytes_done, 100 * MIB);
        assert_eq!(projected.bytes_total, Some(400 * MIB));
        assert_eq!(projected.speed_bps, Some(12 * MIB));
        assert_eq!(projected.eta_seconds, Some(25));
        assert_eq!(projected.eta_kind, Some(BridgeEtaKind::Exact));
        assert_eq!((projected.items_done, projected.items_total), (0, 3));
        assert!(projected.can_cancel);
        assert!(projected.can_pause);
        assert!(!projected.can_resume);
        assert!(!projected.has_more_targets);
        assert_eq!(projected.next_target_cursor, None);

        // Full BridgeProgress wire population
        assert_eq!(projected.progress.attempt, Some(1));
        assert_eq!(projected.progress.sequence, Some(14));
        assert_eq!(projected.progress.generation, Some(1));
        assert_eq!(projected.progress.stage_instance, Some(20));
        assert_eq!(
            projected.progress.observation_id.as_deref(),
            Some("obs-d01-1")
        );
        assert_eq!(
            projected.progress.watermark,
            Some(BridgeObservationWatermark {
                attempt: 1,
                generation: 1,
                sequence: 14,
                stage_instance: 20,
                observation_id: "obs-d01-1".into(),
            })
        );
        assert_eq!(projected.progress.total_kind, Some(BridgeTotalKind::Exact));
        assert_eq!(projected.progress.exact_percent, Some(25.0));
        assert_eq!(projected.progress.display_percent, Some(25));
        assert_eq!(projected.progress.rate_per_sec, Some(12.0 * MIB as f64));
        assert_eq!(projected.progress.eta_seconds, Some(25));
        assert_eq!(projected.progress.eta_kind, Some(BridgeEtaKind::Exact));
        assert_eq!(
            projected.progress.eta_basis.as_deref(),
            Some("source_download:bytes")
        );
        assert_eq!(projected.progress.waiting_reason.as_deref(), Some("none"));
        assert_eq!(projected.progress.bytes_retried, 4 * MIB);
        assert!(!projected.progress.observation_stale);
        assert_eq!(projected.progress.targets_known, Some(3));
        assert_eq!(projected.progress.targets_done, Some(0));
        assert!(projected.progress.targets_final);
        assert_eq!(projected.progress.last_sample_at_ms, Some(1_741_564_800_000));
        assert_eq!(projected.progress.stage_meters.len(), 1);
        assert_eq!(projected.progress.stage_meters[0].eta_seconds, Some(25));
        assert_eq!(
            projected.progress.stage_meters[0].eta_kind,
            Some(BridgeEtaKind::Exact)
        );

        // All 3 per-target observations populated faithfully
        assert_eq!(projected.targets.len(), 3);
        let t1 = &projected.targets[0];
        assert_eq!(t1.target_key, "target-1");
        assert_eq!(t1.name, "episode-01.mp4");
        assert_eq!(t1.media_kind, "video");
        assert_eq!(t1.phase, "source_download");
        assert_eq!(t1.stage_instance, 10);
        assert_eq!(t1.unit, "bytes");
        assert_eq!(t1.completed, 60 * MIB);
        assert_eq!(t1.total, Some(150 * MIB));
        assert_eq!(t1.percent, Some(40.0));
        assert_eq!(t1.rate_per_sec, Some(8.0 * MIB as f64));
        assert_eq!(t1.eta_seconds, Some(12));
        assert_eq!(t1.eta_kind, Some(BridgeEtaKind::Exact));
        assert_eq!(t1.status, BridgeJobState::Running);
        assert_eq!(t1.stage_meters.len(), 1);
        assert_eq!(t1.stage_meters[0].eta_seconds, Some(12));
        assert_eq!(
            t1.watermark,
            Some(BridgeObservationWatermark {
                attempt: 1,
                generation: 1,
                sequence: 14,
                stage_instance: 10,
                observation_id: "obs-d01-1".into(),
            })
        );

        let t2 = &projected.targets[1];
        assert_eq!(t2.target_key, "target-2");
        assert_eq!(t2.stage_instance, 20);
        assert_eq!(t2.bytes_retried, 4 * MIB);
        assert_eq!(t2.eta_seconds, Some(28));
        assert_eq!(t2.eta_kind, Some(BridgeEtaKind::Exact));
        assert_eq!(t2.stage_meters.len(), 1);

        let t3 = &projected.targets[2];
        assert_eq!(t3.target_key, "target-3");
        assert_eq!(t3.status, BridgeJobState::Pending);
        assert_eq!(t3.phase, "queued");
        assert_eq!(t3.eta_seconds, None);
        assert_eq!(t3.eta_kind, Some(BridgeEtaKind::Queued));
        assert_eq!(t3.waiting_reason.as_deref(), Some("queued"));
        assert_eq!(t3.watermark, None);

        // Paused state toggles pause/resume capabilities and ETA kind cleanly.
        let paused_job = Job {
            state: "paused".into(),
            paused_by_user: true,
            ..job
        };
        let paused = project_job("nas-remote-1", &paused_job, None);
        assert_eq!(paused.state, BridgeJobState::Paused);
        assert!(!paused.can_pause);
        assert!(paused.can_resume);
        assert!(paused.can_cancel);
        assert_eq!(paused.eta_kind, Some(BridgeEtaKind::Paused));
    }
}
