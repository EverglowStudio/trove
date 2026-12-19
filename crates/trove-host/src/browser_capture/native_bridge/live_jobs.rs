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
struct JobObservationsState {
    statuses: HashMap<(String, String), BridgeJobStatus>,
    capture_commands: HashSet<(String, String)>,
    capture_sources: HashMap<(String, String), bool>,
}

#[derive(Default)]
pub(super) struct JobObservations(std::sync::Mutex<JobObservationsState>);

impl JobObservations {
    pub(super) fn observe(&self, mut current: BridgeJobStatus, now: u64) -> BridgeJobStatus {
        let mut state = self.0.lock().expect("bridge job observations");
        let key = (current.node_id.clone(), current.command_id.clone());
        if let Some(last) = state.statuses.get(&key) {
            // A stage mean falls during a stall even when no progress event arrived.
            current.updated_at_ms = last.updated_at_ms;
            let speed = std::mem::replace(&mut current.speed_bps, last.speed_bps);
            let rate = std::mem::replace(
                &mut current.progress.rate_per_sec,
                last.progress.rate_per_sec,
            );
            let unchanged = *last == current;
            current.speed_bps = speed;
            current.progress.rate_per_sec = rate;
            if unchanged {
                return current;
            }
        } else if state.statuses.len() >= native::MAX_BRIDGE_JOBS * 2
            && let Some(oldest) = state
                .statuses
                .iter()
                .min_by_key(|(_, j)| j.updated_at_ms)
                .map(|(k, _)| k.clone())
        {
            state.statuses.remove(&oldest);
        }
        current.updated_at_ms = now;
        state.statuses.insert(key, current.clone());
        current
    }

    pub(super) fn mark_capture_command(&self, node: &str, command_id: &str) {
        let mut state = self.0.lock().expect("bridge job observations");
        if state.capture_commands.len() >= native::MAX_BRIDGE_JOBS * 8 {
            state.capture_commands.clear();
        }
        state
            .capture_commands
            .insert((node.to_owned(), command_id.to_owned()));
    }

    pub(super) fn is_capture_command(&self, node: &str, command_id: &str) -> bool {
        let state = self.0.lock().expect("bridge job observations");
        state
            .capture_commands
            .contains(&(node.to_owned(), command_id.to_owned()))
    }

    fn cached_capture_source(&self, node: &str, source_id: &str) -> Option<bool> {
        let state = self.0.lock().expect("bridge job observations");
        state
            .capture_sources
            .get(&(node.to_owned(), source_id.to_owned()))
            .copied()
    }

    fn cache_capture_source(&self, node: &str, source_id: &str, is_capture: bool) {
        let mut state = self.0.lock().expect("bridge job observations");
        if state.capture_sources.len() >= native::MAX_BRIDGE_JOBS * 8 {
            state.capture_sources.clear();
        }
        state
            .capture_sources
            .insert((node.to_owned(), source_id.to_owned()), is_capture);
    }
}

pub(super) struct ProjectedJobEntry {
    pub(super) status: BridgeJobStatus,
    durable_cursors: Vec<Option<String>>,
    original_has_more: bool,
    original_next_cursor: Option<String>,
}

impl ProjectedJobEntry {
    fn status_with_target_limit(&self, keep: usize) -> BridgeJobStatus {
        if keep >= self.status.targets.len() {
            let mut status = self.status.clone();
            status.has_more_targets = self.original_has_more;
            status.next_target_cursor = self.original_next_cursor.clone();
            return status;
        }
        let mut status = self.status.clone();
        status.targets.truncate(keep);
        status.has_more_targets = true;
        status.next_target_cursor = self
            .durable_cursors
            .get(keep)
            .cloned()
            .flatten()
            .or_else(|| {
                status
                    .targets
                    .last()
                    .and_then(|t| sanitize_text(&t.target_key, 512))
            });
        status
    }
}

fn serialized_len<T: serde::Serialize>(value: &T) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

fn max_target_prefix_fitting(
    entry: &ProjectedJobEntry,
    min_keep: usize,
    max_job_bytes: usize,
) -> usize {
    let total = entry.status.targets.len();
    if min_keep >= total {
        return total;
    }
    let mut lo = min_keep;
    let mut hi = total;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        let candidate = entry.status_with_target_limit(mid);
        if serialized_len(&candidate) <= max_job_bytes {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    lo
}

pub(super) fn fit_single_job_to_budget(
    entry: ProjectedJobEntry,
    byte_budget: usize,
) -> BridgeJobStatus {
    let keep = max_target_prefix_fitting(&entry, 0, byte_budget);
    entry.status_with_target_limit(keep)
}

pub(super) fn fit_jobs_to_budget(
    entries: Vec<ProjectedJobEntry>,
    byte_budget: usize,
) -> Vec<BridgeJobStatus> {
    if entries.is_empty() || byte_budget < 2 {
        return Vec::new();
    }

    // Reserve base job slots (without nested targets) FIRST so one job with an oversized
    // target list can NEVER starve or evict itself or subsequent jobs from the frame.
    let mut base_sizes = Vec::with_capacity(entries.len());
    let mut used = 2usize; // JSON array `[]`
    let mut included = 0usize;
    for entry in &entries {
        let base_size = serialized_len(&entry.status_with_target_limit(0));
        let sep = usize::from(included > 0);
        if base_size == usize::MAX || used.saturating_add(sep).saturating_add(base_size) > byte_budget
        {
            break;
        }
        used += sep + base_size;
        base_sizes.push(base_size);
        included += 1;
    }
    if included == 0 {
        return Vec::new();
    }

    let mut kept = vec![0usize; included];
    let mut current_sizes = base_sizes;
    let mut remaining = byte_budget.saturating_sub(used);

    // Pass 1: fair-share distribution of remaining target bytes across jobs that have targets.
    let jobs_with_targets: Vec<usize> = (0..included)
        .filter(|&i| !entries[i].status.targets.is_empty())
        .collect();
    let mut remaining_jobs = jobs_with_targets.len();
    for i in jobs_with_targets {
        if remaining == 0 || remaining_jobs == 0 {
            break;
        }
        let quota = remaining / remaining_jobs;
        let max_size = current_sizes[i].saturating_add(quota);
        let best = max_target_prefix_fitting(&entries[i], kept[i], max_size);
        if best > kept[i] {
            let new_size = serialized_len(&entries[i].status_with_target_limit(best));
            if new_size != usize::MAX && new_size <= max_size {
                let delta = new_size.saturating_sub(current_sizes[i]);
                kept[i] = best;
                current_sizes[i] = new_size;
                remaining = remaining.saturating_sub(delta);
            }
        }
        remaining_jobs -= 1;
    }

    // Pass 2: greedily allocate any leftover byte budget in job priority order.
    for i in 0..included {
        if remaining == 0 {
            break;
        }
        if kept[i] >= entries[i].status.targets.len() {
            continue;
        }
        let max_size = current_sizes[i].saturating_add(remaining);
        let best = max_target_prefix_fitting(&entries[i], kept[i], max_size);
        if best > kept[i] {
            let new_size = serialized_len(&entries[i].status_with_target_limit(best));
            if new_size != usize::MAX && new_size <= max_size {
                let delta = new_size.saturating_sub(current_sizes[i]);
                kept[i] = best;
                current_sizes[i] = new_size;
                remaining = remaining.saturating_sub(delta);
            }
        }
    }

    let mut out: Vec<BridgeJobStatus> = (0..included)
        .map(|i| entries[i].status_with_target_limit(kept[i]))
        .collect();
    while serialized_len(&out) > byte_budget {
        if let Some(last) = out.pop() {
            let _ = last;
        } else {
            break;
        }
    }
    out
}

impl BridgeRuntime {
    pub(super) async fn project_jobs_with_budget(
        &self,
        jobs: Vec<(String, Job)>,
        byte_budget: usize,
    ) -> Vec<BridgeJobStatus> {
        let observed: Vec<ProjectedJobEntry> = stream::iter(
            jobs.into_iter()
                .map(|(node, job)| async move { self.observe_job_entry(&node, &job, false).await }),
        )
        .buffered(8)
        .collect()
        .await;
        fit_jobs_to_budget(observed, byte_budget)
    }

    pub(super) async fn observe_job_bounded(
        &self,
        node: &str,
        job: &Job,
        include_terminal_targets: bool,
    ) -> BridgeJobStatus {
        let entry = self
            .observe_job_entry(node, job, include_terminal_targets)
            .await;
        fit_single_job_to_budget(entry, native::MAX_CONTROL_BYTES.saturating_sub(1024))
    }

    async fn is_browser_capture_job(&self, node: &str, job: &Job) -> bool {
        if job.provider_id == "trove.browser" {
            return true;
        }
        if self.observations.is_capture_command(node, &job.command_id) {
            return true;
        }
        if !matches!(job.state.as_str(), "pending" | "running" | "paused")
            || job.source_id.is_empty()
        {
            return false;
        }
        if let Some(cached) = self.observations.cached_capture_source(node, &job.source_id) {
            return cached;
        }
        let key = api::Key {
            kind: "source".into(),
            id: job.source_id.clone(),
            ..Default::default()
        };
        let record = if node == self.local_node_id {
            let Some(_) = self.local_workspace_id() else {
                return false;
            };
            self.management.store.get(key).await.ok()
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == node) {
            let Some(_) = Self::remote_workspace_id(remote) else {
                return false;
            };
            tokio::time::timeout(Duration::from_millis(800), remote.rpc.get(key))
                .await
                .ok()
                .and_then(|res| res.ok())
                .map(|res| res.into_owned())
        } else {
            None
        };
        let Some(record::Value::Source(source)) = record.and_then(|rec| rec.value) else {
            return false;
        };
        let is_capture = source.label == "Browser capture";
        self.observations
            .cache_capture_source(node, &job.source_id, is_capture);
        is_capture
    }

    async fn observe_job_entry(
        &self,
        node: &str,
        job: &Job,
        include_terminal_targets: bool,
    ) -> ProjectedJobEntry {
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
                    let workspace = self.local_workspace_id()?;
                    self.management
                        .progress_in_workspace(&job.command_id, Some(workspace))
                        .await
                        .ok()
                } else {
                    let remote = self.remotes.iter().find(|r| r.node_id == node)?;
                    let workspace = Self::remote_workspace_id(remote)?;
                    remote
                        .rpc
                        .get_job_progress(JobKey {
                            command_id: job.command_id.clone(),
                            workspace_id: Some(workspace.to_owned()),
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
                    let workspace = self.local_workspace_id()?;
                    self.management
                        .job_targets(ListJobTargetsRequest {
                            command_id: job.command_id.clone(),
                            after_target_key: String::new(),
                            limit: MAX_BRIDGE_JOB_TARGETS as u32,
                            filter: JobTargetFilter::All.into(),
                            workspace_id: Some(workspace.to_owned()),
                            ..Default::default()
                        })
                        .await
                        .ok()
                } else {
                    let remote = self.remotes.iter().find(|r| r.node_id == node)?;
                    let workspace = Self::remote_workspace_id(remote)?;
                    remote
                        .rpc
                        .list_job_targets(ListJobTargetsRequest {
                            command_id: job.command_id.clone(),
                            after_target_key: String::new(),
                            limit: MAX_BRIDGE_JOB_TARGETS as u32,
                            filter: JobTargetFilter::All.into(),
                            workspace_id: Some(workspace.to_owned()),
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
        let capture_fut = self.is_browser_capture_job(node, job);
        let (progress, targets, is_capture) = tokio::join!(progress_fut, targets_fut, capture_fut);
        let mut entry =
            project_job_entry(node, job, progress.as_ref(), targets.as_ref(), is_capture);
        entry.status = self
            .observations
            .observe(entry.status, unix_ms().unwrap_or(0));
        entry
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
            let workspace = self.local_workspace_id()?;
            (self.management.store.get(key).await.ok()?, workspace)
        } else {
            let remote = self.remotes.iter().find(|r| r.node_id == node)?;
            let workspace = Self::remote_workspace_id(remote)?;
            let record = tokio::time::timeout(Duration::from_millis(1200), remote.rpc.get(key))
                .await
                .ok()?
                .ok()?
                .into_owned();
            (record, workspace)
        };
        let record::Value::Source(source) = record.value? else {
            return None;
        };
        let name = source.entry_name.trim();
        (source.id == job.source_id
            && source.provider == job.provider_id
            && source.workspace_id == workspace
            && !name.is_empty()
            && name.len() <= 240
            && !name.contains(['/', '\\', ':', '?', '#', '='])
            && !name.contains(char::is_control))
        .then(|| name.to_owned())
    }

    pub(super) async fn get_job(&self, node: &str, command_id: &str) -> BridgeResult {
        let job = if node == self.local_node_id {
            let Some(workspace) = self.local_workspace_id() else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            };
            self.management
                .job_in_workspace(command_id, Some(workspace))
                .await
                .ok()
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == node) {
            let Some(workspace) = Self::remote_workspace_id(remote) else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            };
            match tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.get_job(JobKey {
                    command_id: command_id.to_owned(),
                    workspace_id: Some(workspace.to_owned()),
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
                let (mut entry, title) = tokio::join!(
                    self.observe_job_entry(node, &job, true),
                    self.job_title(node, &job)
                );
                if let Some(title) = title {
                    entry.status.title = title;
                }
                BridgeResult::JobUpdated {
                    job: fit_single_job_to_budget(
                        entry,
                        native::MAX_CONTROL_BYTES.saturating_sub(1024),
                    ),
                }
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

#[cfg(test)]
pub(super) fn project_job_with_targets(
    node_id: &str,
    job: &Job,
    progress: Option<&JobProgress>,
    targets_response: Option<&ListJobTargetsResponse>,
) -> BridgeJobStatus {
    project_job_entry(
        node_id,
        job,
        progress,
        targets_response,
        job.provider_id == "trove.browser",
    )
    .status
}

#[cfg(test)]
pub(super) fn project_job_with_capture_flag(
    node_id: &str,
    job: &Job,
    progress: Option<&JobProgress>,
    targets_response: Option<&ListJobTargetsResponse>,
    is_browser_capture: bool,
) -> BridgeJobStatus {
    project_job_entry(node_id, job, progress, targets_response, is_browser_capture).status
}

fn job_supports_pause_resume(job: &Job, is_browser_capture: bool) -> bool {
    !is_browser_capture && job.provider_id != "trove.browser"
}

pub(super) fn project_job_entry(
    node_id: &str,
    job: &Job,
    progress: Option<&JobProgress>,
    targets_response: Option<&ListJobTargetsResponse>,
    is_browser_capture: bool,
) -> ProjectedJobEntry {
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

    let durable_by_key: HashMap<&str, &JobTarget> = targets_response
        .map(|resp| {
            resp.targets
                .iter()
                .map(|t| (t.target_key.as_str(), t))
                .collect()
        })
        .unwrap_or_default();
    let mut targets = Vec::new();
    let mut seen_target_keys = HashSet::new();
    let mut durable_cursors: Vec<Option<String>> = vec![None];
    let mut last_durable_cursor: Option<String> = None;
    let mut has_more_targets = false;
    let mut durable_truncated = false;

    // Prioritize LIVE active targets FIRST so running targets whose keys sort past durable page 1
    // never vanish behind earlier completed/queued durable rows.
    if let Some(p) = live {
        for active_slot in &p.active_targets {
            if seen_target_keys.contains(active_slot.target_key.as_str()) {
                continue;
            }
            if targets.len() >= MAX_BRIDGE_JOB_TARGETS {
                has_more_targets = true;
                break;
            }
            let projected = if let Some(durable) =
                durable_by_key.get(active_slot.target_key.as_str()).copied()
            {
                project_target_from_durable(
                    durable,
                    Some(active_slot),
                    state,
                    observation_id.as_deref(),
                )
            } else {
                project_target_from_active(active_slot, state, observation_id.as_deref())
            };
            if let Some(projected) = projected
                && seen_target_keys.insert(projected.target_key.clone())
            {
                targets.push(projected);
                durable_cursors.push(last_durable_cursor.clone());
            }
        }
    }

    // Fill remaining target slots from the durable target page (deduplicated against live active targets).
    if let Some(resp) = targets_response {
        for target in &resp.targets {
            if seen_target_keys.contains(target.target_key.as_str()) {
                // This durable row was already promoted into the leading active-target slice;
                // advancing the durable cursor past it preserves contiguous durable pagination.
                if let Some(cursor) = sanitize_text(&target.target_key, 512) {
                    last_durable_cursor = Some(cursor.clone());
                    if let Some(slot) = durable_cursors.last_mut() {
                        *slot = Some(cursor);
                    }
                }
                continue;
            }
            if targets.len() >= MAX_BRIDGE_JOB_TARGETS {
                has_more_targets = true;
                durable_truncated = true;
                break;
            }
            if let Some(projected) =
                project_target_from_durable(target, None, state, observation_id.as_deref())
                && seen_target_keys.insert(projected.target_key.clone())
            {
                if let Some(cursor) = sanitize_text(&projected.target_key, 512) {
                    last_durable_cursor = Some(cursor);
                }
                targets.push(projected);
                durable_cursors.push(last_durable_cursor.clone());
            }
        }
        if !durable_truncated {
            has_more_targets |= !resp.next_target_key.is_empty();
        }
    }

    let next_target_cursor = if durable_truncated {
        last_durable_cursor.clone().or_else(|| {
            targets
                .last()
                .and_then(|t| sanitize_text(&t.target_key, 512))
        })
    } else {
        targets_response
            .and_then(|resp| sanitize_text(&resp.next_target_key, 512))
            .or_else(|| {
                has_more_targets
                    .then(|| {
                        targets
                            .last()
                            .and_then(|t| sanitize_text(&t.target_key, 512))
                    })
                    .flatten()
            })
    };

    let targets_known = live.map(|p| p.targets_known).or_else(|| {
        (job.files_known > 0 || job.published_files > 0 || done)
            .then_some(job.files_known.max(job.published_files))
    });
    let targets_done = live
        .map(|p| p.targets_done)
        .or_else(|| (job.published_files > 0 || done).then_some(job.published_files));
    let resumable = job_supports_pause_resume(job, is_browser_capture);

    let status = BridgeJobStatus {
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
        can_pause: resumable && active,
        can_resume: resumable && state == BridgeJobState::Paused,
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
        next_target_cursor: next_target_cursor.clone(),
    };

    ProjectedJobEntry {
        status,
        durable_cursors,
        original_has_more: has_more_targets,
        original_next_cursor: next_target_cursor,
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

    #[test]
    fn oversized_64_target_job_adapts_within_control_frame_budget_without_dropping_jobs() {
        let cmd1 = uuid::Uuid::now_v7().to_string();
        let cmd2 = uuid::Uuid::now_v7().to_string();
        let job1 = Job {
            command_id: cmd1.clone(),
            source_id: "src-big".into(),
            provider_id: "trove.site-alpha".into(),
            workspace_id: "ws-budget".into(),
            state: "running".into(),
            attempt: Some(1),
            files_known: 64,
            ..Default::default()
        };
        let job2 = Job {
            command_id: cmd2.clone(),
            source_id: "src-second".into(),
            provider_id: "trove.site-alpha".into(),
            workspace_id: "ws-budget".into(),
            state: "running".into(),
            attempt: Some(1),
            files_known: 2,
            ..Default::default()
        };
        let long_name_prefix = "x".repeat(225);
        let big_targets = ListJobTargetsResponse {
            targets: (1..=64)
                .map(|i| JobTarget {
                    target_key: format!("target-{i:03}"),
                    name: format!("{long_name_prefix}-{i:03}.mp4"),
                    directory: false,
                    attempt: 1,
                    generation: 1,
                    stage_instance: i as u64,
                    observation_id: "obs-big".into(),
                    sequence: 9,
                    total_kind: TaskTotalKind::Exact.into(),
                    rate_per_sec: Some(2_000_000.0),
                    eta_seconds: Some(30),
                    eta_basis: "source_download:bytes".into(),
                    waiting_reason: ProgressWaitingReason::None.into(),
                    phase: TaskPhase::SourceDownload.into(),
                    unit: TaskUnit::Bytes.into(),
                    completed: 1_000_000,
                    total: Some(10_000_000),
                    percent: Some(10.0),
                    ..Default::default()
                })
                .collect(),
            next_target_key: String::new(),
            ..Default::default()
        };

        let entry1 = project_job_entry("node-a", &job1, None, Some(&big_targets), false);
        // Confirm the untrimmed 64-target job genuinely exceeds MAX_CONTROL_BYTES on its own.
        assert!(
            serialized_len(&entry1.status) > native::MAX_CONTROL_BYTES,
            "test fixture must exceed 32 KiB untrimmed (got {} bytes)",
            serialized_len(&entry1.status)
        );
        let entry2 = project_job_entry("node-a", &job2, None, None, false);

        let frame_limit = native::MAX_CONTROL_BYTES.saturating_sub(1024);
        let base_snapshot = BridgeStateSnapshot {
            host_connected: true,
            nodes: Vec::new(),
            preferences: Default::default(),
            jobs: Vec::new(),
        };
        let jobs_budget = frame_limit.saturating_sub(serialized_len(&base_snapshot));
        let fitted = fit_jobs_to_budget(vec![entry1, entry2], jobs_budget);

        // BOTH jobs MUST remain present — oversized nested targets must NEVER drop either job!
        assert_eq!(fitted.len(), 2);
        assert_eq!(fitted[0].command_id, cmd1);
        assert_eq!(fitted[1].command_id, cmd2);
        assert!(
            !fitted[0].targets.is_empty() && fitted[0].targets.len() < 64,
            "expected partial target page, got {} targets",
            fitted[0].targets.len()
        );
        assert!(fitted[0].has_more_targets);
        let expected_cursor = fitted[0].targets.last().unwrap().target_key.clone();
        assert_eq!(
            fitted[0].next_target_cursor.as_deref(),
            Some(expected_cursor.as_str())
        );

        let snapshot = BridgeStateSnapshot {
            host_connected: true,
            nodes: Vec::new(),
            preferences: Default::default(),
            jobs: fitted,
        };
        snapshot
            .validate()
            .expect("budget-fitted snapshot must pass bridge wire validation");

        let frame = native::BridgeStateFrame {
            version: 1,
            kind: native::BridgeStateKind::BridgeState,
            browser_id: uuid::Uuid::now_v7().to_string(),
            host_instance_id: uuid::Uuid::now_v7().to_string(),
            sequence: 1,
            issued_at_ms: 1_741_564_800_000,
            expires_at_ms: 1_741_564_860_000,
            state: snapshot,
        };
        let encoded = serde_json::to_vec(&frame).unwrap();
        assert!(
            encoded.len() <= native::MAX_CONTROL_BYTES,
            "full BridgeStateFrame must stay within 32 KiB, got {} bytes",
            encoded.len()
        );
    }

    #[tokio::test]
    async fn browser_capture_jobs_never_advertise_pause_or_resume_while_resumable_jobs_do() {
        // 1. Pure projection: `trove.browser` jobs in Running, Pending, Paused NEVER advertise pause/resume.
        for state in ["pending", "running", "paused"] {
            let job = Job {
                command_id: uuid::Uuid::now_v7().to_string(),
                source_id: "src-browser".into(),
                provider_id: "trove.browser".into(),
                workspace_id: "ws-local".into(),
                state: state.into(),
                paused_by_user: state == "paused",
                ..Default::default()
            };
            let projected = project_job("node-local", &job, None);
            assert!(
                !projected.can_pause && !projected.can_resume,
                "trove.browser job in state `{state}` must not advertise pause/resume"
            );
            assert!(projected.can_cancel);
        }

        // 2. Pure projection: site-provider browser capture job (`is_browser_capture = true`) NEVER advertises pause/resume.
        for state in ["pending", "running", "paused"] {
            let job = Job {
                command_id: uuid::Uuid::now_v7().to_string(),
                source_id: "src-site-capture".into(),
                provider_id: "trove.site-alpha".into(),
                workspace_id: "ws-local".into(),
                state: state.into(),
                paused_by_user: state == "paused",
                ..Default::default()
            };
            let capture_projected =
                project_job_with_capture_flag("node-local", &job, None, None, true);
            assert!(
                !capture_projected.can_pause && !capture_projected.can_resume,
                "site browser-capture job in state `{state}` must not advertise pause/resume"
            );

            // While a resumable subscription/file job with the SAME provider DOES advertise accurately!
            let resumable_projected =
                project_job_with_capture_flag("node-local", &job, None, None, false);
            assert_eq!(
                resumable_projected.can_pause,
                matches!(state, "pending" | "running")
            );
            assert_eq!(resumable_projected.can_resume, state == "paused");
        }

        // 3. End-to-end via `BridgeRuntime::observe_job_bounded` against a real `TroveHost`:
        //    a site-provider job backed by a `"Browser capture"` source suppresses pause/resume,
        //    while a normal subscription/file source advertises pause/resume accurately.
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
        let node_id = host.files().owner().identity().to_owned();
        let runtime = BridgeRuntime {
            observations: Default::default(),
            local_node_id: node_id.clone(),
            local_label: "Local".into(),
            local_destination: Destination {
                workspace_id: "ws-local".into(),
                parent_item_id: None,
                max_file_bytes: 1024 * 1024,
                route: RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                },
            },
            management: host.management(),
            remotes: Vec::new(),
        };

        let capture_source = runtime
            .ensure_local_source("trove.site-alpha", "media:capture-1", "captured")
            .await
            .unwrap();
        let resumable_source_id = uuid::Uuid::now_v7().to_string();
        host.management()
            .store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                record: Some(Record {
                    value: Some(record::Value::Source(Box::new(Source {
                        id: resumable_source_id.clone(),
                        workspace_id: "ws-local".into(),
                        provider: "trove.site-alpha".into(),
                        remote_id: "creator:42".into(),
                        label: "Subscription".into(),
                        entry_name: "creator-42".into(),
                        enabled: true,
                        execution_node_id: node_id.clone(),
                        ..Default::default()
                    }))),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();

        let capture_job = Job {
            command_id: uuid::Uuid::now_v7().to_string(),
            source_id: capture_source.id,
            provider_id: "trove.site-alpha".into(),
            workspace_id: "ws-local".into(),
            state: "running".into(),
            ..Default::default()
        };
        let capture_status = runtime.observe_job_bounded(&node_id, &capture_job, false).await;
        assert!(!capture_status.can_pause);
        assert!(!capture_status.can_resume);

        let sub_running = Job {
            command_id: uuid::Uuid::now_v7().to_string(),
            source_id: resumable_source_id.clone(),
            provider_id: "trove.site-alpha".into(),
            workspace_id: "ws-local".into(),
            state: "running".into(),
            ..Default::default()
        };
        let sub_running_status = runtime
            .observe_job_bounded(&node_id, &sub_running, false)
            .await;
        assert!(sub_running_status.can_pause);
        assert!(!sub_running_status.can_resume);

        let sub_paused = Job {
            command_id: uuid::Uuid::now_v7().to_string(),
            source_id: resumable_source_id,
            provider_id: "trove.site-alpha".into(),
            workspace_id: "ws-local".into(),
            state: "paused".into(),
            paused_by_user: true,
            ..Default::default()
        };
        let sub_paused_status = runtime
            .observe_job_bounded(&node_id, &sub_paused, false)
            .await;
        assert!(!sub_paused_status.can_pause);
        assert!(sub_paused_status.can_resume);

        host.close().await.unwrap();
    }

    #[test]
    fn active_target_beyond_first_durable_page_is_preserved_in_projected_targets() {
        let cmd = uuid::Uuid::now_v7().to_string();
        let job = Job {
            command_id: cmd.clone(),
            source_id: "src-70".into(),
            provider_id: "trove.site-alpha".into(),
            workspace_id: "ws-70".into(),
            state: "running".into(),
            attempt: Some(1),
            files_known: 70,
            published_files: 69,
            ..Default::default()
        };
        // Durable page 1 contains the first 64 targets (`t-001`..`t-064`) out of 70 total;
        // the actively running target `t-070` sorts 70th (past page 1!).
        let page1 = ListJobTargetsResponse {
            targets: (1..=64)
                .map(|i| JobTarget {
                    target_key: format!("t-{i:03}"),
                    name: format!("item-{i:03}.jpg"),
                    directory: false,
                    attempt: 1,
                    generation: 1,
                    phase: TaskPhase::Done.into(),
                    unit: TaskUnit::Bytes.into(),
                    completed: 1024,
                    total: Some(1024),
                    percent: Some(100.0),
                    sealed: true,
                    projected: true,
                    ..Default::default()
                })
                .collect(),
            next_target_key: "t-064".into(),
            ..Default::default()
        };
        let progress = JobProgress {
            namespace: "trove".into(),
            command_id: cmd,
            execution_node_id: "node-70".into(),
            attempt: Some(1),
            sequence: 70,
            generation: 1,
            stage_instance: 70,
            observation_id: Some("obs-70".into()),
            state: api::TaskState::Running.into(),
            phase: TaskPhase::SourceDownload.into(),
            total_kind: TaskTotalKind::Exact.into(),
            targets_known: 70,
            targets_done: 69,
            targets_final: true,
            active_targets: vec![ActiveTargetProgress {
                target_key: "t-070".into(),
                stage: Some(api::TaskStage {
                    phase: TaskPhase::SourceDownload.into(),
                    unit: TaskUnit::Bytes.into(),
                    stage_instance: 70,
                    completed: 5_000_000,
                    total: Some(10_000_000),
                    total_kind: TaskTotalKind::Exact.into(),
                    percent: Some(50.0),
                    ..Default::default()
                })
                .into(),
                received_bytes: 5_000_000,
                received_total: Some(10_000_000),
                stage_instance: 70,
                total_kind: TaskTotalKind::Exact.into(),
                rate_per_sec: Some(2_500_000.0),
                eta_seconds: Some(2),
                eta_basis: "source_download:bytes".into(),
                waiting_reason: ProgressWaitingReason::None.into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let projected = project_job_with_targets("node-70", &job, Some(&progress), Some(&page1));
        assert_eq!(projected.targets.len(), MAX_BRIDGE_JOB_TARGETS);
        // Active running target `t-070` MUST appear first and NEVER be dropped behind page 1!
        assert_eq!(projected.targets[0].target_key, "t-070");
        assert_eq!(projected.targets[0].status, BridgeJobState::Running);
        assert_eq!(projected.targets[0].percent, Some(50.0));
        assert_eq!(projected.targets[0].eta_seconds, Some(2));
        // Remaining 63 slots hold `t-001`..`t-063` with no duplicates, and cursor points at `t-063`
        // so durable pagination does not skip `t-064`.
        assert_eq!(projected.targets[1].target_key, "t-001");
        assert_eq!(projected.targets[63].target_key, "t-063");
        assert!(projected.has_more_targets);
        assert_eq!(projected.next_target_cursor.as_deref(), Some("t-063"));

        let snapshot = BridgeStateSnapshot {
            host_connected: true,
            nodes: Vec::new(),
            preferences: Default::default(),
            jobs: vec![projected],
        };
        snapshot
            .validate()
            .expect("projected 70-target job with active 70th target must validate");
    }
}
