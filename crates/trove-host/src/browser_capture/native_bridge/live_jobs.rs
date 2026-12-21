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
const CAPTURE_HISTORY_RESERVE: usize = 16;
const MAX_CAPTURE_SCAN_PAGES: usize = 8;
const JS_MAX_SAFE_INT: u64 = (1u64 << 53) - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SnapshotJobPriority {
    Active = 0,
    ReservedCapture = 1,
    History = 2,
}

#[derive(Clone, Debug)]
pub(super) struct SnapshotJob {
    pub(super) priority: SnapshotJobPriority,
    pub(super) job: Job,
}

// Query active jobs newest-first (merging both `pending` and `running` before truncation),
// reserve bounded slots for recent browser captures (following continuation cursors when a
// bounded scan window contains non-capture jobs), then fill remaining slots with newest-first
// history. Preserve retention priority so reserved captures survive downstream truncation and
// byte-budget trimming.
pub(super) async fn snapshot_jobs<F, Fut>(list: F) -> Vec<SnapshotJob>
where
    F: Fn(JobPage) -> Fut,
    Fut: Future<Output = Option<api::Jobs>>,
{
    let active = |state: &str| JobPage {
        state: Some(state.into()),
        limit: JOBS_PER_NODE as u32,
        newest_first: true,
        ..Default::default()
    };
    let (pending, running) = tokio::join!(list(active("pending")), list(active("running")));
    let mut active_by_id: HashMap<String, Job> = HashMap::new();
    // Insert pending first, then running so running wins if a command advanced between queries.
    for job in pending.into_iter().flat_map(|page| page.jobs) {
        if matches!(job.state.as_str(), "pending" | "running") {
            active_by_id.insert(job.command_id.clone(), job);
        }
    }
    for job in running.into_iter().flat_map(|page| page.jobs) {
        if matches!(job.state.as_str(), "pending" | "running") {
            active_by_id.insert(job.command_id.clone(), job);
        }
    }
    let mut active_jobs: Vec<Job> = active_by_id.into_values().collect();
    active_jobs.sort_by(|a, b| b.command_id.cmp(&a.command_id));
    active_jobs.truncate(JOBS_PER_NODE);

    let mut seen = HashSet::new();
    let mut jobs = Vec::with_capacity(JOBS_PER_NODE);
    for job in active_jobs {
        seen.insert(job.command_id.clone());
        jobs.push(SnapshotJob {
            priority: SnapshotJobPriority::Active,
            job,
        });
    }
    if jobs.len() == JOBS_PER_NODE {
        return jobs;
    }

    let capture_limit = CAPTURE_HISTORY_RESERVE.min(JOBS_PER_NODE - jobs.len());
    if capture_limit > 0 {
        let mut collected_captures = 0usize;
        let mut capture_after = String::new();
        for _ in 0..MAX_CAPTURE_SCAN_PAGES {
            let remaining = capture_limit.saturating_sub(collected_captures);
            if remaining == 0 {
                break;
            }
            let Some(captures) = list(JobPage {
                after: capture_after.clone(),
                limit: remaining as u32,
                newest_first: true,
                origin: Some("capture".into()),
                ..Default::default()
            })
            .await
            else {
                break;
            };
            for job in captures.jobs {
                if seen.insert(job.command_id.clone()) {
                    jobs.push(SnapshotJob {
                        priority: SnapshotJobPriority::ReservedCapture,
                        job,
                    });
                    collected_captures += 1;
                    if jobs.len() == JOBS_PER_NODE || collected_captures >= capture_limit {
                        break;
                    }
                }
            }
            if jobs.len() == JOBS_PER_NODE
                || collected_captures >= capture_limit
                || captures.next.is_empty()
                || (!capture_after.is_empty() && captures.next >= capture_after)
            {
                break;
            }
            capture_after = captures.next;
        }
        if jobs.len() == JOBS_PER_NODE {
            return jobs;
        }
    }

    // A newest-first history page can overlap active or reserved capture rows.
    // One extra full page covers overlaps without scanning the full history on every poll.
    let mut after = String::new();
    for limit in [JOBS_PER_NODE - jobs.len(), JOBS_PER_NODE] {
        let Some(page) = list(JobPage {
            after: after.clone(),
            limit: limit as u32,
            newest_first: true,
            ..Default::default()
        })
        .await
        else {
            break;
        };
        for job in page.jobs {
            if seen.insert(job.command_id.clone()) {
                jobs.push(SnapshotJob {
                    priority: SnapshotJobPriority::History,
                    job,
                });
                if jobs.len() == JOBS_PER_NODE {
                    return jobs;
                }
            }
        }
        if page.next.is_empty() || (!after.is_empty() && page.next >= after) {
            break;
        }
        after = page.next;
    }
    jobs
}

pub(super) fn sort_bridge_jobs_for_display(jobs: &mut [BridgeJobStatus]) {
    jobs.sort_by(|a, b| {
        let a_inactive = !matches!(a.state, BridgeJobState::Running | BridgeJobState::Pending);
        let b_inactive = !matches!(b.state, BridgeJobState::Running | BridgeJobState::Pending);
        a_inactive
            .cmp(&b_inactive)
            .then_with(|| b.command_id.cmp(&a.command_id))
    });
}

fn looks_like_sensitive_job_title(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if lower.contains("://")
        || lower.contains("%3a%2f%2f")
        || lower.starts_with("http:")
        || lower.starts_with("https:")
        || lower.starts_with("ftp:")
        || lower.starts_with("file:")
        || lower.starts_with("data:")
        || lower.starts_with("blob:")
    {
        return true;
    }
    if (lower.contains('?') || lower.contains('&')) && lower.contains('=') {
        return true;
    }
    if (lower.contains("%3f") || lower.contains("%26")) && lower.contains("%3d") {
        return true;
    }
    for marker in [
        "authorization:",
        "bearer ",
        "basic ",
        "cookie:",
        "set-cookie:",
        "x-api-key:",
        "x-trove-management:",
        "sig=",
        "token=",
        "auth=",
        "cookie=",
        "password=",
        "secret=",
        "apikey=",
        "api_key=",
        "access_key=",
    ] {
        if lower.contains(marker) {
            return true;
        }
    }
    false
}

fn sanitize_bridge_job_title(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || looks_like_sensitive_job_title(trimmed)
        || trove_core::library::catalog::facts::validate_replay_public_text(trimmed, "job title")
            .is_err()
    {
        return None;
    }
    let clean = sanitize_text(trimmed, 256)?;
    if looks_like_sensitive_job_title(&clean)
        || trove_core::library::catalog::facts::validate_replay_public_text(&clean, "job title")
            .is_err()
    {
        return None;
    }
    Some(clean)
}

#[derive(Default)]
struct JobObservationsState {
    statuses: HashMap<(String, String), BridgeJobStatus>,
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
        status.next_target_cursor = self.durable_cursors.get(keep).cloned().flatten();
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
        if base_size == usize::MAX
            || used.saturating_add(sep).saturating_add(base_size) > byte_budget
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
        jobs: Vec<(String, SnapshotJob)>,
        byte_budget: usize,
    ) -> Vec<BridgeJobStatus> {
        let observed: Vec<ProjectedJobEntry> =
            stream::iter(jobs.into_iter().map(|(node, item)| async move {
                self.observe_job_entry(&node, &item.job, false).await
            }))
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
        let (progress, targets) = tokio::join!(progress_fut, targets_fut);
        let mut entry = project_job_entry(node, job, progress.as_ref(), targets.as_ref());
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
        if source.id != job.source_id
            || source.provider != job.provider_id
            || source.workspace_id != workspace
            || name.len() > 240
            || name.contains(['/', '\\', ':', '?', '#', '='])
            || name.contains(char::is_control)
        {
            return None;
        }
        sanitize_bridge_job_title(name)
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
                let has_safe_title = job
                    .title
                    .as_deref()
                    .and_then(sanitize_bridge_job_title)
                    .is_some();
                let entry = if has_safe_title {
                    self.observe_job_entry(node, &job, true).await
                } else {
                    let (mut entry, title) = tokio::join!(
                        self.observe_job_entry(node, &job, true),
                        self.job_title(node, &job)
                    );
                    if let Some(title) = title {
                        entry.status.title = title;
                    }
                    entry
                };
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

    pub(super) async fn load_job_targets(
        &self,
        request_id: &str,
        node: &str,
        command_id: &str,
        cursor: Option<&str>,
        limit: Option<u32>,
    ) -> BridgeResult {
        if let Some(c) = cursor
            && native::validate_target_key(c).is_err()
        {
            return BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            };
        }
        let page_limit = match limit {
            None => native::DEFAULT_BRIDGE_JOB_TARGETS_LIMIT,
            Some(n) if (1..=MAX_BRIDGE_JOB_TARGETS as u32).contains(&n) => n,
            Some(_) => {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            }
        };
        let after_target_key = cursor.unwrap_or_default().to_owned();

        let (targets_resp, job_opt, progress_opt) = if node == self.local_node_id {
            let Some(workspace) = self.local_workspace_id() else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            };
            let targets_req = ListJobTargetsRequest {
                command_id: command_id.to_owned(),
                after_target_key,
                limit: page_limit,
                filter: JobTargetFilter::All.into(),
                workspace_id: Some(workspace.to_owned()),
                ..Default::default()
            };
            let (targets_res, job_res, progress_res) = tokio::join!(
                self.management.job_targets(targets_req),
                self.management
                    .job_in_workspace(command_id, Some(workspace)),
                self.management
                    .progress_in_workspace(command_id, Some(workspace)),
            );
            let targets = match targets_res {
                Ok(resp) => resp,
                Err(error) => {
                    return BridgeResult::Error {
                        code: map_management_error(error),
                        block_reason: None,
                    };
                }
            };
            (targets, job_res.ok(), progress_res.ok())
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == node) {
            let Some(workspace) = Self::remote_workspace_id(remote) else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            };
            let targets_req = ListJobTargetsRequest {
                command_id: command_id.to_owned(),
                after_target_key,
                limit: page_limit,
                filter: JobTargetFilter::All.into(),
                workspace_id: Some(workspace.to_owned()),
                ..Default::default()
            };
            let job_key = JobKey {
                command_id: command_id.to_owned(),
                workspace_id: Some(workspace.to_owned()),
                ..Default::default()
            };
            let (targets_res, job_res, progress_res) = tokio::join!(
                tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_job_targets(targets_req)),
                tokio::time::timeout(
                    Duration::from_millis(1200),
                    remote.rpc.get_job(job_key.clone()),
                ),
                tokio::time::timeout(
                    Duration::from_millis(1200),
                    remote.rpc.get_job_progress(job_key),
                ),
            );
            let targets = match targets_res {
                Ok(Ok(resp)) => resp.into_owned(),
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
            };
            let job_opt = job_res
                .ok()
                .and_then(std::result::Result::ok)
                .map(|r| r.into_owned());
            let progress_opt = progress_res
                .ok()
                .and_then(std::result::Result::ok)
                .map(|r| r.into_owned());
            (targets, job_opt, progress_opt)
        } else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        };

        let job_state = job_opt
            .as_ref()
            .map(|job| match job.state.as_str() {
                "pending" => BridgeJobState::Pending,
                "running" => BridgeJobState::Running,
                "completed" => BridgeJobState::Completed,
                "cancelled" => BridgeJobState::Cancelled,
                "paused" => BridgeJobState::Paused,
                "failed" => BridgeJobState::Failed,
                _ => BridgeJobState::Unknown,
            })
            .unwrap_or(BridgeJobState::Unknown);
        let active_job = matches!(job_state, BridgeJobState::Pending | BridgeJobState::Running);
        let live = progress_opt.as_ref().filter(|p| {
            active_job
                && p.command_id == command_id
                && p.execution_node_id == node
                && !p.restored
                && p.state != api::TaskState::Unobserved
                && !matches!(
                    (p.attempt, job_opt.as_ref().and_then(|j| j.attempt)),
                    (Some(a), Some(b)) if a != b
                )
        });
        let observation_id = live
            .and_then(|p| p.observation_id.as_deref())
            .and_then(|s| sanitize_text(s, 128));
        let active_by_key: HashMap<&str, &ActiveTargetProgress> = live
            .map(|p| {
                p.active_targets
                    .iter()
                    .map(|slot| (slot.target_key.as_str(), slot))
                    .collect()
            })
            .unwrap_or_default();

        let mut projected = Vec::with_capacity(targets_resp.targets.len());
        for target in &targets_resp.targets {
            let active_slot = active_by_key.get(target.target_key.as_str()).copied();
            let Some(item) = project_target_from_durable(
                target,
                active_slot,
                job_state,
                observation_id.as_deref(),
            ) else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
                    block_reason: None,
                };
            };
            projected.push(item);
        }

        let original_has_more = !targets_resp.next_target_key.is_empty();
        let original_next_cursor = original_has_more.then(|| targets_resp.next_target_key.clone());

        match native::fit_job_targets_page_to_budget(
            request_id,
            node.to_owned(),
            command_id.to_owned(),
            cursor,
            projected,
            original_has_more,
            original_next_cursor,
            native::MAX_JOB_TARGETS_PAGE_BYTES,
        ) {
            Ok(frame) => frame.result,
            Err(native::Error::InvalidRequest) => BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            },
            Err(_) => BridgeResult::Error {
                code: BridgeErrorCode::Failed,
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
        (a.attempt, a.generation, a.sequence) > (target.attempt, target.generation, target.sequence)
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
    project_job_entry(node_id, job, progress, targets_response).status
}

pub(super) fn project_job_entry(
    node_id: &str,
    job: &Job,
    progress: Option<&JobProgress>,
    targets_response: Option<&ListJobTargetsResponse>,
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
        last_durable_cursor.clone()
    } else if has_more_targets {
        targets_response
            .and_then(|resp| sanitize_text(&resp.next_target_key, 512))
            .or_else(|| last_durable_cursor.clone())
    } else {
        None
    };

    let targets_known = live.map(|p| p.targets_known).or_else(|| {
        (job.files_known > 0 || job.published_files > 0 || done)
            .then_some(job.files_known.max(job.published_files))
    });
    let targets_done = live
        .map(|p| p.targets_done)
        .or_else(|| (job.published_files > 0 || done).then_some(job.published_files));

    let title = job
        .title
        .as_deref()
        .and_then(sanitize_bridge_job_title)
        .unwrap_or_else(|| job.command_id.clone());
    let origin = job
        .origin
        .as_deref()
        .filter(|value| matches!(*value, "capture" | "subscription" | "source"))
        .map(str::to_owned);

    let status = BridgeJobStatus {
        command_id: job.command_id.clone(),
        node_id: node_id.to_owned(),
        provider,
        title,
        origin,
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
        can_retry: job.can_retry && job.replaced_by_command_id.is_none(),
        can_cancel: matches!(
            state,
            BridgeJobState::Pending | BridgeJobState::Running | BridgeJobState::Paused
        ),
        can_pause: active && job.can_pause,
        can_resume: state == BridgeJobState::Paused && job.can_resume,
        replaced_by_command_id: job.replaced_by_command_id.clone(),
        replaces_command_id: job.replaces_command_id.clone(),
        local_date_type_path: None,
        updated_at_ms: 0,
        progress: BridgeProgress {
            attempt: live
                .and_then(|p| p.attempt)
                .or(job.attempt)
                .map(sanitize_js_u64),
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
                    browser_capture: true,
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
        let newest = &ids[JOBS_PER_NODE];
        let oldest = &ids[0];
        let after_cancel = runtime.collect_snapshot().await;
        assert_eq!(after_cancel.jobs.len(), JOBS_PER_NODE);
        assert_eq!(&after_cancel.jobs[0].command_id, newest);
        assert_eq!(after_cancel.jobs[0].title, "sample");
        assert_eq!(after_cancel.jobs[0].origin.as_deref(), Some("capture"));
        assert!(
            !after_cancel
                .jobs
                .iter()
                .any(|job| &job.command_id == oldest)
        );
        let BridgeResult::JobUpdated { job } =
            runtime.get_job(&runtime.local_node_id, oldest).await
        else {
            panic!("missing oldest capture outside newest-first history page");
        };
        assert_eq!(job.title, "sample");
        assert_eq!(job.origin.as_deref(), Some("capture"));
        assert_eq!(job.state, BridgeJobState::Cancelled);
        assert_eq!(&job.command_id, oldest);
        let mut original = runtime.management.job(oldest).await.unwrap();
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
            assert!(
                page.newest_first,
                "snapshot_jobs must request newest_first pages"
            );
            let (jobs, next) = match (page.state.as_deref(), page.origin.as_deref()) {
                (Some("running"), _) => (vec![row(99, "running")], ""),
                (Some("pending"), _) => (vec![row(99, "pending"), row(98, "pending")], ""),
                (None, Some("capture")) => (vec![row(97, "completed")], ""),
                (None, None) if page.after.is_empty() => {
                    let rows = (0..page.limit as usize)
                        .map(|i| row(99 - i, "completed"))
                        .collect();
                    (rows, "cmd-071")
                }
                (None, None) if page.after == "cmd-071" => (
                    vec![
                        row(70, "completed"),
                        row(69, "completed"),
                        row(68, "completed"),
                        row(67, "completed"),
                    ],
                    "",
                ),
                _ => panic!("unexpected job page: {page:?}"),
            };
            std::future::ready(Some(api::Jobs {
                jobs,
                next: next.into(),
                ..Default::default()
            }))
        })
        .await;
        assert_eq!(jobs[0].job.command_id, "cmd-099");
        assert_eq!(jobs[0].job.state, "running");
        assert_eq!(jobs[0].priority, SnapshotJobPriority::Active);
        assert_eq!(jobs[1].job.command_id, "cmd-098");
        assert_eq!(jobs[1].job.state, "pending");
        assert_eq!(jobs[1].priority, SnapshotJobPriority::Active);
        assert_eq!(jobs[2].job.command_id, "cmd-097");
        assert_eq!(jobs[2].priority, SnapshotJobPriority::ReservedCapture);
        assert_eq!(
            jobs.iter()
                .map(|j| &j.job.command_id)
                .collect::<HashSet<_>>()
                .len(),
            JOBS_PER_NODE
        );
        assert_eq!(jobs.len(), JOBS_PER_NODE);
    }

    #[tokio::test]
    async fn capture_history_reserve_protects_recent_captures_behind_many_subscriptions() {
        let mut capture_row = row(10, "completed");
        capture_row.origin = Some("capture".into());
        capture_row.title = Some("Captured Gallery".into());
        let jobs = snapshot_jobs(|page| {
            assert!(page.newest_first);
            let (jobs, next) = match (page.state.as_deref(), page.origin.as_deref()) {
                (Some("running" | "pending"), _) => (Vec::new(), ""),
                (None, Some("capture")) => (vec![capture_row.clone()], ""),
                (None, None) if page.after.is_empty() => {
                    let rows = (0..page.limit as usize)
                        .map(|i| {
                            let mut sub = row(99 - i, "completed");
                            sub.origin = Some("subscription".into());
                            sub.title = Some(format!("Sub {i}"));
                            sub
                        })
                        .collect();
                    (rows, "cmd-060")
                }
                _ => (Vec::new(), ""),
            };
            std::future::ready(Some(api::Jobs {
                jobs,
                next: next.into(),
                ..Default::default()
            }))
        })
        .await;
        assert_eq!(jobs.len(), JOBS_PER_NODE);
        assert_eq!(jobs[0].job.command_id, "cmd-010");
        assert_eq!(jobs[0].priority, SnapshotJobPriority::ReservedCapture);
        assert_eq!(jobs[1].job.command_id, "cmd-099");
        assert_eq!(jobs[1].priority, SnapshotJobPriority::History);
        assert!(
            jobs.iter().any(|j| j.job.command_id == "cmd-010"),
            "reserved capture must remain visible despite 32+ newer subscription runs"
        );
    }

    #[tokio::test]
    async fn active_jobs_sort_newest_first_before_truncation() {
        let jobs = snapshot_jobs(|page| {
            let jobs = match (page.state.as_deref(), page.origin.as_deref()) {
                (Some("running"), _) => (1..=JOBS_PER_NODE)
                    .rev()
                    .map(|i| row(i, "running"))
                    .collect(),
                (Some("pending"), _) => vec![row(99, "pending")],
                _ => Vec::new(),
            };
            std::future::ready(Some(api::Jobs {
                jobs,
                next: String::new(),
                ..Default::default()
            }))
        })
        .await;
        assert_eq!(jobs.len(), JOBS_PER_NODE);
        assert_eq!(jobs[0].job.command_id, "cmd-099");
        assert_eq!(jobs[0].job.state, "pending");
        assert_eq!(jobs[1].job.command_id, "cmd-032");
        assert_eq!(jobs[1].job.state, "running");
        assert!(
            !jobs.iter().any(|j| j.job.command_id == "cmd-001"),
            "oldest running job should be displaced by newer pending job"
        );
    }

    #[tokio::test]
    async fn capture_reserve_follows_continuation_cursors_across_empty_scan_pages() {
        let mut capture_row = row(50, "completed");
        capture_row.origin = Some("capture".into());
        capture_row.title = Some("Deep Capture".into());
        let jobs = snapshot_jobs(|page| {
            let (jobs, next) = match (page.state.as_deref(), page.origin.as_deref()) {
                (Some("running" | "pending"), _) => (Vec::new(), ""),
                (None, Some("capture")) if page.after.is_empty() => (Vec::new(), "cmd-200"),
                (None, Some("capture")) if page.after == "cmd-200" => (Vec::new(), "cmd-100"),
                (None, Some("capture")) if page.after == "cmd-100" => {
                    (vec![capture_row.clone()], "")
                }
                (None, None) if page.after.is_empty() => (vec![row(250, "completed")], ""),
                _ => (Vec::new(), ""),
            };
            std::future::ready(Some(api::Jobs {
                jobs,
                next: next.into(),
                ..Default::default()
            }))
        })
        .await;
        assert!(
            jobs.iter().any(|j| {
                j.job.command_id == "cmd-050" && j.priority == SnapshotJobPriority::ReservedCapture
            }),
            "snapshot_jobs must follow continuation cursors to find reserved captures"
        );
    }

    #[test]
    fn reserved_capture_survives_tight_budget_trimming_ahead_of_newer_history() {
        let make_entry = |id: &str, origin: &str, title: &str| {
            let mut job = Job {
                command_id: id.into(),
                provider_id: "trove.alpha".into(),
                state: "completed".into(),
                title: Some(title.into()),
                origin: Some(origin.into()),
                ..Default::default()
            };
            if origin == "capture" {
                job.provider_id = "trove.browser".into();
            }
            project_job_entry("node-1", &job, None, None)
        };
        let capture = make_entry("cmd-010", "capture", "Older Reserved Capture");
        let capture_size = serialized_len(&capture.status);
        let mut entries = vec![capture];
        let long_title = "Long Subscription Title ".repeat(8);
        for i in (69..=99).rev() {
            entries.push(make_entry(
                &format!("cmd-{i:03}"),
                "subscription",
                &format!("{long_title} #{i}"),
            ));
        }
        // Budget fits only ~4 jobs total; reserved capture MUST survive because entries are in
        // retention priority order before `fit_jobs_to_budget`.
        let budget = capture_size * 4;
        let mut kept = fit_jobs_to_budget(entries, budget);
        assert!(kept.len() < 10);
        assert!(
            kept.iter().any(|j| j.command_id == "cmd-010"),
            "reserved capture must survive tight budget trimming"
        );
        sort_bridge_jobs_for_display(&mut kept);
        assert!(
            kept.iter().any(|j| j.command_id == "cmd-010"),
            "reserved capture remains after chronological display sort"
        );
        assert_eq!(kept[0].command_id, "cmd-099");
    }

    #[test]
    fn sanitize_bridge_job_title_rejects_credentials_and_percent_encoded_secrets() {
        for secret in [
            "Authorization: Bearer SYNTHETIC_SECRET_12345",
            "Bearer SYNTHETIC_SECRET_12345",
            "clip%3Fsig%3Dsecret_token",
            "https:__fixture.example_item?sig=secret_token",
            "Cookie: session=abc123",
        ] {
            assert_eq!(
                sanitize_bridge_job_title(secret),
                None,
                "secret title must be rejected: {secret}"
            );
            let job = Job {
                command_id: "cmd-safe-fallback".into(),
                provider_id: "trove.browser".into(),
                state: "completed".into(),
                title: Some(secret.into()),
                origin: Some("capture".into()),
                ..Default::default()
            };
            let entry = project_job_entry("node-1", &job, None, None);
            assert_eq!(entry.status.title, "cmd-safe-fallback");
        }
        assert_eq!(
            sanitize_bridge_job_title("Captured Gallery Vol. 1").as_deref(),
            Some("Captured Gallery Vol. 1")
        );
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
        assert!(!projected.can_retry);

        let retryable_failed = Job {
            command_id: "cmd-retryable".into(),
            provider_id: "trove.example".into(),
            state: "failed".into(),
            can_retry: true,
            ..Default::default()
        };
        let projected = project_job("node", &retryable_failed, None);
        assert!(projected.can_retry);
        assert!(!projected.can_cancel);
        assert_eq!(projected.replaced_by_command_id, None);
        assert_eq!(projected.replaces_command_id, None);

        // Superseded failed job must never advertise can_retry and forwards replacement linkage.
        let superseded_failed = Job {
            command_id: "cmd-old".into(),
            provider_id: "trove.example".into(),
            state: "failed".into(),
            can_retry: true,
            replaced_by_command_id: Some("cmd-new".into()),
            ..Default::default()
        };
        let projected = project_job("node", &superseded_failed, None);
        assert!(!projected.can_retry);
        assert_eq!(projected.replaced_by_command_id.as_deref(), Some("cmd-new"));

        let replacement = Job {
            command_id: "cmd-new".into(),
            provider_id: "trove.example".into(),
            state: "completed".into(),
            can_retry: false,
            replaces_command_id: Some("cmd-old".into()),
            ..Default::default()
        };
        let projected = project_job("node", &replacement, None);
        assert!(!projected.can_retry);
        assert_eq!(projected.replaces_command_id.as_deref(), Some("cmd-old"));

        // Verify proto binary & JSON wire round-trip across Job fields 24..=29
        // (workspace_id=24, can_pause=25, can_resume=26, can_retry=27,
        // replaced_by_command_id=28, replaces_command_id=29) never alias.
        let full_job = Job {
            workspace_id: "ws-wire-check".into(),
            can_pause: true,
            can_resume: false,
            can_retry: true,
            replaced_by_command_id: Some("cmd-new".into()),
            replaces_command_id: Some("cmd-prev".into()),
            ..superseded_failed.clone()
        };
        let encoded_bin = buffa::Message::encode_to_vec(&full_job);
        let decoded_bin: Job = buffa::Message::decode_from_slice(&encoded_bin).unwrap();
        assert_eq!(decoded_bin.workspace_id, full_job.workspace_id);
        assert_eq!(decoded_bin.can_pause, full_job.can_pause);
        assert_eq!(decoded_bin.can_resume, full_job.can_resume);
        assert_eq!(decoded_bin.can_retry, full_job.can_retry);
        assert_eq!(
            decoded_bin.replaced_by_command_id,
            full_job.replaced_by_command_id
        );
        assert_eq!(
            decoded_bin.replaces_command_id,
            full_job.replaces_command_id
        );
        let encoded_json = serde_json::to_string(&full_job).unwrap();
        let decoded_json: Job = serde_json::from_str(&encoded_json).unwrap();
        assert_eq!(decoded_json.workspace_id, full_job.workspace_id);
        assert_eq!(decoded_json.can_pause, full_job.can_pause);
        assert_eq!(decoded_json.can_resume, full_job.can_resume);
        assert_eq!(decoded_json.can_retry, full_job.can_retry);
        assert_eq!(
            decoded_json.replaced_by_command_id,
            full_job.replaced_by_command_id
        );
        assert_eq!(
            decoded_json.replaces_command_id,
            full_job.replaces_command_id
        );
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
            can_pause: true,
            can_resume: false,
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
        assert_eq!(
            projected.progress.last_sample_at_ms,
            Some(1_741_564_800_000)
        );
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
            can_pause: false,
            can_resume: true,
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

        let entry1 = project_job_entry("node-a", &job1, None, Some(&big_targets));
        // Confirm the untrimmed 64-target job genuinely exceeds MAX_CONTROL_BYTES on its own.
        assert!(
            serialized_len(&entry1.status) > native::MAX_CONTROL_BYTES,
            "test fixture must exceed 32 KiB untrimmed (got {} bytes)",
            serialized_len(&entry1.status)
        );
        let entry2 = project_job_entry("node-a", &job2, None, None);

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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn authoritative_can_pause_and_can_resume_contrasts_uuid_capture_and_subscription_jobs() {
        // 1. Pure projection strictly consumes server-authoritative `Job.can_pause` and
        //    `Job.can_resume` regardless of provider_id or source_id naming.
        for (state, server_pause, server_resume, expect_pause, expect_resume) in [
            ("pending", false, false, false, false),
            ("running", false, false, false, false),
            ("running", true, false, true, false),
            ("paused", false, true, false, true),
            ("paused", false, false, false, false),
            ("completed", true, true, false, false),
            ("failed", true, true, false, false),
            ("cancelled", true, true, false, false),
        ] {
            let job = Job {
                command_id: uuid::Uuid::now_v7().to_string(),
                source_id: uuid::Uuid::now_v7().to_string(),
                provider_id: "trove.site-alpha".into(),
                workspace_id: "ws-local".into(),
                state: state.into(),
                paused_by_user: state == "paused",
                can_pause: server_pause,
                can_resume: server_resume,
                ..Default::default()
            };
            let projected = project_job("node-local", &job, None);
            assert_eq!(
                projected.can_pause, expect_pause,
                "state={state} server_pause={server_pause}"
            );
            assert_eq!(
                projected.can_resume, expect_resume,
                "state={state} server_resume={server_resume}"
            );
        }

        // 2. End-to-end via real `TroveHost` + `BridgeRuntime`:
        //    - UUID-source one-shot browser capture job -> can_pause = false, can_resume = false
        //    - Restartable subscription job -> can_pause = true (active), then can_resume = true (paused)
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
        host.management()
            .enable_route(api::RouteEnable {
                node_id: "direct".into(),
                enabled: true,
                ..Default::default()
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

        // 2a. UUID-source one-shot browser capture (no recovery start, arbitrary non-browser provider).
        let capture_source = runtime
            .ensure_local_source("trove.site-alpha", "media:capture-uuid-1", "captured")
            .await
            .unwrap();
        assert!(
            uuid::Uuid::parse_str(&capture_source.id).is_ok(),
            "one-shot capture source ID must be a UUID"
        );
        let capture_cmd = uuid::Uuid::now_v7().to_string();
        host.management()
            .submit(Submit {
                command_id: capture_cmd.clone(),
                source_id: capture_source.id.clone(),
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();

        // 2b. Register a minimal in-process plugin for `"trove.site-alpha"` so the real
        //     scheduler admits a genuine restartable subscription job.
        let sub_plugin_stop = CancellationToken::new();
        let sub_sock = dir.path().join("sub-plugin.sock");
        let sub_listener = tokio::net::UnixListener::bind(&sub_sock).unwrap();
        struct SubFixturePlugin;
        impl weft_plugin_sdk::Plugin for SubFixturePlugin {
            fn manifest(&self) -> weft_plugin_sdk::Manifest {
                weft_plugin_sdk::Manifest {
                    plugin_id: "trove.site-alpha".into(),
                    artifact: "v1".into(),
                    protocol_version: weft_plugin_sdk::PROTOCOL_VERSION,
                    capabilities: vec!["discover".into(), "read".into()],
                    ..Default::default()
                }
            }
            async fn discover_stream(
                &self,
                call: weft_plugin_sdk::Call,
                req: weft_plugin_sdk::DiscoverRequest,
            ) -> std::result::Result<weft_plugin_sdk::DiscoveryStream, weft_core::ConnectError>
            {
                let frame = weft_plugin_sdk::DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(weft_plugin_sdk::Target {
                        id: req.target,
                        display_name: "sub-item.bin".into(),
                        version: "v1".into(),
                        directory: false,
                        size: Some(4),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                };
                Ok(Box::pin(futures::stream::iter([Ok(frame)])))
            }
            async fn read(
                &self,
                call: weft_plugin_sdk::Call,
                _req: weft_plugin_sdk::ReadRequest,
            ) -> std::result::Result<weft_plugin_sdk::PluginStream, weft_core::ConnectError>
            {
                let frame = weft_plugin_sdk::ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    offset: 0,
                    data: b"test".to_vec(),
                    complete: true,
                    ..Default::default()
                };
                Ok(Box::pin(futures::stream::iter([Ok(frame)])))
            }
        }
        let sub_server = weft_plugin_sdk::Server::new(SubFixturePlugin).unwrap();
        let sub_plugin_task = tokio::spawn(sub_server.serve(sub_listener, sub_plugin_stop.clone()));
        host.management()
            .register(
                weft_plugin_host::Registration {
                    plugin_id: "trove.site-alpha".into(),
                    artifact: "v1".into(),
                    endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(sub_sock),
                    startup_timeout: Duration::from_secs(5),
                    shutdown_timeout: Duration::from_secs(2),
                },
                None,
            )
            .await
            .unwrap();

        let lib = trove_core::library::Library::local(host.files().owner(), "ws-local");
        lib.catalog().initialize().await.unwrap();
        let draft = trove_core::library::catalog::SubscriptionDraft {
            kind: trove_core::library::catalog::SubscriptionKind::PublicIdentity,
            title: "Restartable Creator".into(),
            source_provider: "trove.site-alpha".into(),
            external_id: trove_core::library::catalog::ExternalId {
                namespace: "site-alpha".into(),
                value: format!("creator-{}", uuid::Uuid::now_v7()),
            },
            config: trove_core::library::catalog::SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                manual_only: false,
                execution_node_id: "delegated-worker-node".into(),
                parent_item_id: None,
                account_ref: None,
                route_policy: trove_core::library::catalog::SubscriptionRoute::Direct,
                filters: Default::default(),
                initial_window: None,
            },
        };
        host.management()
            .ensure_subscription(api::EnsureSubscriptionRequest {
                workspace_id: "ws-local".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        host.management().start_scheduler("ws-local");
        let sub_cmd = tokio::time::timeout(Duration::from_secs(10), async {
            let mut poll = tokio::time::interval(Duration::from_millis(25));
            loop {
                poll.tick().await;
                if let Some(found) = host
                    .management()
                    .store
                    .pull_subscription_assignments("delegated-worker-node", "", 1)
                    .await
                    .unwrap()
                    .pop()
                {
                    break found.request.key.command_id;
                }
            }
        })
        .await
        .expect("scheduler must create a pending subscription job");

        // Verify via BridgeRuntime::collect_snapshot().
        let snapshot = runtime.collect_snapshot().await;
        let snap_capture = snapshot
            .jobs
            .iter()
            .find(|j| j.command_id == capture_cmd)
            .expect("one-shot capture job in snapshot");
        assert!(
            !snap_capture.can_pause && !snap_capture.can_resume,
            "UUID-source one-shot capture must have can_pause=false, can_resume=false"
        );
        let snap_sub = snapshot
            .jobs
            .iter()
            .find(|j| j.command_id == sub_cmd)
            .expect("subscription job in snapshot");
        assert!(
            snap_sub.can_pause && !snap_sub.can_resume,
            "active restartable subscription must have can_pause=true, can_resume=false"
        );

        // Verify via BridgeRuntime::get_job() as well.
        let BridgeResult::JobUpdated { job: got_capture } =
            runtime.get_job(&node_id, &capture_cmd).await
        else {
            panic!("expected JobUpdated for capture job");
        };
        assert!(!got_capture.can_pause && !got_capture.can_resume);

        let BridgeResult::JobUpdated { job: got_sub } = runtime.get_job(&node_id, &sub_cmd).await
        else {
            panic!("expected JobUpdated for subscription job");
        };
        assert!(got_sub.can_pause && !got_sub.can_resume);

        // Pausing the restartable subscription transitions to can_pause=false, can_resume=true.
        let BridgeResult::JobUpdated { job: paused_sub } = runtime
            .handle_job_action(&node_id, &sub_cmd, BridgeJobAction::Pause)
            .await
        else {
            panic!("expected JobUpdated when pausing subscription job");
        };
        assert_eq!(paused_sub.state, BridgeJobState::Paused);
        assert!(!paused_sub.can_pause && paused_sub.can_resume);

        // Attempting to pause the UUID one-shot capture fails closed without stranding it paused.
        let pause_capture = runtime
            .handle_job_action(&node_id, &capture_cmd, BridgeJobAction::Pause)
            .await;
        assert!(matches!(pause_capture, BridgeResult::Error { .. }));

        sub_plugin_stop.cancel();
        let _ = sub_plugin_task.await;
        host.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn load_job_targets_paginates_two_256_target_jobs_across_budget_truncation_remote_and_reconnect()
     {
        use tokio::net::UnixListener;
        use tokio::sync::Notify;
        use trove_management::api::ManagementServiceExt;
        use weft_core::ConnectError;
        use weft_plugin_host::{Endpoint, Registration};
        use weft_plugin_sdk::{
            Call, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest, Plugin, PluginStream,
            ReadFrame, ReadRequest, Server as SdkServer, Target,
        };

        const FILES_PER_JOB: usize = 255; // 1 root directory + 255 files = 256 durable targets.
        const EXPECTED_TARGETS: usize = FILES_PER_JOB + 1;

        struct Paged256Plugin {
            prefix: String,
            read_entered: Arc<Notify>,
            release_reads: Arc<Notify>,
        }

        impl Plugin for Paged256Plugin {
            fn manifest(&self) -> Manifest {
                Manifest {
                    plugin_id: "trove.paged-fixture".into(),
                    artifact: "v1".into(),
                    protocol_version: weft_plugin_sdk::PROTOCOL_VERSION,
                    capabilities: vec!["discover".into(), "read".into()],
                    ..Default::default()
                }
            }

            async fn discover_stream(
                &self,
                call: Call,
                request: DiscoverRequest,
            ) -> std::result::Result<DiscoveryStream, ConnectError> {
                if request.target == "dir-256" {
                    let entry = Target {
                        id: "dir-256".into(),
                        display_name: format!("{}-root-dir", self.prefix),
                        version: "v1".into(),
                        directory: true,
                        ..Default::default()
                    };
                    if request.describe_only {
                        let frame = DiscoveryFrame {
                            invocation: Some(call.invocation).into(),
                            sequence: 1,
                            entry: Some(entry).into(),
                            r#final: true,
                            ..Default::default()
                        };
                        return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                    }
                    let long_pad = "p".repeat(190);
                    let children: Vec<Target> = (0..FILES_PER_JOB)
                        .map(|idx| Target {
                            id: format!("file-{idx:03}"),
                            display_name: format!("{}-{long_pad}-{idx:03}.mp4", self.prefix),
                            version: "v1".into(),
                            directory: false,
                            size: Some(4096),
                            ..Default::default()
                        })
                        .collect();
                    // Emit in pages of 64 children so weft_ingest records all 256 targets durably.
                    let chunks: Vec<Vec<Target>> =
                        children.chunks(64).map(|chunk| chunk.to_vec()).collect();
                    let total_pages = chunks.len();
                    let frames: Vec<std::result::Result<DiscoveryFrame, ConnectError>> = chunks
                        .into_iter()
                        .enumerate()
                        .map(|(page_idx, page_targets)| {
                            let is_final = page_idx + 1 == total_pages;
                            Ok(DiscoveryFrame {
                                invocation: Some(call.invocation.clone()).into(),
                                sequence: (page_idx + 1) as u64,
                                entry: Some(entry.clone()).into(),
                                targets: page_targets,
                                cursor: if is_final {
                                    Vec::new()
                                } else {
                                    format!("page-{}", page_idx + 1).into_bytes()
                                },
                                r#final: is_final,
                                ..Default::default()
                            })
                        })
                        .collect();
                    return Ok(Box::pin(futures::stream::iter(frames)));
                }
                let long_pad = "p".repeat(190);
                let idx_suffix = request.target.strip_prefix("file-").unwrap_or("000");
                let display_name = format!("{}-{long_pad}-{idx_suffix}.mp4", self.prefix);
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    entry: Some(Target {
                        id: request.target,
                        display_name,
                        version: "v1".into(),
                        directory: false,
                        size: Some(4096),
                        ..Default::default()
                    })
                    .into(),
                    r#final: true,
                    ..Default::default()
                };
                Ok(Box::pin(futures::stream::iter([Ok(frame)])))
            }

            async fn read(
                &self,
                call: Call,
                _request: ReadRequest,
            ) -> std::result::Result<PluginStream, ConnectError> {
                let entered = self.read_entered.clone();
                let release = self.release_reads.clone();
                let cancelled = call.cancelled.clone();
                Ok(Box::pin(async_stream::try_stream! {
                    // Yield one chunk so live active progress is observable, then block until cancelled or released.
                    yield ReadFrame {
                        invocation: Some(call.invocation.clone()).into(),
                        sequence: 1,
                        offset: 0,
                        data: vec![0xAB; 1024],
                        ..Default::default()
                    };
                    entered.notify_waiters();
                    tokio::select! {
                        _ = cancelled.cancelled() => {
                            return;
                        }
                        _ = release.notified() => {}
                    }
                    yield ReadFrame {
                        invocation: Some(call.invocation.clone()).into(),
                        sequence: 2,
                        offset: 1024,
                        data: vec![0xCD; 3072],
                        ..Default::default()
                    };
                    yield ReadFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 3,
                        offset: 4096,
                        complete: true,
                        ..Default::default()
                    };
                }))
            }
        }

        let dir = tempfile::Builder::new()
            .prefix("lt256-")
            .tempdir_in("/tmp")
            .unwrap();
        let make_host = |name: &str| {
            let root = dir.path().join(name);
            async move {
                let host = TroveHost::initialize(crate::Config {
                    files: weft_file_host::Config {
                        data_root: root,
                        log_filter: "warn".into(),
                        ingest: weft_ingest::Config {
                            provider_capacity: Default::default(),
                            lease_ms: 30_000,
                            call_timeout: Duration::from_secs(30),
                            max_staging_bytes: 16 * 1024 * 1024,
                        },
                    },
                    routes: None,
                })
                .await
                .unwrap();
                host.management()
                    .enable_route(api::RouteEnable {
                        node_id: "direct".into(),
                        enabled: true,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                host
            }
        };

        let local_host = make_host("local").await;
        let remote_host = make_host("remote").await;
        let plugin_stop = CancellationToken::new();

        let attach = |host: &Arc<TroveHost>, sock_name: &str, prefix: &str| {
            let sock = dir.path().join(sock_name);
            let read_entered = Arc::new(Notify::new());
            let release_reads = Arc::new(Notify::new());
            let listener = UnixListener::bind(&sock).unwrap();
            let server = SdkServer::new(Paged256Plugin {
                prefix: prefix.to_owned(),
                read_entered: read_entered.clone(),
                release_reads: release_reads.clone(),
            })
            .unwrap();
            let task = tokio::spawn(server.serve(listener, plugin_stop.clone()));
            let host = host.clone();
            async move {
                host.management()
                    .register(
                        Registration {
                            plugin_id: "trove.paged-fixture".into(),
                            artifact: "v1".into(),
                            endpoint: Endpoint::DevelopmentSocket(sock),
                            startup_timeout: Duration::from_secs(5),
                            shutdown_timeout: Duration::from_secs(2),
                        },
                        None,
                    )
                    .await
                    .unwrap();
                (read_entered, release_reads, task)
            }
        };

        let (local_read_entered, local_release, local_plugin_task) =
            attach(&local_host, "local.sock", "dense-local").await;
        let (remote_read_entered, remote_release, remote_plugin_task) =
            attach(&remote_host, "remote.sock", "dense-remote").await;

        // Start Job 1 (256 targets) on local_host and Job 2 (256 targets) on remote_host.
        let start_256_job =
            |host: Arc<TroveHost>, workspace: &'static str, entered: Arc<Notify>| async move {
                let node_id = host.files().owner().identity().to_owned();
                let source_id = uuid::Uuid::now_v7().to_string();
                host.management()
                    .store
                    .mutate(Mutation {
                        command_id: uuid::Uuid::now_v7().to_string(),
                        expected_revision: 0,
                        record: Some(Record {
                            revision: 0,
                            value: Some(record::Value::Source(Box::new(Source {
                                id: source_id.clone(),
                                workspace_id: workspace.into(),
                                provider: "trove.paged-fixture".into(),
                                remote_id: "dir-256".into(),
                                label: "Paged 256".into(),
                                entry_name: "dir-256".into(),
                                enabled: true,
                                execution_node_id: node_id,
                                ..Default::default()
                            }))),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let cmd = uuid::Uuid::now_v7().to_string();
                host.management()
                    .submit(Submit {
                        command_id: cmd.clone(),
                        source_id,
                        artifact: "v1".into(),
                        max_file_bytes: 1024 * 1024,
                        start: Some(false),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let entered_notified = entered.notified();
                let _exec = host
                    .management()
                    .start(Start {
                        command_id: cmd.clone(),
                        anonymous: true,
                        route: Some(RouteChoice {
                            selection: Some(route_choice::Selection::Direct(true)),
                            ..Default::default()
                        })
                        .into(),
                        return_on_admission: true,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(10), entered_notified)
                    .await
                    .expect("job must complete 256-target discovery and enter gated read");
                cmd
            };

        let job1_cmd =
            start_256_job(local_host.clone(), "ws-local", local_read_entered.clone()).await;
        let job2_cmd = start_256_job(
            remote_host.clone(),
            "ws-remote",
            remote_read_entered.clone(),
        )
        .await;

        let local_node_id = local_host.files().owner().identity().to_owned();
        let remote_node_id = remote_host.files().owner().identity().to_owned();

        // Helper to mount remote_host over authenticated TLS and assemble a BridgeRuntime.
        let mount_remote_and_runtime =
            |remote_host: &Arc<TroveHost>,
             local_host: &Arc<TroveHost>,
             local_node_id: &str,
             remote_node_id: &str| {
                let remote_host = remote_host.clone();
                let local_host = local_host.clone();
                let local_node_id = local_node_id.to_owned();
                let remote_node_id = remote_node_id.to_owned();
                async move {
                    let rcgen::CertifiedKey { cert, signing_key } =
                        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
                    let cert_pem = cert.pem();
                    let bearer = "native-bridge-load-targets-token-0123456789abcdef";
                    let lan_cfg = weft_core::lan::LanConfig::from_pem(
                        cert_pem.as_bytes(),
                        signing_key.serialize_pem().as_bytes(),
                        bearer,
                    )
                    .unwrap();
                    let router = crate::platform_router_for_workspace(
                        remote_host.files().owner(),
                        "ws-remote",
                        Arc::new(|_| Ok(())),
                    );
                    let router = Arc::new(
                        trove_management::rpc::Rpc::new(
                            remote_host.management(),
                            Arc::new(|_| Ok(())),
                        )
                        .with_workspace_scope("ws-remote"),
                    )
                    .register(router);
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let remote_url = format!("https://{}", listener.local_addr().unwrap());
                    let remote_stop = weft_core::CancellationToken::new();
                    let remote_server = tokio::spawn(weft_core::lan::serve_lan_service(
                        listener,
                        weft_core::rpc::configured_service(router),
                        remote_stop.clone(),
                        lan_cfg,
                    ));
                    let remote_client =
                        weft_core::client::Client::peer(&remote_url, &cert_pem, bearer).unwrap();
                    let (transport, cfg) = remote_client.connection().unwrap();
                    let rpc = api::ManagementServiceClient::new(transport, cfg);
                    let runtime = BridgeRuntime {
                        observations: Default::default(),
                        local_node_id,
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
                        management: local_host.management(),
                        remotes: vec![RemoteBridgePeer {
                            node_id: remote_node_id,
                            label: "Remote".into(),
                            workspace_id: "ws-remote".into(),
                            parent_item_id: None,
                            max_file_bytes: 1024 * 1024,
                            has_scheduler: true,
                            default_route_mode: None,
                            rpc,
                        }],
                    };
                    (runtime, remote_client, remote_stop, remote_server)
                }
            };

        let (runtime, remote_client, remote_stop, remote_server) =
            mount_remote_and_runtime(&remote_host, &local_host, &local_node_id, &remote_node_id)
                .await;
        let (updates_tx, _updates_rx) = watch::channel(BridgeStateSnapshot::default());
        let req_stop = CancellationToken::new();

        async fn traverse_pages(
            runtime: &BridgeRuntime,
            updates_tx: &watch::Sender<BridgeStateSnapshot>,
            req_stop: &CancellationToken,
            node_id: &str,
            command_id: &str,
            start_cursor: Option<String>,
            limit: Option<u32>,
        ) -> (Vec<String>, Vec<usize>, Vec<Option<String>>, bool) {
            let mut cursor = start_cursor;
            let mut collected_keys: Vec<String> = Vec::new();
            let mut page_sizes: Vec<usize> = Vec::new();
            let mut cursors_seen: Vec<Option<String>> = Vec::new();
            let mut saw_live_running = false;
            loop {
                let request_id = uuid::Uuid::now_v7().to_string();
                let req = native::BridgeRequestFrame {
                    version: 1,
                    kind: native::BridgeRequestKind::BridgeRequest,
                    request_id: request_id.clone(),
                    action: native::BridgeAction::LoadJobTargets {
                        node_id: node_id.to_owned(),
                        command_id: command_id.to_owned(),
                        cursor: cursor.clone(),
                        limit,
                    },
                };
                req.validate(unix_ms().unwrap_or(0))
                    .expect("LoadJobTargets request must pass wire validation");
                let resp = runtime.handle_request(req, updates_tx, req_stop).await;
                resp.validate()
                    .expect("JobTargetsPage response must pass wire validation");
                let encoded_len = serde_json::to_vec(&resp).unwrap().len();
                assert!(
                    encoded_len <= native::MAX_JOB_TARGETS_PAGE_BYTES,
                    "response frame exceeded 32 KiB budget: {encoded_len} bytes"
                );
                let BridgeResult::JobTargetsPage {
                    node_id: resp_node,
                    command_id: resp_cmd,
                    targets,
                    has_more_targets,
                    next_target_cursor,
                } = resp.result
                else {
                    panic!("expected JobTargetsPage, got {:?}", resp.result);
                };
                assert_eq!(resp_node, node_id);
                assert_eq!(resp_cmd, command_id);
                if let Some(prev_cursor) = cursor.as_deref()
                    && let Some(first) = targets.first()
                {
                    assert!(
                        first.target_key.as_str() > prev_cursor,
                        "cursor must strictly advance across page boundary"
                    );
                }
                for target in &targets {
                    if let Some(prev) = collected_keys.last() {
                        assert!(
                            target.target_key.as_str() > prev.as_str(),
                            "target keys must be strictly increasing with zero skips/duplicates"
                        );
                    }
                    if target.status == BridgeJobState::Running && target.completed >= 1024 {
                        saw_live_running = true;
                    }
                    collected_keys.push(target.target_key.clone());
                }
                page_sizes.push(targets.len());
                cursors_seen.push(next_target_cursor.clone());
                if !has_more_targets {
                    assert_eq!(next_target_cursor, None);
                    break;
                }
                let next = next_target_cursor.expect("has_more_targets requires cursor");
                assert_eq!(
                    Some(next.as_str()),
                    targets.last().map(|t| t.target_key.as_str())
                );
                cursor = Some(next);
            }
            (collected_keys, page_sizes, cursors_seen, saw_live_running)
        }

        // 1. Traverse ALL 256 targets of Job 1 (local) with dense limit=64 -> MUST trigger 32 KiB truncation!
        let (job1_keys, job1_sizes, job1_cursors, job1_live) = traverse_pages(
            &runtime,
            &updates_tx,
            &req_stop,
            &local_node_id,
            &job1_cmd,
            None,
            Some(64),
        )
        .await;
        assert_eq!(job1_keys.len(), EXPECTED_TARGETS);
        assert_eq!(
            job1_keys.iter().collect::<HashSet<_>>().len(),
            EXPECTED_TARGETS,
            "every target in Job 1 must appear exactly once"
        );
        assert!(
            job1_sizes.iter().any(|&sz| sz > 0 && sz < 64) && job1_sizes.len() > 4,
            "dense 200-char targets with limit=64 must trigger 32 KiB budget shrinking, got page sizes {job1_sizes:?}"
        );
        assert!(
            job1_live,
            "live active target bytes/stage must be preserved during LoadJobTargets pagination"
        );

        // 2. Traverse ALL 256 targets of Job 2 (remote over TLS) with dense limit=64 -> exact 256 targets!
        let (job2_keys, job2_sizes, job2_cursors, job2_live) = traverse_pages(
            &runtime,
            &updates_tx,
            &req_stop,
            &remote_node_id,
            &job2_cmd,
            None,
            Some(64),
        )
        .await;
        assert_eq!(job2_keys.len(), EXPECTED_TARGETS);
        assert_eq!(
            job2_keys.iter().collect::<HashSet<_>>().len(),
            EXPECTED_TARGETS,
            "every target in Job 2 must appear exactly once"
        );
        assert!(
            job2_sizes.iter().any(|&sz| sz > 0 && sz < 64) && job2_sizes.len() > 4,
            "remote dense targets with limit=64 must trigger 32 KiB budget shrinking, got page sizes {job2_sizes:?}"
        );
        assert!(
            job2_live,
            "remote live active target bytes/stage must be preserved during LoadJobTargets pagination"
        );

        // 3. Verify fail-closed structured errors for invalid cursor / invalid limit / unknown node / unknown job.
        for (node, cmd, cursor, limit, expected_code) in [
            (
                local_node_id.as_str(),
                job1_cmd.as_str(),
                Some("not-a-64-hex-cursor"),
                Some(32),
                BridgeErrorCode::InvalidRequest,
            ),
            (
                local_node_id.as_str(),
                job1_cmd.as_str(),
                Some("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
                Some(32),
                BridgeErrorCode::InvalidRequest,
            ),
            (
                local_node_id.as_str(),
                job1_cmd.as_str(),
                None,
                Some(0),
                BridgeErrorCode::InvalidRequest,
            ),
            (
                local_node_id.as_str(),
                job1_cmd.as_str(),
                None,
                Some(65),
                BridgeErrorCode::InvalidRequest,
            ),
            (
                "unknown-node-id",
                job1_cmd.as_str(),
                None,
                Some(32),
                BridgeErrorCode::NotFound,
            ),
            (
                local_node_id.as_str(),
                "01950000-0000-7000-8000-000000000099",
                None,
                Some(32),
                BridgeErrorCode::NotFound,
            ),
        ] {
            let err_res = runtime
                .load_job_targets(&uuid::Uuid::now_v7().to_string(), node, cmd, cursor, limit)
                .await;
            assert!(
                matches!(err_res, BridgeResult::Error { code, .. } if code == expected_code),
                "expected {expected_code:?}, got {err_res:?}"
            );
        }

        // 4. Disconnect & reconnect: tear down remote TLS + BridgeRuntime, reconnect fresh,
        //    resume from saved mid-way cursor AND re-traverse from scratch cleanly!
        let job2_mid_cursor = job2_cursors[1].clone().expect("mid-way cursor");
        let job2_mid_offset = job2_sizes[0] + job2_sizes[1];
        drop(runtime);
        remote_client.close().await;
        remote_stop.cancel();
        let _ = remote_server.await;

        let (reconnected_runtime, remote_client2, remote_stop2, remote_server2) =
            mount_remote_and_runtime(&remote_host, &local_host, &local_node_id, &remote_node_id)
                .await;

        // Resume Job 2 from saved cursor after reconnect -> exact tail with zero skips/duplicates!
        let (resumed_tail, _, _, _) = traverse_pages(
            &reconnected_runtime,
            &updates_tx,
            &req_stop,
            &remote_node_id,
            &job2_cmd,
            Some(job2_mid_cursor),
            None, // default limit (32)
        )
        .await;
        assert_eq!(resumed_tail, job2_keys[job2_mid_offset..]);

        // Fresh traversal of Job 1 from cursor=None after reconnect -> exact full 256 targets!
        let job1_mid_cursor = job1_cursors[0].clone().expect("job1 first page cursor");
        let (job1_tail, _, _, _) = traverse_pages(
            &reconnected_runtime,
            &updates_tx,
            &req_stop,
            &local_node_id,
            &job1_cmd,
            Some(job1_mid_cursor),
            None,
        )
        .await;
        assert_eq!(job1_tail, job1_keys[job1_sizes[0]..]);

        let (job2_fresh, _, _, _) = traverse_pages(
            &reconnected_runtime,
            &updates_tx,
            &req_stop,
            &remote_node_id,
            &job2_cmd,
            None,
            None,
        )
        .await;
        assert_eq!(job2_fresh, job2_keys);

        // Clean shutdown: cancel jobs cleanly (unblocking gated reads via call.cancelled) before closing hosts.
        let _ = local_host.management().cancel(&job1_cmd).await;
        let _ = remote_host.management().cancel(&job2_cmd).await;
        local_release.notify_waiters();
        remote_release.notify_waiters();
        drop(reconnected_runtime);
        remote_client2.close().await;
        remote_stop2.cancel();
        let _ = remote_server2.await;
        plugin_stop.cancel();
        let _ = local_plugin_task.await;
        let _ = remote_plugin_task.await;
        remote_host.close().await.unwrap();
        local_host.close().await.unwrap();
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
