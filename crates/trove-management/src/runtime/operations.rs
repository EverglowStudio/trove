mod active;
mod logs;
pub(super) use logs::LogIndex;
mod record;
pub(crate) mod results;
mod stages;
pub(super) use stages::StageLog;
#[cfg(test)]
mod tail_tests;

use super::*;
use crate::store::HostPaths;
use futures::Stream;
use std::{
    collections::{BTreeSet, VecDeque},
    path::PathBuf,
};
use weft_core::diagnostics::file_io::{self, Counter, TaskKind};
use weft_route::RouteStore;

pub(crate) static PROCESS_SESSION: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| uuid::Uuid::now_v7().to_string());

#[derive(Clone)]
pub(crate) struct JobLog {
    pub(crate) job_id: String,
    pub(crate) provider_id: String,
    pub(crate) subscription_id: Option<String>,
    pub(crate) diagnostics: Option<crate::error::ProviderDiagnostics>,
}

#[derive(Default)]
pub(crate) struct OperationScope {
    provider: std::cell::OnceCell<String>,
    diagnostics: Option<crate::error::ProviderDiagnostics>,
}

impl OperationScope {
    pub(crate) fn new(diagnostics: Option<crate::error::ProviderDiagnostics>) -> Self {
        Self {
            provider: std::cell::OnceCell::new(),
            diagnostics,
        }
    }
}

tokio::task_local! { pub(crate) static JOB_LOG: JobLog; }
tokio::task_local! { pub(crate) static OPERATION_SCOPE: OperationScope; }

pub(crate) fn current_diagnostics() -> Option<crate::error::ProviderDiagnostics> {
    OPERATION_SCOPE
        .try_with(|scope| scope.diagnostics.clone())
        .ok()
        .flatten()
}

pub(crate) fn current_provider() -> Option<String> {
    OPERATION_SCOPE
        .try_with(|scope| scope.provider.get().cloned())
        .ok()
        .flatten()
}

pub(super) fn bind_operation_provider(provider: &str) {
    let _ = OPERATION_SCOPE.try_with(|scope| {
        scope.provider.get_or_init(|| provider.to_owned());
    });
}

impl JobLog {
    pub(crate) fn current() -> Option<Self> {
        JOB_LOG.try_with(Clone::clone).ok()
    }

    pub(super) fn target_phase(
        phase: TaskPhase,
        target_key: Option<&str>,
        stage_state: Option<&str>,
        received: Option<u64>,
        duration_ms: Option<u64>,
    ) {
        let target_key = target_key.filter(|value| super::valid_target_key(value));
        let _ = JOB_LOG.try_with(|job| {
            tracing::info!(
                target: "trove::management",
                job_id = %job.job_id,
                provider_id = %job.provider_id,
                subscription_id = job.subscription_id.as_deref(),
                phase = phase as i32,
                target_key = target_key,
                stage_state = stage_state,
                received_bytes = received,
                duration_ms = duration_ms
            );
        });
    }
}

fn page_limit(limit: u32) -> Result<u32> {
    match limit {
        0 => Ok(32),
        1..=store::MAX_PAGE => Ok(limit),
        _ => Err(Error::Invalid("page limit exceeds 128")),
    }
}

impl Management {
    fn log_reader(&self) -> Result<(PathBuf, LogIndex)> {
        self.store
            .operations
            .as_ref()
            .map(|p| (p.logs.clone(), self.log_index.for_host(p)))
            .ok_or(Error::NotFound)
    }

    pub(crate) async fn query_logs(&self, request: QueryLogsRequest) -> Result<LogPage> {
        let started = std::time::Instant::now();
        let limit = page_limit(request.limit)? as usize;
        if request.tail && !request.after.is_empty() {
            return Err(Error::Invalid("tail cannot be combined with after cursor"));
        }
        let after = logs::Cursor::parse(&request.after)?;
        let filter = request.filter.into_option().unwrap_or_default();
        record::validate(&filter)?;
        let (dir, index) = self.log_reader()?;
        let filter_provider = filter.provider_id.is_some();
        if request.tail {
            if let Some(provider_id) = filter.provider_id.as_deref()
                && !provider_is_known(&self.store, &self.plugins, provider_id).await?
            {
                return Ok(LogPage::default());
            }
            let stop = self.stop.child_token();
            let _request = stop.clone().drop_guard();
            let diagnostics = self.diagnostics.clone();
            let (mut entries, indexed_bytes) = tokio::task::spawn_blocking(move || {
                index.read_tail_measured(&dir, &filter, limit, &stop, &diagnostics)
            })
            .await??;
            verify_providers(&self.store, &self.plugins, &mut entries, filter_provider).await?;
            return Ok(LogPage {
                entries,
                next: String::new(),
                query_duration_ms: Some(started.elapsed().as_millis() as u64),
                indexed_bytes: Some(indexed_bytes),
                ..Default::default()
            });
        }
        let stop = self.stop.child_token();
        let _request = stop.clone().drop_guard();
        let diagnostics = self.diagnostics.clone();
        let mut batch = tokio::task::spawn_blocking(move || {
            index.read(
                &dir,
                &filter,
                after.as_ref(),
                limit + 1,
                &stop,
                &diagnostics,
            )
        })
        .await??;
        verify_providers(
            &self.store,
            &self.plugins,
            &mut batch.entries,
            filter_provider,
        )
        .await?;
        let next = if batch.entries.len() > limit {
            batch.entries.pop();
            batch
                .entries
                .last()
                .expect("nonempty full page")
                .cursor
                .clone()
        } else {
            String::new()
        };
        Ok(LogPage {
            entries: batch.entries,
            next,
            query_duration_ms: Some(started.elapsed().as_millis() as u64),
            indexed_bytes: Some(batch.indexed_bytes),
            ..Default::default()
        })
    }

    pub(crate) async fn tail_logs(
        &self,
        request: TailLogsRequest,
    ) -> Result<impl Stream<Item = Result<HostLogEntry>> + Send + use<>> {
        let after = logs::Cursor::parse(&request.after)?;
        let filter = request.filter.into_option().unwrap_or_default();
        record::validate(&filter)?;
        let (dir, index) = self.log_reader()?;
        let (dir, index, position) = tokio::task::spawn_blocking(move || {
            logs::tail_start(&index, &dir, after).map(|position| (dir, index, position))
        })
        .await??;
        let stop = self.stop.child_token();
        let tail = Tail {
            index,
            dir,
            filter,
            position,
            buffered: VecDeque::new(),
            next_read: NextRead::Now,
            store: self.store.clone(),
            plugins: self.plugins.clone(),
            diagnostics: self.diagnostics.clone(),
            _request: stop.clone().drop_guard(),
            stop,
        };
        Ok(futures::stream::try_unfold(tail, |tail| {
            tail.next(scheduler::now_ms)
        }))
    }

    pub(crate) async fn status_digest(&self, request: StatusDigestRequest) -> Result<StatusDigest> {
        let limit = page_limit(request.limit)?;
        for after in [&request.after_subscription, &request.after_account] {
            if !after.is_empty() {
                store::uuid(after)?;
            }
        }
        if request.active
            && (!request.after_subscription.is_empty() || !request.after_account.is_empty())
        {
            return Err(Error::Invalid("invalid status scope"));
        }
        let workspace = request.workspace_id.as_deref().filter(|w| !w.is_empty());
        if let Some(workspace) = workspace {
            store::text(workspace, 256)?;
        }
        let catalog = self
            .platform
            .route_catalog()
            .await
            .map_err(weft_route::RouteError::from)?;
        let routes = self
            .routes_runtime()
            .map(|runtime| runtime.status().borrow().clone());
        let routes = RouteDigest {
            generation: catalog.generation,
            direct_enabled: catalog.active.direct_enabled,
            enabled_nodes: catalog.active.nodes.iter().filter(|n| n.enabled).count() as u64,
            total_nodes: catalog.active.nodes.len() as u64,
            active_leases: routes.as_ref().map_or(0, |s| s.active_leases as u64),
            queued_leases: routes.as_ref().map_or(0, |s| s.queued_leases as u64),
            closed: routes.as_ref().is_none_or(|s| s.closed),
            failed: routes.is_some_and(|s| s.failure.is_some()),
            ..Default::default()
        };
        let paths = self.store.operations.clone();
        let mut storage = tokio::task::spawn_blocking(move || host_storage(paths)).await??;
        let (executions, delegated): (Vec<_>, Vec<_>) = {
            let admission = self.admission.lock().expect("management admission");
            (
                admission
                    .executions
                    .values()
                    .filter(|run| run.done.completed().is_none())
                    .cloned()
                    .collect(),
                admission
                    .delegated
                    .values()
                    .filter(|run| run.done.completed().is_none())
                    .cloned()
                    .collect(),
            )
        };
        let mut live = BTreeMap::new();
        for run in executions {
            let snapshot = run.progress().latest();
            if let Some(expected_workspace) = workspace {
                let matches_workspace = self
                    .store
                    .binding(&snapshot.command_id)
                    .await
                    .is_ok_and(|b| b.request.space.workspace_id == expected_workspace);
                if !matches_workspace {
                    continue;
                }
            }
            live.insert(snapshot.command_id.clone(), snapshot);
        }
        for run in delegated {
            if let Some(expected_workspace) = workspace
                && run.workspace_id != expected_workspace
            {
                continue;
            }
            let snapshot = run.progress().latest();
            live.entry(snapshot.command_id.clone()).or_insert(snapshot);
        }
        let received_bytes_per_second = if workspace.is_some() && live.is_empty() {
            0.0
        } else {
            file_io::snapshot()
                .active
                .iter()
                .filter(|t| t.kind == TaskKind::Ingest && t.elapsed_us > 0)
                .map(|t| t.count(Counter::ReceivedBytes) as f64 * 1_000_000.0 / t.elapsed_us as f64)
                .sum()
        };
        let workload = WorkloadDigest {
            active_jobs: live.len() as u64,
            source_download: SourceDownloadProgress::aggregate(
                live.values()
                    .filter_map(|p| p.source_download.as_option().cloned()),
            )
            .into(),
            queued_jobs: self.store.queued_jobs(workspace).await?,
            registered_providers: self.plugins.lock().await.current.len() as u64,
            received_bytes_per_second,
            ..Default::default()
        };
        let inventory_rule_alerts = Box::pin(self.inventory_rule_alerts(workspace)).await?;
        if request.active {
            storage.store_sizes_omitted = true;
            return Ok(StatusDigest {
                workload: Some(workload).into(),
                routes: Some(routes).into(),
                storage: Some(storage).into(),
                subscription_runtime_available: true,
                inventory_rule_alerts,
                ..self.active_digest(workspace, limit, live).await?
            });
        }
        storage.database_bytes = self.store.database_bytes().await?;
        storage.cas_ready_bytes = self.store.cas_ready_bytes().await?;
        let (credentials, next_account) = self
            .store
            .credential_digests(&request.after_account, limit)
            .await?;
        let (subscriptions, next_subscription) = self
            .store
            .subscription_digests_scoped(workspace, &request.after_subscription, limit)
            .await?;
        let subscriptions = subscriptions
            .into_iter()
            .map(|row| SubscriptionRunDigest {
                subscription_id: row.subscription_id,
                provider_id: row.provider_id,
                last_run_at_ms: row.last_run_at_ms,
                next_run_at_ms: row.next_run_at_ms,
                last_error: row.last_error.map(Into::into),
                last_diagnostic_label: row.last_diagnostic_label,
                paused_for_credentials: row.paused_for_credentials,
                backfill_pending: row.backfill_pending,
                backfill_completed: row.backfill_completed,
                ..Default::default()
            })
            .collect();
        Ok(StatusDigest {
            workload: Some(workload).into(),
            routes: Some(routes).into(),
            storage: Some(storage).into(),
            subscriptions,
            next_subscription,
            subscription_runtime_available: true,
            credentials,
            next_account,
            inventory_rule_alerts,
            ..Default::default()
        })
    }
}

async fn provider_is_known(
    store: &ManagementStore,
    plugins: &RegisteredPlugins,
    provider_id: &str,
) -> Result<bool> {
    if plugins.lock().await.current.contains_key(provider_id) {
        return Ok(true);
    }
    Ok(!store
        .log_provider_ids(vec![provider_id.to_owned()])
        .await?
        .is_empty())
}

// A syntactically valid string in a log field can still be private material.
// Only registered manifests and the durable ingest ledger attest public IDs.
async fn verify_providers(
    store: &ManagementStore,
    plugins: &RegisteredPlugins,
    entries: &mut Vec<HostLogEntry>,
    filtered: bool,
) -> Result<()> {
    let mut candidates: BTreeSet<_> = entries
        .iter()
        .filter_map(|entry| entry.provider_id.clone())
        .collect();
    if candidates.is_empty() {
        return Ok(());
    }
    let mut known = BTreeSet::new();
    {
        let registered = plugins.lock().await;
        candidates.retain(|id| {
            if registered.current.contains_key(id) {
                known.insert(id.clone());
                false
            } else {
                true
            }
        });
    }
    if !candidates.is_empty() {
        known.extend(
            store
                .log_provider_ids(candidates.into_iter().collect())
                .await?,
        );
    }
    entries.retain_mut(|entry| {
        if entry
            .provider_id
            .as_ref()
            .is_some_and(|id| !known.contains(id))
        {
            entry.provider_id = None;
        }
        !filtered || entry.provider_id.is_some()
    });
    Ok(())
}

// Stream ownership is the request's. Dropping it releases the cursor and stops
// polling. Each blocking read owns only its bounded retained-file snapshot.
struct Tail {
    index: LogIndex,
    dir: PathBuf,
    filter: HostLogFilter,
    position: logs::Cursor,
    buffered: VecDeque<HostLogEntry>,
    next_read: NextRead,
    store: ManagementStore,
    plugins: RegisteredPlugins,
    diagnostics: crate::error::ProviderDiagnostics,
    _request: tokio_util::sync::DropGuard,
    stop: CancellationToken,
}

enum NextRead {
    Now,
    Poll,
    Done,
}

impl Tail {
    async fn next(mut self, now_ms: impl Fn() -> i64) -> Result<Option<(HostLogEntry, Self)>> {
        loop {
            if self.stop.is_cancelled() {
                return Ok(None);
            }
            if let Some(entry) = self.buffered.pop_front() {
                return Ok(Some((entry, self)));
            }
            match self.next_read {
                NextRead::Done => return Ok(None),
                NextRead::Poll if self.filter.until_ms.is_none_or(|end| now_ms() <= end) => {
                    tokio::select! {
                        _ = self.stop.cancelled() => return Ok(None),
                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    }
                }
                _ => {}
            }
            let dir = self.dir.clone();
            let filter = self.filter.clone();
            let cursor = self.position.clone();
            let index = self.index.clone();
            let stop = self.stop.clone();
            let diagnostics = self.diagnostics.clone();
            // Only an EOF from a snapshot begun after the inclusive cutoff is final.
            let past_cutoff = filter.until_ms.is_some_and(|end| now_ms() > end);
            let mut batch = tokio::task::spawn_blocking(move || {
                index.read(&dir, &filter, Some(&cursor), 32, &stop, &diagnostics)
            })
            .await??;
            verify_providers(
                &self.store,
                &self.plugins,
                &mut batch.entries,
                self.filter.provider_id.is_some(),
            )
            .await?;
            self.buffered = batch.entries.into();
            self.position = batch.position;
            self.next_read = match (batch.at_end, past_cutoff) {
                (false, _) => NextRead::Now,
                (true, false) => NextRead::Poll,
                (true, true) => NextRead::Done,
            };
        }
    }
}

fn host_storage(paths: Option<HostPaths>) -> Result<HostStorageDigest> {
    let mut storage = HostStorageDigest {
        load_one_minute: load_one_minute(),
        ..Default::default()
    };
    if let Some(paths) = paths {
        let fs = nix::sys::statvfs::statvfs(&paths.cas).map_err(std::io::Error::from)?;
        let unit = u128::from(fs.fragment_size());
        let bytes = |blocks: u128| u64::try_from(blocks * unit).map_err(|_| Error::Capacity);
        storage.cas_volume_available_bytes = Some(bytes(fs.blocks_available().into())?);
        storage.cas_volume_total_bytes = Some(bytes(fs.blocks().into())?);

        if let Some(scratch) = &paths.scratch
            && let Ok(usage) = scratch.usage()
        {
            storage.scratch_volume_available_bytes = Some(usage.space.available_bytes);
            storage.scratch_volume_total_bytes = Some(usage.space.total_bytes);
            storage.scratch_named_bytes = usage.space.used_bytes;
            storage.scratch_anonymous_bytes = usage.anonymous;
            storage.scratch_volume_used_bytes = usage.total();
        }

        // Only report database volume headroom when deployment explicitly proves
        // a visible shared path via TROVE_NAS_DB_VOLUME_SHARED_PATH. Never fake 0.
        if let Some(db_path) = &paths.database_volume_shared_path
            && let Some((available, total)) = crate::scratch::probe_verified_volume(db_path)
        {
            storage.database_volume_available_bytes = Some(available);
            storage.database_volume_total_bytes = Some(total);
        }
    }
    Ok(storage)
}

#[cfg(target_os = "linux")]
fn load_one_minute() -> Option<f64> {
    nix::sys::sysinfo::sysinfo()
        .ok()
        .map(|info| info.load_average().0)
}

#[cfg(target_os = "macos")]
fn load_one_minute() -> Option<f64> {
    let result = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .ok()?;
    if !result.status.success() {
        return None;
    }
    std::str::from_utf8(&result.stdout)
        .ok()?
        .trim_start_matches('{')
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn load_one_minute() -> Option<f64> {
    None
}

#[cfg(test)]
mod target_phase_tests {
    use super::*;

    #[tokio::test]
    async fn target_phase_logs_include_owning_subscription_id_for_subscription_queries() {
        let dir = tempfile::tempdir().unwrap();
        let logging = weft_host_logging::Logging::open(dir.path(), "info").unwrap();
        let job_id = uuid::Uuid::now_v7().to_string();
        let subscription_id = uuid::Uuid::now_v7().to_string();
        let target_key = "e".repeat(64);
        let scope = JobLog {
            job_id: job_id.clone(),
            provider_id: "provider.fixture".into(),
            subscription_id: Some(subscription_id.clone()),
            diagnostics: None,
        };
        let dispatch = logging.dispatch();
        JOB_LOG
            .scope(scope, async {
                tracing::dispatcher::with_default(&dispatch, || {
                    JobLog::target_phase(
                        TaskPhase::Remux,
                        Some(&target_key),
                        Some("reused"),
                        Some(4096),
                        Some(75),
                    );
                });
            })
            .await;
        logging.close().await.unwrap();

        let filter = HostLogFilter {
            subscription_id: Some(subscription_id.clone()),
            ..Default::default()
        };
        let stop = CancellationToken::new();
        let entries = LogIndex::default()
            .read_tail(dir.path(), &filter, 16, &stop, &Default::default())
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].job_id.as_deref(), Some(job_id.as_str()));
        assert_eq!(
            entries[0].subscription_id.as_deref(),
            Some(subscription_id.as_str())
        );
        assert_eq!(entries[0].target_key.as_deref(), Some(target_key.as_str()));
        assert_eq!(entries[0].stage_state.as_deref(), Some("reused"));
        assert_eq!(entries[0].duration_ms, Some(75));
        assert_eq!(entries[0].received_bytes, Some(4096));
    }
}
