use super::*;
use receiver::{cas_error, file_error};
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{io::AsyncWriteExt, net::TcpListener};
use tokio_util::sync::CancellationToken;
use trove_management::{
    Management,
    api::{
        DelegatedTargetStageObservation, ProgressWaitingReason, TaskPhase, TaskStage,
        TaskStageState, TaskState, TaskTotalKind, TaskUnit,
    },
    subscription_pull::{
        CredentialReady, DELEGATED_REPORT_INTERVAL, DelegatedProgressReporter, LEASE_MS, PullClaim,
        PullRetry, PullUpdate, PullWork, rpc_error,
    },
};
use weft_core::{
    ErrorCode,
    file_http::TicketAuthorizer,
    files::{FileScopeAuthorizer, FileStore, Manifest},
    items::ItemFile,
    lan::{LanConfig, LanFileAccess},
    managed_files::ManagedFiles,
    peer::PeerService,
    service::Owner,
};
use weft_ingest::jobs::{FailureKind, SourceTarget};
use weft_plugin_host::{Attempt, DataCallPolicy, PluginHandle};
use weft_plugin_sdk::{DiscoverRequest, ReadRequest, ReleaseRequest, Target};

const PROVIDER_TIMEOUT: Duration = Duration::from_secs(300);

#[cfg(test)]
mod tests;

fn is_hex_64(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Default)]
struct ActiveStagedState {
    next_id: u64,
    active: HashMap<u64, String>,
}

/// Strictly tracks only the CAS hashes currently staged for an in-flight
/// delegated delivery attempt. Each staged delivery gets a monotonic `staging_id`
/// bound into any issued `FileHttp` ticket so releasing or cancelling the guard
/// immediately revokes both `FileService` and `FileHttp` access with no revival.
#[derive(Default)]
struct ActiveStagedHashes {
    state: Mutex<ActiveStagedState>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundStagedScope {
    staging_id: u64,
    hash: String,
}

struct StagedHashGuard {
    registry: Arc<ActiveStagedHashes>,
    id: u64,
}

impl Drop for StagedHashGuard {
    fn drop(&mut self) {
        if let Ok(mut state) = self.registry.state.lock() {
            state.active.remove(&self.id);
        }
    }
}

impl ActiveStagedHashes {
    fn admit(self: &Arc<Self>, hash: String) -> StagedHashGuard {
        let mut state = self.state.lock().expect("active staged hashes");
        state.next_id = state.next_id.checked_add(1).expect("staging id overflow");
        let id = state.next_id;
        state.active.insert(id, hash);
        StagedHashGuard {
            registry: Arc::clone(self),
            id,
        }
    }

    fn lan_file_access(self: &Arc<Self>, store: FileStore) -> LanFileAccess {
        let rpc_registry = Arc::clone(self);
        let authorize: FileScopeAuthorizer = Arc::new(move |_ctx, hash| {
            let registry = Arc::clone(&rpc_registry);
            let hash = hash.to_owned();
            Box::pin(async move {
                if !is_hex_64(&hash) {
                    return Err(ConnectError::invalid_argument(
                        "hash must be 64 lowercase hexadecimal characters",
                    ));
                }
                let staging_id = {
                    let state = registry
                        .state
                        .lock()
                        .map_err(|_| ConnectError::internal("staging registry unavailable"))?;
                    state
                        .active
                        .iter()
                        .find_map(|(&id, active_hash)| (active_hash == &hash).then_some(id))
                };
                let Some(staging_id) = staging_id else {
                    return Err(ConnectError::permission_denied(
                        "blob is not actively staged for subscription delivery",
                    ));
                };
                let encoded = serde_json::to_string(&BoundStagedScope { staging_id, hash })
                    .map_err(|_| ConnectError::internal("failed to encode staging ticket scope"))?;
                Ok(Some(encoded))
            })
        });

        let ticket_registry = Arc::clone(self);
        let ticket_authorizer: TicketAuthorizer = Arc::new(move |hash, bound_scope| {
            let registry = Arc::clone(&ticket_registry);
            let parsed =
                bound_scope.and_then(|raw| serde_json::from_str::<BoundStagedScope>(raw).ok());
            let hash = hash.to_owned();
            Box::pin(async move {
                let Some(bound) = parsed else {
                    return false;
                };
                if bound.hash != hash || !is_hex_64(&hash) {
                    return false;
                }
                registry.state.lock().ok().is_some_and(|state| {
                    state
                        .active
                        .get(&bound.staging_id)
                        .is_some_and(|active_hash| active_hash == &hash)
                })
            })
        });

        LanFileAccess::with_authorizers(store, authorize, ticket_authorizer)
    }
}

/// This worker's FileService exposes only the temporary CAS for claimed
/// subscriptions, strictly gated to the active staged hash being delivered.
/// The daemon's ordinary library and CAS are separate.
pub struct Worker {
    management: Arc<Management>,
    worker_node_id: String,
    peer: PeerService,
    client: PullClient,
    stage: FileStore,
    active_staged: Arc<ActiveStagedHashes>,
    files: Arc<ManagedFiles>,
    scratch: tempfile::TempDir,
    local_roots: BTreeMap<String, PathBuf>,
    max_file_bytes: u64,
}

impl Worker {
    pub fn new(
        management: Arc<Management>,
        owner: Arc<Owner>,
        client: PullClient,
        local_roots: BTreeMap<String, PathBuf>,
        max_file_bytes: u64,
    ) -> Result<Self, ConnectError> {
        for (id, path) in &local_roots {
            if uuid::Uuid::parse_str(id).is_err() || !path.is_absolute() {
                return Err(ConnectError::invalid_argument(
                    "invalid local subscription root",
                ));
            }
        }
        let worker_node_id = owner.identity().to_owned();
        let peer = PeerService::new(
            owner,
            PeerScope {
                app_id: "trove".into(),
                workspace_id: client.workspace().to_owned(),
            },
        )
        .map_err(|_| ConnectError::invalid_argument("invalid Mac peer scope"))?;
        let scratch = tempfile::Builder::new()
            .prefix("trove-subscription-")
            .tempdir()
            .map_err(io_error)?;
        let stage = FileStore::open(scratch.path().join("cas")).map_err(file_error)?;
        Ok(Self {
            management,
            worker_node_id,
            peer,
            client,
            files: Arc::new(ManagedFiles::new(stage.clone())),
            stage,
            active_staged: Arc::new(ActiveStagedHashes::default()),
            scratch,
            local_roots,
            max_file_bytes,
        })
    }

    pub async fn run(
        &self,
        listener: TcpListener,
        tls: LanConfig,
        stop: CancellationToken,
    ) -> Result<(), ConnectError> {
        let server_stop = weft_core::CancellationToken::new();
        let server = weft_core::lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(self.peer.register(connectrpc::Router::new())),
            server_stop.clone(),
            tls.with_files(self.active_staged.lan_file_access(self.stage.clone())),
        );
        let poll = self.poll(&stop);
        tokio::pin!(server, poll);
        let result = tokio::select! {
            result = &mut server => {
                stop.cancel();
                let _ = poll.await;
                result.map_err(|_| ConnectError::unavailable("Mac subscription file listener stopped"))
            },
            result = &mut poll => {
                server_stop.cancel();
                let closed = server.await.map_err(|_| ConnectError::unavailable("Mac subscription file listener stopped"));
                result.and(closed)
            }
        };
        let closed = self.files.close().await.map_err(cas_error);
        result.and(closed)
    }

    async fn claim(&self) -> Result<Option<Assignment>, ConnectError> {
        let mut after = String::new();
        let mut ready = None;
        loop {
            match self.client.claim(&after, ready.take().as_ref()).await? {
                PullClaim::Assigned(assignment) => return Ok(Some(assignment)),
                PullClaim::Idle => return Ok(None),
                PullClaim::Waiting(w) => {
                    after.clone_from(&w.command_id);
                    match self.management.store.credential_state(&w.account_id).await {
                        Ok(status) if status.present && status.revision > w.failed_revision => {
                            ready = Some(CredentialReady {
                                command_id: w.command_id,
                                failed_attempt: w.failed_attempt,
                                revision: status.revision,
                            });
                        }
                        Ok(_) | Err(trove_management::Error::NotFound) => {}
                        Err(error) => {
                            tracing::warn!(target: "trove::subscription_pull", code = ?rpc_error(error).code, "subscription credential lookup failed");
                        }
                    }
                }
            }
        }
    }

    async fn poll(&self, stop: &CancellationToken) -> Result<(), ConnectError> {
        while !stop.is_cancelled() {
            let claim = tokio::select! {
                _ = stop.cancelled() => break,
                result = self.claim() => result,
            };
            match claim {
                Ok(Some(assignment)) => {
                    if let Err(error) = self.execute(assignment, stop.child_token()).await {
                        tracing::warn!(target: "trove::subscription_pull", code = ?error.code, "subscription attempt stopped");
                    } else {
                        continue;
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(target: "trove::subscription_pull", code = ?error.code, "subscription claim failed");
                }
            }
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
        Ok(())
    }

    async fn execute(
        &self,
        mut assignment: Assignment,
        stop: CancellationToken,
    ) -> Result<(), ConnectError> {
        // Paths are node-local authorization. A remote selector can never set the root.
        if assignment.request.plugin_id == "weft.local-import" {
            let root = self
                .local_roots
                .get(&assignment.subscription_id)
                .ok_or_else(|| ConnectError::permission_denied("local subscription root required"));
            match root {
                Ok(root) => {
                    let context = &mut assignment.start.context_json;
                    let mut selectors: serde_json::Map<String, serde_json::Value> =
                        if context.is_empty() {
                            Default::default()
                        } else {
                            decode(context)?
                        };
                    selectors.insert("root".into(), serde_json::json!(root));
                    *context = encode(&selectors)?;
                }
                Err(error) => {
                    self.client
                        .record(
                            &assignment.proof,
                            &PullUpdate::Failed {
                                kind: FailureKind::Authentication,
                                credential_revision: None,
                            },
                        )
                        .await?;
                    return Err(error);
                }
            }
        }
        let retry = Arc::new(PullRetry::default());
        let reporter = Arc::new(DelegatedProgressReporter::new(
            assignment.proof.key.command_id.clone(),
            assignment.proof.attempt,
            self.worker_node_id.clone(),
        ));
        let assignment_ref = &assignment;
        let work_retry = Arc::clone(&retry);
        let work_reporter = Arc::clone(&reporter);
        let work = async {
            self.management
                .with_subscription_pull_provider(
                    &assignment_ref.request,
                    assignment_ref.start.clone(),
                    assignment_ref.proof.attempt,
                    stop.clone(),
                    |plugin, attempt, context, cancel| {
                        let work_retry = Arc::clone(&work_retry);
                        let work_reporter = Arc::clone(&work_reporter);
                        async move {
                            attempt
                                .bind_data_policy(work_retry.clone())
                                .map_err(provider_error)?;
                            let (sink, mut progress_rx) = weft_plugin_host::ProgressSink::channel();
                            let attempt = attempt.with_progress(sink);
                            let active_target =
                                Arc::new(std::sync::Mutex::new(None::<(String, String)>));
                            let obs_target = Arc::clone(&active_target);
                            let obs_reporter = Arc::clone(&work_reporter);
                            let observer = tokio::spawn(async move {
                                while let Some(update) = progress_rx.changed().await {
                                    let focused =
                                        obs_target.lock().expect("delegated active target").clone();
                                    match focused {
                                        Some((ref key, ref name)) => obs_reporter
                                            .observe_provider_progress(
                                                Some(key),
                                                Some(name),
                                                &update,
                                            ),
                                        None => obs_reporter
                                            .observe_provider_progress(None, None, &update),
                                    }
                                }
                            });
                            let execution = Execution {
                                worker: self,
                                assignment: assignment_ref,
                                plugin,
                                attempt,
                                context,
                                cancel,
                                reporter: work_reporter,
                                active_target,
                                totals: std::sync::Mutex::new(WorkerTotals::default()),
                            };
                            let outcome = execution.run().await;
                            drop(execution);
                            let _ = observer.await;
                            outcome?;
                            work_retry.admit()
                        }
                    },
                )
                .await?;
            self.client
                .complete(&assignment_ref.proof)
                .await
                .map_err(|e| (e, None))
        };
        let hb_reporter = Arc::clone(&reporter);
        let heartbeat = async {
            let mut timer = tokio::time::interval(Duration::from_millis(u64::from(LEASE_MS) / 3));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            timer.tick().await;
            loop {
                timer.tick().await;
                let report = hb_reporter.latest_report();
                self.client
                    .heartbeat_with_progress(&assignment.proof, Some(&report))
                    .await?;
            }
        };
        let pump_reporter = Arc::clone(&reporter);
        let progress_pump = async {
            let mut timer = tokio::time::interval(DELEGATED_REPORT_INTERVAL);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            timer.tick().await;
            loop {
                timer.tick().await;
                let report = pump_reporter.next_report();
                let _ = self
                    .client
                    .report_progress(&assignment.proof, &report)
                    .await;
            }
        };
        tokio::pin!(work, heartbeat, progress_pump);
        let result = tokio::select! {
            biased;
            result = &mut work => result,
            error = &mut heartbeat => {
                stop.cancel();
                let _ = work.await;
                return error;
            }
            _ = &mut progress_pump => unreachable!("progress pump runs until work completes"),
        };
        if let Err((error, revision)) = &result
            && let Some(update) = retry.failure(error.code, *revision)
            && (!stop.is_cancelled() || matches!(update, PullUpdate::RetryAfter { .. }))
        {
            self.client.record(&assignment.proof, &update).await?;
        }
        result.map_err(|(error, _)| error)
    }
}

#[derive(Default)]
struct WorkerTotals {
    saw_root: bool,
    partial: bool,
    directories_pending: u64,
    targets_known: u64,
    targets_done: u64,
    bytes_done_total: u64,
    bytes_total: u64,
    files_without_size: u64,
}

impl WorkerTotals {
    fn record_root(&mut self, root: &SourceTarget, reporter: &DelegatedProgressReporter) {
        self.saw_root = true;
        if root.directory {
            self.directories_pending = self.directories_pending.saturating_add(1);
        } else {
            self.targets_known = self.targets_known.saturating_add(1);
            if let Some(size) = root.size {
                self.bytes_total = self.bytes_total.saturating_add(size);
            } else {
                self.files_without_size = self.files_without_size.saturating_add(1);
            }
        }
        self.publish(reporter);
    }

    fn record_directory_page(
        &mut self,
        started_with_cursor: bool,
        targets: &[SourceTarget],
        is_final: bool,
        reporter: &DelegatedProgressReporter,
    ) {
        if !self.saw_root || started_with_cursor {
            self.partial = true;
            return;
        }
        for target in targets {
            if target.directory {
                self.directories_pending = self.directories_pending.saturating_add(1);
            } else {
                self.targets_known = self.targets_known.saturating_add(1);
                if let Some(size) = target.size {
                    self.bytes_total = self.bytes_total.saturating_add(size);
                } else {
                    self.files_without_size = self.files_without_size.saturating_add(1);
                }
            }
        }
        if is_final {
            self.directories_pending = self.directories_pending.saturating_sub(1);
        }
        self.publish(reporter);
    }

    fn record_resolved_size(
        &mut self,
        expected_size: Option<u64>,
        resolved_size: Option<u64>,
        reporter: &DelegatedProgressReporter,
    ) {
        if !self.saw_root || self.partial {
            return;
        }
        if expected_size.is_none()
            && let Some(size) = resolved_size
        {
            self.files_without_size = self.files_without_size.saturating_sub(1);
            self.bytes_total = self.bytes_total.saturating_add(size);
            self.publish(reporter);
        }
    }

    fn record_target_done(
        &mut self,
        published_bytes: Option<u64>,
        reporter: &DelegatedProgressReporter,
    ) {
        self.targets_done = self.targets_done.saturating_add(1);
        if let Some(bytes) = published_bytes {
            self.bytes_done_total = self.bytes_done_total.saturating_add(bytes);
        }
        self.publish(reporter);
    }

    fn publish(&self, reporter: &DelegatedProgressReporter) {
        if !self.saw_root || self.partial {
            return;
        }
        let targets_final = self.directories_pending == 0;
        let total_kind = if targets_final && self.files_without_size == 0 {
            TaskTotalKind::Exact
        } else if targets_final && self.targets_known > 0 {
            TaskTotalKind::Estimated
        } else {
            TaskTotalKind::Unspecified
        };
        let bytes_total = ((targets_final && self.files_without_size == 0) || self.bytes_total > 0)
            .then_some(self.bytes_total);
        reporter.set_totals(
            Some(self.targets_known),
            Some(self.targets_done),
            Some(targets_final),
            Some(self.bytes_done_total),
            bytes_total,
            total_kind,
        );
    }
}

struct Execution<'a> {
    worker: &'a Worker,
    assignment: &'a Assignment,
    plugin: PluginHandle,
    attempt: Attempt,
    context: Vec<u8>,
    cancel: CancellationToken,
    reporter: Arc<DelegatedProgressReporter>,
    active_target: Arc<std::sync::Mutex<Option<(String, String)>>>,
    totals: std::sync::Mutex<WorkerTotals>,
}
impl Execution<'_> {
    async fn run(&self) -> Result<(), ConnectError> {
        let client = &self.worker.client;
        let proof = &self.assignment.proof;
        loop {
            let next = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(cancelled()),
                next = client.next(proof) => next?,
            };
            match next {
                PullWork::Root => {
                    let target = self
                        .describe(&self.assignment.request.source)
                        .await
                        .map_err(provider_error)?
                        .into_root()
                        .await?;
                    self.totals
                        .lock()
                        .expect("delegated worker totals")
                        .record_root(&target, &self.reporter);
                    client.record(proof, &PullUpdate::Root(target)).await?;
                }
                PullWork::Directory {
                    target,
                    cursor,
                    root,
                } => self.directory(target, cursor, root).await?,
                PullWork::File {
                    target,
                    parent_item_id,
                    name,
                } => {
                    self.transfer_file(&target, parent_item_id.as_deref(), &name)
                        .await?
                }
                PullWork::Complete => return Ok(()),
            }
        }
    }
    async fn describe(&self, id: &str) -> Result<Description<'_>, weft_plugin_host::Error> {
        Description::fetch(&self.plugin, &self.attempt, &self.context, id).await
    }

    async fn directory(
        &self,
        target: SourceTarget,
        mut cursor: Vec<u8>,
        root: bool,
    ) -> Result<(), ConnectError> {
        let mut frames = self
            .plugin
            .discover_stream(
                &self.attempt,
                DiscoverRequest {
                    target: target.id.clone(),
                    cursor: cursor.clone(),
                    page_size: weft_ingest::jobs::MAX_PAGE,
                    incremental: self
                        .assignment
                        .request
                        .incremental
                        .as_ref()
                        .filter(|_| root)
                        .map(Into::into)
                        .into(),
                    context: self.context.clone(),
                    ..Default::default()
                },
                PROVIDER_TIMEOUT,
            )
            .map_err(provider_error)?;
        let started_with_cursor = !cursor.is_empty();
        let result = async {
            let mut discovered = 0u64;
            loop {
                let frame = frames
                    .message()
                    .await
                    .map_err(provider_error)?
                    .ok_or_else(|| ConnectError::data_loss("subscription discovery ended early"))?;
                if frame.entry.id != target.id
                    || frame.entry.version != target.version
                    || !frame.entry.directory
                {
                    return Err(ConnectError::failed_precondition("directory changed"));
                }
                if frame.r#final && frames.message().await.map_err(provider_error)?.is_some() {
                    return Err(ConnectError::data_loss(
                        "discovery continued after final page",
                    ));
                }
                let page_targets: Vec<SourceTarget> = frame.targets.iter().map(source).collect();
                discovered = discovered.saturating_add(page_targets.len() as u64);
                self.totals
                    .lock()
                    .expect("delegated worker totals")
                    .record_directory_page(
                        started_with_cursor,
                        &page_targets,
                        frame.r#final,
                        &self.reporter,
                    );
                self.reporter.set_run_stage(TaskStage {
                    completed: discovered,
                    total: frame.r#final.then_some(discovered),
                    phase: TaskPhase::Discover.into(),
                    unit: TaskUnit::Items.into(),
                    total_kind: if frame.r#final {
                        TaskTotalKind::Exact
                    } else {
                        TaskTotalKind::Unknown
                    }
                    .into(),
                    stage_state: if frame.r#final {
                        TaskStageState::Finished
                    } else {
                        TaskStageState::Running
                    }
                    .into(),
                    stage_instance: 1,
                    ..Default::default()
                });
                let next_cursor = frame.cursor;
                self.worker
                    .client
                    .record(
                        &self.assignment.proof,
                        &PullUpdate::Page {
                            directory: target.key(),
                            cursor,
                            next_cursor: next_cursor.clone(),
                            targets: page_targets,
                            checkpoints: frame.checkpoints,
                            candidate_checkpoint: frame.candidate_checkpoint,
                            confirmed_skips: frame.confirmed_skips,
                            skip_counts: frame.skip_counts,
                        },
                    )
                    .await?;
                if frame.r#final {
                    return Ok(());
                }
                cursor = next_cursor;
            }
        }
        .await;
        let closed = frames.cancel_and_wait().await.map_err(provider_error);
        result.and(closed)
    }

    async fn transfer_file(
        &self,
        target: &SourceTarget,
        parent: Option<&str>,
        name: &str,
    ) -> Result<(), ConnectError> {
        let target_key = target.key();
        let mut retried = false;
        loop {
            match self.file(target, parent, name).await {
                Ok(()) => return Ok(()),
                Err(FileError::Job(e)) => {
                    *self.active_target.lock().expect("delegated active target") = None;
                    self.reporter.clear_target(&target_key);
                    return Err(e);
                }
                Err(FileError::Target(code))
                    if !retried
                        && matches!(code, ErrorCode::Unavailable | ErrorCode::DeadlineExceeded) =>
                {
                    *self.active_target.lock().expect("delegated active target") = None;
                    self.reporter.clear_target(&target_key);
                    retried = true;
                    tokio::select! {
                        _ = self.cancel.cancelled() => return Err(cancelled()),
                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    }
                }
                Err(FileError::Target(code)) => {
                    *self.active_target.lock().expect("delegated active target") = None;
                    self.reporter.finish_target(&target_key, TaskState::Failed);
                    self.totals
                        .lock()
                        .expect("delegated worker totals")
                        .record_target_done(None, &self.reporter);
                    return self
                        .worker
                        .client
                        .record(
                            &self.assignment.proof,
                            &PullUpdate::TargetFailed {
                                target_key,
                                code: code.grpc_code() as i32,
                            },
                        )
                        .await
                        .map(|_| ());
                }
            }
        }
    }

    async fn file(
        &self,
        target: &SourceTarget,
        parent_item_id: Option<&str>,
        name: &str,
    ) -> Result<(), FileError> {
        let target_key = target.key();
        self.reporter.clear_run_stage();
        self.reporter
            .set_current_target(Some(target_key.clone()), Some(name.to_owned()));
        *self.active_target.lock().expect("delegated active target") =
            Some((target_key.clone(), name.to_owned()));
        let resolved = self
            .describe(&target.id)
            .await
            .map_err(FileError::provider)?;
        let limit = self
            .assignment
            .request
            .max_file_bytes
            .min(self.worker.max_file_bytes);
        let Some((pinned, scratch)) = resolved
            .stage_with_reporter(
                target,
                limit,
                self.worker.scratch.path(),
                Some((self.reporter.as_ref(), name)),
                async |update| {
                    self.worker
                        .client
                        .record(&self.assignment.proof, &update)
                        .await
                },
            )
            .await?
        else {
            *self.active_target.lock().expect("delegated active target") = None;
            self.reporter
                .finish_target(&target_key, TaskState::Cancelled);
            self.totals
                .lock()
                .expect("delegated worker totals")
                .record_target_done(None, &self.reporter);
            return Ok(());
        };
        let pinned_key = pinned.key();
        if pinned_key != target_key {
            self.reporter.clear_target(&target_key);
            self.reporter
                .set_current_target(Some(pinned_key.clone()), Some(name.to_owned()));
            *self.active_target.lock().expect("delegated active target") =
                Some((pinned_key.clone(), name.to_owned()));
        }
        self.totals
            .lock()
            .expect("delegated worker totals")
            .record_resolved_size(target.size, pinned.size, &self.reporter);
        self.reporter
            .observe_target_stage(DelegatedTargetStageObservation {
                target_key: pinned_key.clone(),
                target_name: Some(name.to_owned()),
                phase: TaskPhase::Verify.into(),
                unit: TaskUnit::Bytes.into(),
                stage_state: TaskStageState::Running.into(),
                stage_instance: 1,
                completed: 0,
                total: pinned.size,
                total_kind: if pinned.size.is_some() {
                    TaskTotalKind::Exact
                } else {
                    TaskTotalKind::Unknown
                }
                .into(),
                waiting_reason: ProgressWaitingReason::None.into(),
                target_status: TaskState::Running.into(),
                ..Default::default()
            });
        let stop = weft_core::CancellationToken::new();
        let manifest = {
            let import = self
                .worker
                .files
                .import_file_cancellable(scratch.path(), stop.clone());
            tokio::pin!(import);
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    stop.cancel();
                    let _ = import.await;
                    *self.active_target.lock().expect("delegated active target") = None;
                    self.reporter.clear_target(&pinned_key);
                    return Err(cancelled().into());
                }
                manifest = &mut import => match manifest.map_err(cas_error) {
                    Ok(manifest) => manifest,
                    Err(error) => {
                        *self.active_target.lock().expect("delegated active target") = None;
                        self.reporter.clear_target(&pinned_key);
                        return Err(error.into());
                    }
                },
            }
        };
        drop(scratch);
        self.reporter
            .observe_target_stage(DelegatedTargetStageObservation {
                target_key: pinned_key.clone(),
                target_name: Some(name.to_owned()),
                phase: TaskPhase::Verify.into(),
                unit: TaskUnit::Bytes.into(),
                stage_state: TaskStageState::Finished.into(),
                stage_instance: 1,
                completed: manifest.size,
                total: Some(manifest.size),
                total_kind: TaskTotalKind::Exact.into(),
                waiting_reason: ProgressWaitingReason::None.into(),
                target_status: TaskState::Running.into(),
                ..Default::default()
            });
        self.reporter
            .observe_target_stage(DelegatedTargetStageObservation {
                target_key: pinned_key.clone(),
                target_name: Some(name.to_owned()),
                phase: TaskPhase::Publish.into(),
                unit: TaskUnit::Items.into(),
                stage_state: TaskStageState::Running.into(),
                stage_instance: 1,
                completed: 0,
                total: Some(1),
                total_kind: TaskTotalKind::Exact.into(),
                waiting_reason: ProgressWaitingReason::None.into(),
                target_status: TaskState::Running.into(),
                ..Default::default()
            });
        let proof = &self.assignment.proof;
        let delivery = self.assignment.file_delivery(
            &pinned,
            parent_item_id.map(str::to_owned),
            name.to_owned(),
            ItemFile {
                hash: manifest.hash.clone(),
                size: manifest.size,
                media_type: "application/octet-stream".into(),
            },
        );
        let staged_guard = self.worker.active_staged.admit(manifest.hash.clone());
        let result = async {
            let mut delays = [Duration::from_secs(1), Duration::from_secs(2)].into_iter();
            loop {
                let outcome = tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => return Err(cancelled()),
                    result = self.worker.client.deliver(proof, &delivery) => result,
                };
                match outcome {
                    Ok(_) => return Ok(()),
                    Err(error) if transient(&error) => {
                        let Some(delay) = delays.next() else {
                            // Leave the durable frontier eligible for another attempt.
                            return Err(ConnectError::unavailable(
                                "subscription delivery unconfirmed",
                            ));
                        };
                        tokio::select! {
                            _ = self.cancel.cancelled() => return Err(cancelled()),
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        .await;
        drop(staged_guard);
        if result.is_ok() {
            self.reporter
                .observe_target_stage(DelegatedTargetStageObservation {
                    target_key: pinned_key,
                    target_name: Some(name.to_owned()),
                    phase: TaskPhase::Publish.into(),
                    unit: TaskUnit::Items.into(),
                    stage_state: TaskStageState::Finished.into(),
                    stage_instance: 1,
                    completed: 1,
                    total: Some(1),
                    total_kind: TaskTotalKind::Exact.into(),
                    waiting_reason: ProgressWaitingReason::None.into(),
                    target_status: TaskState::Succeeded.into(),
                    ..Default::default()
                });
            self.totals
                .lock()
                .expect("delegated worker totals")
                .record_target_done(Some(manifest.size), &self.reporter);
        } else {
            self.reporter.clear_target(&pinned_key);
        }
        *self.active_target.lock().expect("delegated active target") = None;
        // Only this temporary staging CAS contains this copy. NAS owns the published file.
        let cleanup = remove_staged(&self.worker.files, manifest).await;
        cleanup?;
        result.map_err(FileError::Job)
    }
}

// A Describe lease belongs to this attempt and never crosses the NAS boundary.
struct Description<'a> {
    plugin: &'a PluginHandle,
    attempt: &'a Attempt,
    context: &'a [u8],
    target: Target,
}

impl<'a> Description<'a> {
    async fn fetch(
        plugin: &'a PluginHandle,
        attempt: &'a Attempt,
        context: &'a [u8],
        id: &str,
    ) -> Result<Self, weft_plugin_host::Error> {
        let target = plugin
            .describe(
                attempt,
                DiscoverRequest {
                    target: id.to_owned(),
                    context: context.to_vec(),
                    ..Default::default()
                },
                PROVIDER_TIMEOUT,
            )
            .await?;
        Ok(Self {
            plugin,
            attempt,
            context,
            target,
        })
    }

    async fn release(self) -> Result<(), ConnectError> {
        if self.target.release_lease_id == 0 {
            return Ok(());
        }
        self.plugin
            .release_when_ready(
                self.attempt,
                ReleaseRequest {
                    target: Some(self.target).into(),
                    context: self.context.to_vec(),
                    ..Default::default()
                },
                PROVIDER_TIMEOUT,
            )
            .await
            .map_err(|error| {
                // Resuming an excluded file could skip the failed cleanup.
                use weft_plugin_host::Error as HostError;
                provider_error(match error {
                    HostError::Cancelled | HostError::StaleAttempt => error,
                    _ => HostError::Cleanup(Arc::new(error)),
                })
            })
    }

    async fn into_root(self) -> Result<SourceTarget, ConnectError> {
        // The NAS may exclude this root before ever assigning a File step.
        let root = source(&self.target);
        self.release().await?;
        Ok(root)
    }

    #[cfg(test)]
    async fn stage(
        self,
        expected: &SourceTarget,
        limit: u64,
        directory: &Path,
        record: impl AsyncFnOnce(PullUpdate) -> Result<bool, ConnectError>,
    ) -> Result<Option<(SourceTarget, tempfile::NamedTempFile)>, FileError> {
        self.stage_with_reporter(expected, limit, directory, None, record)
            .await
    }

    async fn stage_with_reporter(
        mut self,
        expected: &SourceTarget,
        limit: u64,
        directory: &Path,
        reporter: Option<(&DelegatedProgressReporter, &str)>,
        record: impl AsyncFnOnce(PullUpdate) -> Result<bool, ConnectError>,
    ) -> Result<Option<(SourceTarget, tempfile::NamedTempFile)>, FileError> {
        let prepared = async {
            let resolved = &self.target;
            if resolved.id != expected.id
                || resolved.directory
                || (!expected.version.is_empty() && resolved.version != expected.version)
                || expected
                    .size
                    .zip(resolved.size)
                    .is_some_and(|(a, b)| a != b)
            {
                return Err(FileError::Target(ErrorCode::Aborted));
            }
            let mut pinned = source(resolved);
            pinned.size = pinned.size.or(expected.size);
            if pinned.size.is_some_and(|size| size > limit) {
                return Err(FileError::Target(ErrorCode::OutOfRange));
            }
            if record(PullUpdate::Resolved(pinned.clone())).await? {
                return Ok(None);
            }
            let scratch = tempfile::NamedTempFile::new_in(directory).map_err(io_error)?;
            let file = tokio::fs::File::from_std(scratch.reopen().map_err(io_error)?);
            // Keep the exact opt-in target until the host admits Read.
            let target = if resolved.release_lease_id == 0 {
                std::mem::take(&mut self.target)
            } else {
                resolved.clone()
            };
            let stream = self
                .plugin
                .read(
                    self.attempt,
                    ReadRequest {
                        target: Some(target).into(),
                        offset: 0,
                        length: pinned.size,
                        context: self.context.to_vec(),
                        ..Default::default()
                    },
                    PROVIDER_TIMEOUT,
                )
                .map_err(FileError::provider)?;
            Ok(Some((pinned, scratch, file, stream)))
        }
        .await;
        match prepared {
            Ok(Some((pinned, scratch, file, stream))) => {
                let key = pinned.key();
                if let Err(error) = write_stream(
                    stream,
                    file,
                    pinned.size,
                    limit,
                    reporter.map(|(rep, name)| (rep, key.as_str(), name)),
                )
                .await
                {
                    if let Some((rep, _)) = reporter {
                        rep.clear_target(&key);
                    }
                    return Err(error);
                }
                Ok(Some((pinned, scratch)))
            }
            skipped => {
                // A failed Release must stop the job even after a target failure.
                self.release().await?;
                skipped.map(|_| None)
            }
        }
    }
}

// The NAS checkpoints delivered files. Each pending file starts with empty
// scratch and one pinned Read, including empty files and unknown-length bodies.
async fn write_stream(
    mut stream: weft_plugin_host::ReadStream,
    mut file: tokio::fs::File,
    size: Option<u64>,
    limit: u64,
    reporter: Option<(&DelegatedProgressReporter, &str, &str)>,
) -> Result<(), FileError> {
    let total_kind = if size.is_some() {
        TaskTotalKind::Exact
    } else {
        TaskTotalKind::Unknown
    };
    let result = async {
        let mut offset = 0u64;
        let mut complete = false;
        while let Some(frame) = stream.message().await.map_err(FileError::provider)? {
            if complete || frame.offset != offset {
                return Err(FileError::Target(ErrorCode::DataLoss));
            }
            offset = offset
                .checked_add(frame.data.len() as u64)
                .ok_or(FileError::Target(ErrorCode::DataLoss))?;
            if offset > limit {
                return Err(FileError::Target(ErrorCode::OutOfRange));
            }
            if size.is_some_and(|n| offset > n) {
                return Err(FileError::Target(ErrorCode::DataLoss));
            }
            file.write_all(&frame.data).await.map_err(io_error)?;
            complete = frame.complete;
            if let Some((rep, target_key, target_name)) = reporter {
                rep.observe_target_stage(DelegatedTargetStageObservation {
                    target_key: target_key.to_owned(),
                    target_name: Some(target_name.to_owned()),
                    phase: TaskPhase::Transfer.into(),
                    unit: TaskUnit::Bytes.into(),
                    stage_state: if complete {
                        TaskStageState::Finished
                    } else {
                        TaskStageState::Running
                    }
                    .into(),
                    stage_instance: 1,
                    completed: offset,
                    total: size.or_else(|| complete.then_some(offset)),
                    total_kind: if complete {
                        TaskTotalKind::Exact
                    } else {
                        total_kind
                    }
                    .into(),
                    waiting_reason: ProgressWaitingReason::None.into(),
                    received_bytes: offset,
                    received_total: size.or_else(|| complete.then_some(offset)),
                    target_status: TaskState::Running.into(),
                    ..Default::default()
                });
            }
        }
        if !complete || size.is_some_and(|n| offset != n) {
            return Err(FileError::Target(ErrorCode::DataLoss));
        }
        Ok(())
    }
    .await;
    let closed = stream.cancel_and_wait().await.map_err(FileError::provider);
    // Drain outstanding disk writes even when the provider failed or was cancelled.
    file.flush().await.map_err(io_error)?;
    if let Err(FileError::Job(e)) = closed {
        return Err(FileError::Job(e));
    }
    result.and(closed)
}

#[derive(Debug)]
enum FileError {
    // Only a known failure of the current source may advance the NAS frontier.
    Target(ErrorCode),
    Job(ConnectError),
}

impl FileError {
    fn provider(error: weft_plugin_host::Error) -> Self {
        match weft_ingest::provider_file_failure(&error) {
            Some((code, _)) => Self::Target(code),
            None => Self::Job(provider_error(error)),
        }
    }
}

impl From<ConnectError> for FileError {
    fn from(e: ConnectError) -> Self {
        Self::Job(e)
    }
}

async fn remove_staged(files: &ManagedFiles, manifest: Manifest) -> Result<(), ConnectError> {
    let guard = files
        .try_release_exact(&manifest)
        .await
        .map_err(cas_error)?;
    tokio::task::spawn_blocking(move || {
        let mut guard = guard;
        guard.remove_exact()
    })
    .await
    .map_err(|_| ConnectError::internal("subscription cleanup stopped"))?
    .map_err(file_error)?;
    Ok(())
}
fn source(target: &Target) -> SourceTarget {
    SourceTarget {
        id: target.id.clone(),
        name: target.display_name.clone(),
        version: target.version.clone(),
        size: target.size,
        directory: target.directory,
        public_metadata: target.public_metadata.clone(),
    }
}
fn provider_error(error: weft_plugin_host::Error) -> ConnectError {
    rpc_error(trove_management::Error::from(error))
}
fn io_error(_: std::io::Error) -> ConnectError {
    ConnectError::internal("subscription scratch I/O failed")
}
fn cancelled() -> ConnectError {
    ConnectError::canceled("subscription worker stopped")
}
fn transient(error: &ConnectError) -> bool {
    matches!(
        error.code,
        ErrorCode::Unavailable | ErrorCode::DeadlineExceeded | ErrorCode::ResourceExhausted
    )
}
