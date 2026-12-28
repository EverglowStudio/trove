use super::{ProjectionFailure, Result, storage, store};
use crate::{
    Error, JobProgressStream,
    external::DelegatedPublicationOwner,
    recently_deleted::ownership::LogicalFileOwner,
    store::records::{
        QuarantinedTarget, SubscriptionProjectionQuarantine, TargetProjectionBodyState,
        WorkBodyConflictFence,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemFile, Library,
    catalog::{
        ExternalId,
        facts::{self, DEFAULT_VARIANT_KEY},
        identity::{self, AccountScope},
        normalize::normalize_mime,
        projection::{
            LocalCompanionRole, LocalTargetMetadata, ProjectedWorkCache, PublicationMetadata,
            PublishedFile, is_body_conflict_abort,
        },
    },
    views::ProviderViewSpec,
};
use weft_ingest::jobs::{
    JobRecord, JobSnapshot, JobState, JobStore, SourceTarget, SubmitJob, TargetCheckpoint,
    TargetSnapshot,
};

/// Strictly classify projection errors into terminal/permanent per-target defects
/// (quarantined per target on subscription runs so healthy siblings and checkpoints
/// settle cleanly) versus transient/repairable errors (storage/IO/lock/CAS conflicts
/// or temporarily tombstoned live `trove:file` items, which remain retryable).
pub(crate) fn is_terminal_projection_error(error: &Error) -> bool {
    if error.is_fenced() {
        return false;
    }
    match error {
        Error::Invalid(_)
        | Error::Evidence(_)
        | Error::Conflict
        | Error::Schema
        | Error::NotFound => true,
        Error::Catalog(connect) => match connect.code {
            connectrpc::ErrorCode::InvalidArgument => !connect
                .message
                .as_deref()
                .is_some_and(|msg| msg.contains("publication requires a live File item")),
            connectrpc::ErrorCode::FailedPrecondition
            | connectrpc::ErrorCode::PermissionDenied
            | connectrpc::ErrorCode::Unauthenticated
            | connectrpc::ErrorCode::NotFound
            | connectrpc::ErrorCode::AlreadyExists
            | connectrpc::ErrorCode::OutOfRange
            | connectrpc::ErrorCode::Unimplemented
            | connectrpc::ErrorCode::DataLoss => true,
            connectrpc::ErrorCode::Aborted
            | connectrpc::ErrorCode::Unavailable
            | connectrpc::ErrorCode::DeadlineExceeded
            | connectrpc::ErrorCode::ResourceExhausted
            | connectrpc::ErrorCode::Canceled
            | connectrpc::ErrorCode::Internal
            | connectrpc::ErrorCode::Unknown
            | _ => false,
        },
        _ => false,
    }
}

pub(in crate::runtime) fn is_body_conflict_error(error: &Error) -> bool {
    matches!(error, Error::Catalog(connect) if is_body_conflict_abort(connect))
}

async fn is_superseded_receipt(
    jobs: &JobStore,
    receipt: &weft_ingest::jobs::PublicationReceipt,
) -> Result<bool> {
    Ok(jobs
        .publication_object(&receipt.object.reference)
        .await?
        .is_some_and(|current| {
            current.item_id != receipt.object.item_id || current.revision > receipt.object.revision
        }))
}

const PROJECTION_LOCK_CHUNK: usize = 16;
const MAX_DRAIN_RETRIES: usize = 6;

pub(in crate::runtime) struct Publications {
    management: crate::ManagementStore,
    platform: std::sync::Arc<weft_storage::Store>,
    view: Option<ProviderViewSpec>,
    delegated_owner: Option<DelegatedPublicationOwner>,
    projection_lock: Option<Arc<tokio::sync::Mutex<()>>>,
    work_cache: Option<ProjectedWorkCache>,
    local_collection: Option<String>,
    local_root_scope: Option<String>,
    initialized: bool,
    // An immutable invalid envelope cannot prevent later, valid siblings being projected.
    invalid: BTreeMap<String, Error>,
    // Targets whose Work body/summary was concurrently edited by the user are durably
    // marked conflicted and never auto-overwritten, quarantined, or retried.
    body_conflicts: BTreeMap<String, Error>,
    // Scoped work keys blocked during this drain pass because a target on that Work
    // hit a body conflict OR a body-state/fence storage failure. Sibling targets on
    // the same Work MUST NOT race ahead and overwrite user edits, while unrelated
    // Works still project cleanly.
    fenced_works: BTreeSet<String>,
    // Pre-existing unconflicted baselines loaded for this command keyed by
    // `scoped_work_key`, so a sibling target sorting earlier by `target_key`
    // inherits the command's pre-edit observation instead of capturing a
    // post-edit user body as a fresh baseline.
    known_work_baselines:
        BTreeMap<String, trove_core::library::catalog::projection::ObservedWorkBodyBaseline>,
    // Exact count of targets transitioned from `projected = false` to `projected = true`
    // by this `Publications` consumer while holding the projection lock.
    confirmed_projected: u64,
    #[cfg(test)]
    drain_attempts: Arc<std::sync::atomic::AtomicUsize>,
}

impl Publications {
    pub(in crate::runtime) fn new(
        store: &crate::ManagementStore,
        platform: &std::sync::Arc<weft_storage::Store>,
        view: Option<ProviderViewSpec>,
    ) -> Self {
        Self::with_delegated_owner(store, platform, view, None)
    }

    pub(in crate::runtime) fn with_delegated_owner(
        store: &crate::ManagementStore,
        platform: &std::sync::Arc<weft_storage::Store>,
        view: Option<ProviderViewSpec>,
        delegated_owner: Option<DelegatedPublicationOwner>,
    ) -> Self {
        Self {
            management: store.clone(),
            platform: platform.clone(),
            view,
            delegated_owner,
            projection_lock: None,
            work_cache: None,
            local_collection: None,
            local_root_scope: None,
            initialized: false,
            invalid: BTreeMap::new(),
            body_conflicts: BTreeMap::new(),
            fenced_works: BTreeSet::new(),
            known_work_baselines: BTreeMap::new(),
            confirmed_projected: 0,
            #[cfg(test)]
            drain_attempts: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn drain_attempts_counter(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        self.drain_attempts.clone()
    }

    pub(in crate::runtime) fn confirmed_projected(&self) -> u64 {
        self.confirmed_projected
    }

    pub(in crate::runtime) fn with_projection_lock(
        mut self,
        lock: Arc<tokio::sync::Mutex<()>>,
    ) -> Self {
        self.projection_lock = Some(lock);
        self
    }

    pub(in crate::runtime) async fn drain_after_execution(
        &mut self,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
        epoch_stop: &CancellationToken,
    ) -> std::result::Result<(), ProjectionFailure> {
        // The epoch can end while the final drain is awaiting its first read.
        // Only the stopped execution's durable receipts can prove it had no work left.
        let result = self
            .drain_with_retry(library, jobs, request, epoch_stop)
            .await;
        if matches!(result, Err(ProjectionFailure::Retry(Error::Closed)))
            && epoch_stop.is_cancelled()
            && jobs
                .pending_projections(&request.key, "", 1)
                .await?
                .is_empty()
        {
            return Ok(());
        }
        result
    }

    pub(in crate::runtime) async fn drain_with_retry(
        &mut self,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
        shutdown: &CancellationToken,
    ) -> std::result::Result<(), ProjectionFailure> {
        let mut delay_ms = 200u64;
        for attempt in 0..=MAX_DRAIN_RETRIES {
            let outcome = {
                let mut drain = Box::pin(self.drain(library, jobs, request));
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Err(ProjectionFailure::Retry(Error::Closed)),
                    outcome = &mut drain => outcome,
                }
            };
            match outcome {
                Ok(()) => return Ok(()),
                Err(ProjectionFailure::Retry(error))
                    if !error.is_fenced()
                        && !is_body_conflict_error(&error)
                        && attempt < MAX_DRAIN_RETRIES
                        && !shutdown.is_cancelled() =>
                {
                    tracing::debug!(
                        target: "trove_management::runtime::scheduler",
                        job_id = %request.key.command_id,
                        attempt = attempt + 1,
                        delay_ms,
                        error = %error,
                        "retrying transient catalog projection failure"
                    );
                    self.work_cache = None;
                    tokio::select! {
                        _ = shutdown.cancelled() => return Err(ProjectionFailure::Retry(error)),
                        _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                    }
                    delay_ms = (delay_ms * 2).min(2_000);
                }
                Err(failure) => return Err(failure),
            }
        }
        unreachable!("bounded loop always returns")
    }

    pub(in crate::runtime) async fn observe<T>(
        &mut self,
        mut progress: JobProgressStream,
        complete: impl Future<Output = T>,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
    ) -> T {
        tokio::pin!(complete);
        let mut published = 0;
        let mut retry = false;
        let mut timer = tokio::time::interval(Duration::from_secs(2));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! { biased;
                result = &mut complete => return result,
                _ = timer.tick(), if retry => {},
                value = progress.message() => {
                    let Some(value) = value else { return complete.await };
                    if value.targets_done == published { continue }
                    published = value.targets_done;
                }
            }
            // Drive `self.drain` concurrently with `complete` so `complete` is
            // never starved while holding a SQLite connection (max_connections = 1)
            // when `self.drain` waits on the same pool. Dropping an in-flight
            // `drain` when `complete` finishes is safe because callers always run
            // a final authoritative `drain` after `observe` returns, and catalog
            // projections + `mark_projected` are idempotent.
            tokio::select! { biased;
                result = &mut complete => return result,
                outcome = Box::pin(self.drain(library, jobs, request)) => {
                    match outcome {
                        Err(failure) if failure.is_fenced() => return complete.await,
                        Err(ProjectionFailure::Retry(_)) => retry = true,
                        _ => retry = false,
                    }
                }
            }
            timer.reset();
        }
    }

    pub(in crate::runtime) async fn drain(
        &mut self,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
    ) -> std::result::Result<(), ProjectionFailure> {
        #[cfg(test)]
        self.drain_attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if matches!(
            self.management.writer_fence(),
            weft_storage::WriterFence::ReadOnly
        ) {
            return Err(ProjectionFailure::Retry(Error::Fenced));
        }
        let key = &request.key;
        let catalog = library.catalog();
        let mut after = String::new();
        let mut retry = None;
        self.body_conflicts.clear();
        self.fenced_works.clear();
        self.known_work_baselines.clear();
        let mut reconciled_conflicts = false;
        loop {
            let page = jobs
                .pending_projections(key, &after, store::MAX_PAGE)
                .await?;
            if !page.is_empty() && !self.initialized {
                if request.plugin_id == "weft.local-import" {
                    let JobRecord::Full(job) = jobs.query(key).await? else {
                        return Err(Error::Schema.into());
                    };
                    let root = jobs
                        .target(key, job.root_target.as_deref().ok_or(Error::Schema)?)
                        .await?;
                    self.local_collection = root.source.directory.then_some(root.source.name);
                    self.local_root_scope = parse_local_import_root_scope(&root.source.id)
                        .map_err(ProjectionFailure::InvalidEnvelope)?;
                }
                if let Err(connect) = self
                    .management
                    .ensure_catalog_initialized_with_platform(
                        library,
                        Some(self.platform.as_ref()),
                        "publications_drain",
                    )
                    .await
                {
                    if connect.code == connectrpc::ErrorCode::FailedPrecondition
                        && self.management.verify_sidecar_writable().await.is_err()
                    {
                        return Err(ProjectionFailure::Retry(Error::Fenced));
                    }
                    return Err(super::super::subscriptions::catalog_error(connect).into());
                }
                self.initialized = true;
            }
            let full = page.len() == store::MAX_PAGE as usize;
            let lock = self.projection_lock.clone();
            for chunk in page.chunks(PROJECTION_LOCK_CHUNK) {
                let _guard = match &lock {
                    Some(lock) => Some(lock.lock().await),
                    None => None,
                };
                if !reconciled_conflicts {
                    self.reconcile_command_body_conflicts(
                        &catalog,
                        &request.space.workspace_id,
                        &request.key.command_id,
                        &mut retry,
                    )
                    .await?;
                    reconciled_conflicts = true;
                }
                for target in chunk {
                    after = target.key.clone();
                    if self.invalid.contains_key(&after) || self.body_conflicts.contains_key(&after)
                    {
                        continue;
                    }
                    // Re-verify inside the workspace projection lock so concurrent
                    // repair/observe loops never double-project or double-count a target
                    // that another consumer already confirmed.
                    let fresh = match jobs.target(key, &after).await {
                        Ok(fresh) => fresh,
                        Err(weft_ingest::jobs::JobError::NotFound) => continue,
                        Err(error) => {
                            let mapped: Error = error.into();
                            if mapped.is_fenced() {
                                return Err(ProjectionFailure::Retry(Error::Fenced));
                            }
                            retry.get_or_insert(mapped);
                            continue;
                        }
                    };
                    if fresh.projected {
                        continue;
                    }
                    tracing::trace!(target:"trove_management::runtime::scheduler",job_id=%key.command_id,target_key=%after,"checking pending publication");
                    if let Some(projected_work_key) = Box::pin(self.project_target_to_catalog(
                        library, &catalog, jobs, request, &fresh, &mut retry,
                    ))
                    .await?
                    {
                        match jobs.mark_projected(key, &after).await {
                            Ok(()) => {
                                self.confirmed_projected += 1;
                                if let Err(error) = self
                                    .management
                                    .clear_target_projection_body_state(
                                        &request.space.workspace_id,
                                        &request.key.command_id,
                                        &after,
                                    )
                                    .await
                                    && error.is_fenced()
                                {
                                    return Err(ProjectionFailure::Retry(Error::Fenced));
                                }
                                if let Some(work_key) = projected_work_key {
                                    self.known_work_baselines.remove(&work_key);
                                }
                            }
                            Err(error) => {
                                let mapped: Error = error.into();
                                if mapped.is_fenced() {
                                    return Err(ProjectionFailure::Retry(Error::Fenced));
                                }
                                retry.get_or_insert(mapped);
                            }
                        }
                    }
                }
            }
            if !full {
                break;
            }
        }
        if let Some(error) = retry {
            return Err(ProjectionFailure::Retry(error));
        }
        if let Some(error) = self.body_conflicts.values().next() {
            return Err(ProjectionFailure::BodyConflict(error.clone()));
        }
        if let Some(error) = self.invalid.values().next() {
            return Err(ProjectionFailure::InvalidEnvelope(error.clone()));
        }
        Ok(())
    }

    async fn is_fenced_projection_error(&self, error: &Error) -> bool {
        error.is_fenced()
            || (matches!(
                error,
                Error::Catalog(connect)
                    if connect.code == connectrpc::ErrorCode::FailedPrecondition
            ) && self.management.verify_sidecar_writable().await.is_err())
    }

    async fn handle_target_failure(
        &mut self,
        request: &SubmitJob,
        target: &TargetSnapshot,
        error: Error,
        retry: &mut Option<Error>,
        force_terminal: bool,
    ) -> std::result::Result<Option<Option<String>>, ProjectionFailure> {
        if self.is_fenced_projection_error(&error).await {
            return Err(ProjectionFailure::Retry(Error::Fenced));
        }
        if is_body_conflict_error(&error) {
            self.body_conflicts.insert(target.key.clone(), error);
            return Ok(None);
        }
        let terminal = force_terminal || is_terminal_projection_error(&error);
        if request.incremental.is_some() && terminal {
            let (event, label) = crate::error::Failure::record_for(
                error.clone(),
                "subscription_projection_quarantine",
                None,
            );
            let record = SubscriptionProjectionQuarantine {
                version: 1,
                workspace_id: request.space.workspace_id.clone(),
                provider_id: request.plugin_id.clone(),
                command_id: request.key.command_id.clone(),
                target_key: target.key.clone(),
                source_id: target.source.id.clone(),
                source_version: target.source.version.clone(),
                error_code: error.code().grpc_code() as i32,
                diagnostic_label: label.clone(),
                quarantined_at_ms: self.management.now_ms(),
            };
            if let Err(persist_error) = self.management.record_projection_quarantine(&record).await
            {
                if persist_error.is_fenced() {
                    return Err(ProjectionFailure::Retry(Error::Fenced));
                }
                retry.get_or_insert(persist_error);
                return Ok(None);
            }
            tracing::warn!(
                target: "trove::management",
                job_id = %request.key.command_id,
                provider_id = %request.plugin_id,
                target_key = %target.key,
                error_id = %event.id,
                error_code = error.code().grpc_code(),
                diagnostic_label = %label,
                "quarantined terminal subscription target projection failure"
            );
            return Ok(Some(None));
        }
        if force_terminal {
            self.invalid.insert(target.key.clone(), error);
        } else {
            retry.get_or_insert(error);
        }
        Ok(None)
    }

    fn body_conflict_error() -> Error {
        super::super::subscriptions::catalog_error(connectrpc::ConnectError::aborted(
            "publication work body was concurrently modified",
        ))
    }

    /// Reconcile any pre-existing conflicted target states for this command BEFORE
    /// projecting any target in the command (even if a sibling target sorts earlier
    /// by `target_key`):
    /// - If the user has explicitly locked `body` (and protected `summary`), clear
    ///   the conflict fence and conflicted states atomically so projection resumes safely.
    /// - Otherwise, populate `self.fenced_works` AND verify/backfill the durable
    ///   `WorkBodyConflictFence` in the same atomic transaction so sibling targets
    ///   can NEVER overwrite the user's body after partial state or restart.
    /// - Storage failures while reconciling one Work keep that Work fenced in
    ///   `self.fenced_works` and record `retry` without blocking unrelated Works.
    fn reconcile_command_body_conflicts<'a>(
        &'a mut self,
        catalog: &'a trove_core::library::catalog::Catalog<'a>,
        workspace_id: &'a str,
        command_id: &'a str,
        retry: &'a mut Option<Error>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::result::Result<(), ProjectionFailure>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let states = self
                .management
                .list_target_projection_body_states_for_command(workspace_id, command_id)
                .await
                .map_err(ProjectionFailure::Retry)?;
            for state in states {
                if !state.conflicted {
                    self.known_work_baselines
                        .entry(state.work_key.clone())
                        .or_insert(state.baseline);
                    continue;
                }
                let resolved_work_id = match state.baseline.work_id.clone() {
                    Some(id) => Some(id),
                    None => match catalog.lookup_work_id_by_key(&state.work_key).await {
                        Ok(id) => id,
                        Err(err) => {
                            let mapped = super::super::subscriptions::catalog_error(err);
                            if self.is_fenced_projection_error(&mapped).await {
                                return Err(ProjectionFailure::Retry(Error::Fenced));
                            }
                            self.fenced_works.insert(state.work_key.clone());
                            retry.get_or_insert(mapped);
                            continue;
                        }
                    },
                };
                if let Some(work_id) = resolved_work_id.as_deref() {
                    match catalog
                        .is_work_body_conflict_resolved_by_lock(work_id, Some(&state.baseline))
                        .await
                    {
                        Ok(true) => {
                            if let Err(clear_err) = self
                                .management
                                .clear_lock_resolved_work_body_conflict(
                                    workspace_id,
                                    &state.work_key,
                                )
                                .await
                            {
                                if clear_err.is_fenced() {
                                    return Err(ProjectionFailure::Retry(Error::Fenced));
                                }
                                self.fenced_works.insert(state.work_key.clone());
                                retry.get_or_insert(clear_err);
                            }
                            continue;
                        }
                        Ok(false) => {}
                        Err(err) => {
                            let mapped = super::super::subscriptions::catalog_error(err);
                            if self.is_fenced_projection_error(&mapped).await {
                                return Err(ProjectionFailure::Retry(Error::Fenced));
                            }
                            self.fenced_works.insert(state.work_key.clone());
                            retry.get_or_insert(mapped);
                            continue;
                        }
                    }
                }
                self.fenced_works.insert(state.work_key.clone());
                let fence = match self
                    .management
                    .work_body_conflict_fence(workspace_id, &state.work_key)
                    .await
                {
                    Ok(fence) => fence,
                    Err(err) => {
                        if err.is_fenced() {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        retry.get_or_insert(err);
                        continue;
                    }
                };
                if fence.is_none() {
                    let healed = WorkBodyConflictFence {
                        version: 1,
                        conflict_id: uuid::Uuid::now_v7().to_string(),
                        workspace_id: state.workspace_id.clone(),
                        work_key: state.work_key.clone(),
                        work_item_id: resolved_work_id,
                        command_id: state.command_id.clone(),
                        target_key: state.target_key.clone(),
                        blocked_commands: Vec::new(),
                    };
                    if let Err(save_err) = self
                        .management
                        .save_target_body_conflict_atomically(&state, &healed)
                        .await
                    {
                        if save_err.is_fenced() {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        retry.get_or_insert(save_err);
                    }
                }
            }
            Ok(())
        })
    }

    /// Check whether `(workspace_id, work_key)` is currently fenced against body
    /// replacement (in-memory from an earlier conflict/write-failure in this pass,
    /// durably via `WorkBodyConflictFence`, OR via another command's persisted
    /// body states for the same Work). Also loads any cross-command pre-edit
    /// baseline into `self.known_work_baselines` before allowing fresh baseline
    /// capture, and records blocked ordinary commands onto active fences.
    #[allow(clippy::too_many_arguments)]
    fn check_work_body_fence<'a>(
        &'a mut self,
        catalog: &'a trove_core::library::catalog::Catalog<'a>,
        workspace_id: &'a str,
        command_id: &'a str,
        work_key: &'a str,
        target_key: &'a str,
        retry: &'a mut Option<Error>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::result::Result<bool, ProjectionFailure>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if self.fenced_works.contains(work_key) {
                if retry.is_none() {
                    if let Err(err) = self
                        .management
                        .record_blocked_command_on_work_fence(workspace_id, work_key, command_id)
                        .await
                        && err.is_fenced()
                    {
                        return Err(ProjectionFailure::Retry(Error::Fenced));
                    }
                    self.body_conflicts
                        .insert(target_key.to_owned(), Self::body_conflict_error());
                }
                return Ok(true);
            }
            match self
                .management
                .work_body_conflict_fence(workspace_id, work_key)
                .await
            {
                Ok(Some(fence)) => {
                    let origin_state = match self
                        .management
                        .target_projection_body_state(
                            &fence.workspace_id,
                            &fence.command_id,
                            &fence.target_key,
                        )
                        .await
                    {
                        Ok(state) => state,
                        Err(error) => {
                            if error.is_fenced() {
                                return Err(ProjectionFailure::Retry(Error::Fenced));
                            }
                            self.fenced_works.insert(work_key.to_owned());
                            retry.get_or_insert(error);
                            return Ok(true);
                        }
                    };
                    let work_id = match fence.work_item_id.clone().or_else(|| {
                        origin_state
                            .as_ref()
                            .and_then(|s| s.baseline.work_id.clone())
                    }) {
                        Some(id) => Some(id),
                        None => match catalog.lookup_work_id_by_key(work_key).await {
                            Ok(id) => id,
                            Err(error) => {
                                let mapped = super::super::subscriptions::catalog_error(error);
                                if self.is_fenced_projection_error(&mapped).await {
                                    return Err(ProjectionFailure::Retry(Error::Fenced));
                                }
                                self.fenced_works.insert(work_key.to_owned());
                                retry.get_or_insert(mapped);
                                return Ok(true);
                            }
                        },
                    };
                    if let Some(work_id) = work_id.as_deref() {
                        match catalog
                            .is_work_body_conflict_resolved_by_lock(
                                work_id,
                                origin_state.as_ref().map(|s| &s.baseline),
                            )
                            .await
                        {
                            Ok(true) => {
                                match self
                                    .management
                                    .clear_work_body_conflict_atomically(
                                        workspace_id,
                                        work_key,
                                        &fence.conflict_id,
                                    )
                                    .await
                                {
                                    Ok(_) => return Ok(false),
                                    Err(clear_err) => {
                                        if clear_err.is_fenced() {
                                            return Err(ProjectionFailure::Retry(Error::Fenced));
                                        }
                                        self.fenced_works.insert(work_key.to_owned());
                                        retry.get_or_insert(clear_err);
                                        return Ok(true);
                                    }
                                }
                            }
                            Ok(false) => {}
                            Err(error) => {
                                let mapped = super::super::subscriptions::catalog_error(error);
                                if self.is_fenced_projection_error(&mapped).await {
                                    return Err(ProjectionFailure::Retry(Error::Fenced));
                                }
                                self.fenced_works.insert(work_key.to_owned());
                                retry.get_or_insert(mapped);
                                return Ok(true);
                            }
                        }
                    }
                    if fence.command_id != command_id
                        && !fence.blocked_commands.iter().any(|c| c == command_id)
                        && let Err(record_err) = self
                            .management
                            .record_blocked_command_on_work_fence(
                                workspace_id,
                                work_key,
                                command_id,
                            )
                            .await
                    {
                        if record_err.is_fenced() {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        self.fenced_works.insert(work_key.to_owned());
                        retry.get_or_insert(record_err);
                        return Ok(true);
                    }
                    self.fenced_works.insert(work_key.to_owned());
                    self.body_conflicts
                        .insert(target_key.to_owned(), Self::body_conflict_error());
                    Ok(true)
                }
                Ok(None) => {
                    // Cross-command protection: check all persisted body states in this
                    // workspace for `work_key` (including unconflicted pre-edit baselines
                    // left behind by another command whose conflict tx rolled back, or
                    // orphaned conflicts whose fence is missing).
                    let work_states = match self
                        .management
                        .list_target_projection_body_states_for_work(workspace_id, work_key)
                        .await
                    {
                        Ok(states) => states,
                        Err(error) => {
                            if error.is_fenced() {
                                return Err(ProjectionFailure::Retry(Error::Fenced));
                            }
                            self.fenced_works.insert(work_key.to_owned());
                            retry.get_or_insert(error);
                            return Ok(true);
                        }
                    };
                    for other_state in work_states {
                        if other_state.conflicted {
                            let resolved_work_id = match other_state.baseline.work_id.clone() {
                                Some(id) => Some(id),
                                None => match catalog.lookup_work_id_by_key(work_key).await {
                                    Ok(id) => id,
                                    Err(error) => {
                                        let mapped =
                                            super::super::subscriptions::catalog_error(error);
                                        if self.is_fenced_projection_error(&mapped).await {
                                            return Err(ProjectionFailure::Retry(Error::Fenced));
                                        }
                                        self.fenced_works.insert(work_key.to_owned());
                                        retry.get_or_insert(mapped);
                                        return Ok(true);
                                    }
                                },
                            };
                            if let Some(work_id) = resolved_work_id.as_deref() {
                                match catalog
                                    .is_work_body_conflict_resolved_by_lock(
                                        work_id,
                                        Some(&other_state.baseline),
                                    )
                                    .await
                                {
                                    Ok(true) => {
                                        if let Err(clear_err) = self
                                            .management
                                            .clear_lock_resolved_work_body_conflict(
                                                workspace_id,
                                                work_key,
                                            )
                                            .await
                                        {
                                            if clear_err.is_fenced() {
                                                return Err(ProjectionFailure::Retry(
                                                    Error::Fenced,
                                                ));
                                            }
                                            self.fenced_works.insert(work_key.to_owned());
                                            retry.get_or_insert(clear_err);
                                            return Ok(true);
                                        }
                                        continue;
                                    }
                                    Ok(false) => {}
                                    Err(error) => {
                                        let mapped =
                                            super::super::subscriptions::catalog_error(error);
                                        if self.is_fenced_projection_error(&mapped).await {
                                            return Err(ProjectionFailure::Retry(Error::Fenced));
                                        }
                                        self.fenced_works.insert(work_key.to_owned());
                                        retry.get_or_insert(mapped);
                                        return Ok(true);
                                    }
                                }
                            }
                            self.fenced_works.insert(work_key.to_owned());
                            let blocked_commands = if other_state.command_id != command_id {
                                vec![command_id.to_owned()]
                            } else {
                                Vec::new()
                            };
                            let healed = WorkBodyConflictFence {
                                version: 1,
                                conflict_id: uuid::Uuid::now_v7().to_string(),
                                workspace_id: other_state.workspace_id.clone(),
                                work_key: other_state.work_key.clone(),
                                work_item_id: resolved_work_id,
                                command_id: other_state.command_id.clone(),
                                target_key: other_state.target_key.clone(),
                                blocked_commands,
                            };
                            if let Err(save_err) = self
                                .management
                                .save_target_body_conflict_atomically(&other_state, &healed)
                                .await
                            {
                                if save_err.is_fenced() {
                                    return Err(ProjectionFailure::Retry(Error::Fenced));
                                }
                                retry.get_or_insert(save_err);
                                return Ok(true);
                            }
                            self.body_conflicts
                                .insert(target_key.to_owned(), Self::body_conflict_error());
                            return Ok(true);
                        }
                        self.known_work_baselines
                            .entry(work_key.to_owned())
                            .or_insert(other_state.baseline);
                    }
                    Ok(false)
                }
                Err(error) => {
                    if error.is_fenced() {
                        return Err(ProjectionFailure::Retry(Error::Fenced));
                    }
                    self.fenced_works.insert(work_key.to_owned());
                    retry.get_or_insert(error);
                    Ok(true)
                }
            }
        })
    }

    /// Persist body projection failure state cleanly for BOTH zero-media and file
    /// projection paths:
    /// - On `BodyConflict`, immediately fence `work_key` in memory AND commit
    ///   `(TargetProjectionBodyState { conflicted: true }, WorkBodyConflictFence)`
    ///   in a SINGLE SQL transaction. If that transaction fails, `work_key` stays
    ///   fenced in memory for the remainder of this drain pass so sibling targets
    ///   on the same Work cannot race ahead, while unrelated Works still finish.
    /// - On non-conflict transient failures with a captured baseline, persist the
    ///   unconflicted baseline so retries retain the pre-edit observation.
    fn persist_body_projection_failure<'a>(
        &'a mut self,
        request: &'a SubmitJob,
        target_key: &'a str,
        scoped_work_key: Option<String>,
        baseline: Option<trove_core::library::catalog::projection::ObservedWorkBodyBaseline>,
        is_conflict: bool,
        retry: &'a mut Option<Error>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::result::Result<bool, ProjectionFailure>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if is_conflict {
                if let Some(work_key) = scoped_work_key.as_ref() {
                    self.fenced_works.insert(work_key.clone());
                }
                if let (Some(observed), Some(work_key)) = (baseline, scoped_work_key) {
                    let work_item_id = observed.work_id.clone();
                    let state = TargetProjectionBodyState {
                        version: 1,
                        workspace_id: request.space.workspace_id.clone(),
                        command_id: request.key.command_id.clone(),
                        target_key: target_key.to_owned(),
                        work_key: work_key.clone(),
                        baseline: observed,
                        conflicted: true,
                    };
                    let fence = WorkBodyConflictFence {
                        version: 1,
                        conflict_id: uuid::Uuid::now_v7().to_string(),
                        workspace_id: request.space.workspace_id.clone(),
                        work_key,
                        work_item_id,
                        command_id: request.key.command_id.clone(),
                        target_key: target_key.to_owned(),
                        blocked_commands: Vec::new(),
                    };
                    if let Err(save_err) = self
                        .management
                        .save_target_body_conflict_atomically(&state, &fence)
                        .await
                    {
                        if save_err.is_fenced() {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        retry.get_or_insert(save_err);
                        return Ok(false);
                    }
                }
                return Ok(true);
            }
            if let (Some(observed), Some(work_key)) = (baseline, scoped_work_key) {
                let state = TargetProjectionBodyState {
                    version: 1,
                    workspace_id: request.space.workspace_id.clone(),
                    command_id: request.key.command_id.clone(),
                    target_key: target_key.to_owned(),
                    work_key: work_key.clone(),
                    baseline: observed,
                    conflicted: false,
                };
                if let Err(save_err) = self
                    .management
                    .save_target_projection_body_state(&state)
                    .await
                {
                    if save_err.is_fenced() {
                        return Err(ProjectionFailure::Retry(Error::Fenced));
                    }
                    self.fenced_works.insert(work_key);
                    retry.get_or_insert(save_err);
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    /// Re-verify an already-conflicted target state: if the user explicitly locked
    /// `body` (and protected `summary`), clear the conflict atomically and return
    /// `Ok(false)` (no longer blocked). Otherwise verify/backfill its durable
    /// `WorkBodyConflictFence`, fence `work_key` in memory, and return `Ok(true)`.
    fn handle_existing_conflicted_target<'a>(
        &'a mut self,
        catalog: &'a trove_core::library::catalog::Catalog<'a>,
        workspace_id: &'a str,
        target_key: &'a str,
        state: &'a TargetProjectionBodyState,
        retry: &'a mut Option<Error>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::result::Result<bool, ProjectionFailure>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let resolved_work_id = match state.baseline.work_id.clone() {
                Some(id) => Some(id),
                None => match catalog.lookup_work_id_by_key(&state.work_key).await {
                    Ok(id) => id,
                    Err(error) => {
                        let mapped = super::super::subscriptions::catalog_error(error);
                        if self.is_fenced_projection_error(&mapped).await {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        self.fenced_works.insert(state.work_key.clone());
                        retry.get_or_insert(mapped);
                        return Ok(true);
                    }
                },
            };
            let resolved_by_lock = if let Some(work_id) = resolved_work_id.as_deref() {
                match catalog
                    .is_work_body_conflict_resolved_by_lock(work_id, Some(&state.baseline))
                    .await
                {
                    Ok(resolved) => resolved,
                    Err(error) => {
                        let mapped = super::super::subscriptions::catalog_error(error);
                        if self.is_fenced_projection_error(&mapped).await {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        self.fenced_works.insert(state.work_key.clone());
                        retry.get_or_insert(mapped);
                        return Ok(true);
                    }
                }
            } else {
                false
            };
            if resolved_by_lock {
                if let Err(clear_err) = self
                    .management
                    .clear_lock_resolved_work_body_conflict(workspace_id, &state.work_key)
                    .await
                {
                    if clear_err.is_fenced() {
                        return Err(ProjectionFailure::Retry(Error::Fenced));
                    }
                    self.fenced_works.insert(state.work_key.clone());
                    retry.get_or_insert(clear_err);
                    return Ok(true);
                }
                return Ok(false);
            }
            self.fenced_works.insert(state.work_key.clone());
            match self
                .management
                .work_body_conflict_fence(workspace_id, &state.work_key)
                .await
            {
                Ok(Some(_)) => {}
                Ok(None) => {
                    let healed = WorkBodyConflictFence {
                        version: 1,
                        conflict_id: uuid::Uuid::now_v7().to_string(),
                        workspace_id: state.workspace_id.clone(),
                        work_key: state.work_key.clone(),
                        work_item_id: resolved_work_id,
                        command_id: state.command_id.clone(),
                        target_key: state.target_key.clone(),
                        blocked_commands: Vec::new(),
                    };
                    if let Err(save_err) = self
                        .management
                        .save_target_body_conflict_atomically(state, &healed)
                        .await
                    {
                        if save_err.is_fenced() {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        retry.get_or_insert(save_err);
                        return Ok(true);
                    }
                }
                Err(error) => {
                    if error.is_fenced() {
                        return Err(ProjectionFailure::Retry(Error::Fenced));
                    }
                    retry.get_or_insert(error);
                    return Ok(true);
                }
            }
            self.body_conflicts
                .insert(target_key.to_owned(), Self::body_conflict_error());
            Ok(true)
        })
    }

    /// Returns `Ok(Some(scoped_work_key))` when the target is ready to be marked
    /// projected (with `scoped_work_key` populated when this target replaced Work
    /// body text), or `Ok(None)` when it remains pending.
    async fn project_target_to_catalog(
        &mut self,
        library: &Library,
        catalog: &trove_core::library::catalog::Catalog<'_>,
        jobs: &JobStore,
        request: &SubmitJob,
        target: &TargetSnapshot,
        retry: &mut Option<Error>,
    ) -> std::result::Result<Option<Option<String>>, ProjectionFailure> {
        // Always check persisted body-conflict state BEFORE any acknowledgement
        // shortcut (including superseded receipts) so an unresolved body conflict
        // can never be silently marked projected or cleared after restart.
        // If this read fails before we even know the target's `work_key`, abort the
        // current pass with Retry so later sibling targets cannot jump ahead.
        let mut preloaded_body_state = self
            .management
            .target_projection_body_state(
                &request.space.workspace_id,
                &request.key.command_id,
                &target.key,
            )
            .await
            .map_err(ProjectionFailure::Retry)?;
        if let Some(state) = preloaded_body_state.as_ref()
            && state.conflicted
        {
            if self
                .handle_existing_conflicted_target(
                    catalog,
                    &request.space.workspace_id,
                    &target.key,
                    state,
                    retry,
                )
                .await?
            {
                return Ok(None);
            }
            preloaded_body_state = None;
        }
        let receipt = target.publication.as_ref();
        if let Some(receipt) = receipt
            && is_superseded_receipt(jobs, receipt).await?
        {
            tracing::debug!(
                target: "trove_management::runtime::scheduler",
                job_id = %request.key.command_id,
                target_key = %target.key,
                receipt_revision = receipt.object.revision,
                "acknowledging superseded publication receipt without applying stale metadata"
            );
            return Ok(Some(None));
        }
        let file = receipt.and_then(|receipt| receipt.object.file.as_ref());

        // Zero-media work publication: either a metadata-only receipt (`file: None`) or a
        // queued zero-media work target without a File item.
        let (Some(receipt), Some(file)) = (receipt, file) else {
            let (effective_provider, public) = match resolve_zero_media_publication(
                &request.plugin_id,
                self.delegated_owner.as_ref(),
                &target.source,
            ) {
                Ok((provider, public)) => (provider.to_owned(), public),
                Err(error) => {
                    return self
                        .handle_target_failure(request, target, error, retry, true)
                        .await;
                }
            };
            let effective_provider = effective_provider.as_str();
            let effective_scope =
                match public.effective_account_scope(effective_provider, &AccountScope::Shared) {
                    Ok(scope) => scope,
                    Err(error) => {
                        return self
                            .handle_target_failure(
                                request,
                                target,
                                super::super::subscriptions::catalog_error(error),
                                retry,
                                true,
                            )
                            .await;
                    }
                };
            let scoped_work_key = if public.replaces_body_text() {
                match public
                    .work_external_id_scoped(effective_provider, &effective_scope)
                    .and_then(|id| id.key())
                {
                    Ok(key) => Some(key),
                    Err(error) => {
                        return self
                            .handle_target_failure(
                                request,
                                target,
                                super::super::subscriptions::catalog_error(error),
                                retry,
                                true,
                            )
                            .await;
                    }
                }
            } else {
                None
            };
            if let Some(work_key) = scoped_work_key.as_deref()
                && self
                    .check_work_body_fence(
                        catalog,
                        &request.space.workspace_id,
                        &request.key.command_id,
                        work_key,
                        &target.key,
                        retry,
                    )
                    .await?
            {
                return Ok(None);
            }
            let mut baseline = if public.replaces_body_text() {
                preloaded_body_state.take().map(|state| state.baseline)
            } else {
                None
            };
            if public.replaces_body_text()
                && baseline.is_none()
                && let Some(work_key) = scoped_work_key.as_deref()
            {
                let captured = if let Some(existing) = self.known_work_baselines.get(work_key) {
                    Ok(existing.retarget_for_publication(&public))
                } else {
                    self.management
                        .capture_target_body_baseline(
                            library,
                            effective_provider,
                            effective_scope.as_str(),
                            &public,
                            request.incremental.is_some(),
                        )
                        .await
                };
                match captured {
                    Ok(captured) => {
                        let initial_state = TargetProjectionBodyState {
                            version: 1,
                            workspace_id: request.space.workspace_id.clone(),
                            command_id: request.key.command_id.clone(),
                            target_key: target.key.clone(),
                            work_key: work_key.to_owned(),
                            baseline: captured.clone(),
                            conflicted: false,
                        };
                        if let Err(save_err) = self
                            .management
                            .save_target_projection_body_state(&initial_state)
                            .await
                        {
                            if save_err.is_fenced() {
                                return Err(ProjectionFailure::Retry(Error::Fenced));
                            }
                            self.fenced_works.insert(work_key.to_owned());
                            retry.get_or_insert(save_err);
                            return Ok(None);
                        }
                        self.known_work_baselines
                            .entry(work_key.to_owned())
                            .or_insert_with(|| captured.clone());
                        baseline = Some(captured);
                    }
                    Err(error) => {
                        self.fenced_works.insert(work_key.to_owned());
                        return self
                            .handle_target_failure(request, target, error, retry, false)
                            .await;
                    }
                }
            }
            let result = if request.incremental.is_some() {
                Box::pin(self.management.project_subscribed_work_with_baseline(
                    &self.platform,
                    library,
                    effective_provider,
                    self.view.as_ref(),
                    effective_scope.as_str(),
                    &public,
                    &mut baseline,
                ))
                .await
                .map(|_| ())
            } else {
                Box::pin(catalog.project_work_metadata_with_baseline(
                    effective_provider,
                    self.view.as_ref(),
                    effective_scope.as_str(),
                    &public,
                    &mut baseline,
                ))
                .await
                .map(|_| ())
                .map_err(super::super::subscriptions::catalog_error)
            };
            if let Err(error) = result {
                if self.is_fenced_projection_error(&error).await {
                    return Err(ProjectionFailure::Retry(Error::Fenced));
                }
                let is_conflict = is_body_conflict_error(&error);
                if !self
                    .persist_body_projection_failure(
                        request,
                        &target.key,
                        scoped_work_key,
                        baseline,
                        is_conflict,
                        retry,
                    )
                    .await?
                {
                    return Ok(None);
                }
                let superseded = if !is_conflict && let Some(receipt) = receipt {
                    error.code() == connectrpc::ErrorCode::Aborted
                        && is_superseded_receipt(jobs, receipt).await?
                } else {
                    false
                };
                if !superseded {
                    return self
                        .handle_target_failure(request, target, error, retry, false)
                        .await;
                }
                return Ok(Some(None));
            }
            return Ok(Some(scoped_work_key));
        };

        let (effective_provider, public) = match resolve_target_publication_live(
            &self.management,
            &request.space.workspace_id,
            &request.plugin_id,
            self.delegated_owner.as_ref(),
            &target.source,
            file,
            self.local_collection.as_deref(),
        )
        .await
        {
            Ok((provider, public)) => (provider.to_owned(), public),
            Err(error) => {
                let terminal = is_terminal_projection_error(&error);
                return self
                    .handle_target_failure(request, target, error, retry, terminal)
                    .await;
            }
        };
        let effective_provider = effective_provider.as_str();
        let public = if identity::is_local_provider(effective_provider) {
            match resolve_local_import_location(
                &target.source,
                self.local_root_scope.as_deref(),
                self.local_collection.as_deref(),
            ) {
                Ok(Some((root_id, rel_path))) => {
                    match public.with_source_location(root_id.as_deref(), &rel_path) {
                        Ok(enriched) => enriched,
                        Err(error) => {
                            return self
                                .handle_target_failure(
                                    request,
                                    target,
                                    super::super::subscriptions::catalog_error(error),
                                    retry,
                                    true,
                                )
                                .await;
                        }
                    }
                }
                Ok(None) => public,
                Err(error) => {
                    return self
                        .handle_target_failure(request, target, error, retry, true)
                        .await;
                }
            }
        } else {
            public
        };
        let effective_scope =
            match public.effective_account_scope(effective_provider, &AccountScope::Shared) {
                Ok(scope) => scope,
                Err(error) => {
                    return self
                        .handle_target_failure(
                            request,
                            target,
                            super::super::subscriptions::catalog_error(error),
                            retry,
                            true,
                        )
                        .await;
                }
            };
        let (work_key, member_key) = match (
            public
                .work_external_id_scoped(effective_provider, &effective_scope)
                .and_then(|id| id.key()),
            public
                .member_external_id_scoped(effective_provider, &effective_scope)
                .and_then(|id| id.key()),
        ) {
            (Ok(work_key), Ok(member_key)) => (work_key, member_key),
            (Err(error), _) | (_, Err(error)) => {
                return self
                    .handle_target_failure(
                        request,
                        target,
                        super::super::subscriptions::catalog_error(error),
                        retry,
                        true,
                    )
                    .await;
            }
        };
        let variant_key = public.variant_key().to_owned();
        let logical_owner = LogicalFileOwner {
            source_provider: effective_provider.to_owned(),
            work_key,
            member_key,
            variant_key: variant_key.clone(),
        };
        if let Err(error) = self
            .management
            .reserve_file_ownership(
                &library.space(),
                Some(&receipt.object.reference),
                &receipt.object.item_id,
                &logical_owner,
            )
            .await
        {
            let force_terminal = matches!(error, Error::Conflict);
            return self
                .handle_target_failure(request, target, error, retry, force_terminal)
                .await;
        }
        let scoped_work_key = if public.replaces_body_text() {
            match public
                .work_external_id_scoped(effective_provider, &effective_scope)
                .and_then(|id| id.key())
            {
                Ok(key) => Some(key),
                Err(error) => {
                    return self
                        .handle_target_failure(
                            request,
                            target,
                            super::super::subscriptions::catalog_error(error),
                            retry,
                            true,
                        )
                        .await;
                }
            }
        } else {
            None
        };
        if let Some(work_key) = scoped_work_key.as_deref()
            && self
                .check_work_body_fence(
                    catalog,
                    &request.space.workspace_id,
                    &request.key.command_id,
                    work_key,
                    &target.key,
                    retry,
                )
                .await?
        {
            return Ok(None);
        }
        let mut baseline = if public.replaces_body_text() {
            preloaded_body_state.take().map(|state| state.baseline)
        } else {
            None
        };
        if public.replaces_body_text()
            && baseline.is_none()
            && let Some(work_key) = scoped_work_key.as_deref()
        {
            let captured = if let Some(existing) = self.known_work_baselines.get(work_key) {
                Ok(existing.retarget_for_publication(&public))
            } else {
                self.management
                    .capture_target_body_baseline(
                        library,
                        effective_provider,
                        effective_scope.as_str(),
                        &public,
                        request.incremental.is_some(),
                    )
                    .await
            };
            match captured {
                Ok(captured) => {
                    let initial_state = TargetProjectionBodyState {
                        version: 1,
                        workspace_id: request.space.workspace_id.clone(),
                        command_id: request.key.command_id.clone(),
                        target_key: target.key.clone(),
                        work_key: work_key.to_owned(),
                        baseline: captured.clone(),
                        conflicted: false,
                    };
                    if let Err(save_err) = self
                        .management
                        .save_target_projection_body_state(&initial_state)
                        .await
                    {
                        if save_err.is_fenced() {
                            return Err(ProjectionFailure::Retry(Error::Fenced));
                        }
                        self.fenced_works.insert(work_key.to_owned());
                        retry.get_or_insert(save_err);
                        return Ok(None);
                    }
                    self.known_work_baselines
                        .entry(work_key.to_owned())
                        .or_insert_with(|| captured.clone());
                    baseline = Some(captured);
                }
                Err(error) => {
                    self.fenced_works.insert(work_key.to_owned());
                    return self
                        .handle_target_failure(request, target, error, retry, false)
                        .await;
                }
            }
        }
        let published = PublishedFile {
            item_id: &receipt.object.item_id,
            file: Some(file),
            first_published_at_ms: receipt.first_published_at_ms,
            reimported_at_ms: if request.incremental.is_none() {
                receipt.replaced_at_ms
            } else {
                None
            },
            view: self.view.as_ref(),
            account_scope: effective_scope.as_str(),
        };
        let result = if request.incremental.is_some() {
            Box::pin(
                self.management
                    .project_subscribed_member_cached_with_baseline(
                        &self.platform,
                        library,
                        effective_provider,
                        published,
                        &public,
                        &variant_key,
                        None,
                        &mut self.work_cache,
                        &mut baseline,
                    ),
            )
            .await
        } else {
            Box::pin(catalog.project_metadata_cached_with_baseline(
                effective_provider,
                published,
                &public,
                &mut self.work_cache,
                &mut baseline,
            ))
            .await
            .map_err(super::super::subscriptions::catalog_error)
        };
        if let Err(error) = result {
            if self.is_fenced_projection_error(&error).await {
                return Err(ProjectionFailure::Retry(Error::Fenced));
            }
            let is_conflict = is_body_conflict_error(&error);
            if !self
                .persist_body_projection_failure(
                    request,
                    &target.key,
                    scoped_work_key,
                    baseline,
                    is_conflict,
                    retry,
                )
                .await?
            {
                return Ok(None);
            }
            let superseded = !is_conflict
                && error.code() == connectrpc::ErrorCode::Aborted
                && is_superseded_receipt(jobs, receipt).await?;
            if !superseded {
                return self
                    .handle_target_failure(request, target, error, retry, false)
                    .await;
            }
            return Ok(Some(None));
        }
        if variant_key == trove_core::library::catalog::projection::RESIZED_VARIANT
            && let Err(error) = Box::pin(crate::quality_index::register(
                library,
                &self.management,
                effective_provider,
                &public,
                published.item_id,
            ))
            .await
        {
            // Keep the ordinary checkpoint independent of the optional backfill.
            crate::Failure::record(error, "quality_registration");
        }
        Ok(Some(scoped_work_key))
    }
}

impl crate::ManagementStore {
    // These are immutable outcomes of this command, independent of the subscription's
    // current exclusion set, which can be cleared by a later run.
    pub(in crate::runtime) async fn projection_quarantines_for_job(
        &self,
        request: &SubmitJob,
    ) -> Result<BTreeMap<String, SubscriptionProjectionQuarantine>> {
        if request.incremental.is_none() {
            return Ok(BTreeMap::new());
        }
        Ok(self
            .list_projection_quarantines_for_command(
                &request.space.workspace_id,
                &request.plugin_id,
                &request.key.command_id,
            )
            .await?
            .into_iter()
            .map(|entry| (entry.target_key.clone(), entry))
            .collect())
    }
}

pub(in crate::runtime) async fn settle(
    management: &crate::ManagementStore,
    jobs: &JobStore,
    job: &JobSnapshot,
    retry: &BTreeSet<String>,
    ordinary: bool,
) -> Result<storage::FileSettlement> {
    let mut result = storage::FileSettlement::default();
    let completed = job.state == JobState::Completed;
    if completed {
        result.checkpoint = job.candidate_checkpoint.clone();
    }
    let key = &job.request.key;
    let quarantines = management
        .projection_quarantines_for_job(&job.request)
        .await?;
    let pending_empty = completed && jobs.pending_projections(key, "", 1).await?.is_empty();
    let mut all_expected_published_and_projected = pending_empty && quarantines.is_empty();
    // A cursor only resumes discovery. Only the provider's root boundary can cover a hole.
    let root_file_parent = if !completed
        && ordinary
        && job.placements == 0
        && job
            .candidate_checkpoint
            .as_ref()
            .is_some_and(|v| !v.is_empty())
        && let Some(root) = &job.root_target
    {
        let root = jobs.target(key, root).await?;
        root.item_id
            .filter(|_| root.source.directory && root.enumerated)
    } else {
        None
    };
    let mut covered = root_file_parent.is_some();
    let mut earliest: Option<TargetCheckpoint> = None;
    let mut after = String::new();
    loop {
        let page = jobs.targets(key, &after, store::MAX_PAGE).await?;
        let full = page.len() == store::MAX_PAGE as usize;
        for target in page {
            after = target.key;
            result.excluded_targets += u64::from(target.excluded);
            if let Some(quarantine) = quarantines.get(&after) {
                all_expected_published_and_projected = false;
                result.quarantined.insert(
                    target.source.id.clone(),
                    QuarantinedTarget {
                        version: quarantine.source_version.clone(),
                        error_code: quarantine.error_code,
                        diagnostic_label: quarantine.diagnostic_label.clone(),
                        command_id: quarantine.command_id.clone(),
                    },
                );
                if retry.contains(&target.source.id) {
                    result.fulfilled.insert(target.source.id);
                }
                continue;
            }
            if target.source.directory {
                covered &= Some(&after) == job.root_target.as_ref();
                continue;
            }
            covered &= target.parent_item_id == root_file_parent;
            let projected_target = target.projected
                && (target.publication.is_some() || is_zero_media_source(&target.source));
            if target.excluded || projected_target {
                if target.failure.is_some() {
                    all_expected_published_and_projected = false;
                } else if projected_target {
                    result
                        .published
                        .insert(target.source.id.clone(), target.source.version.clone());
                }
                if retry.contains(&target.source.id) {
                    result.fulfilled.insert(target.source.id);
                }
                continue;
            }
            all_expected_published_and_projected = false;
            if target.failure.is_some() {
                result.failed.insert(target.source.id);
            }
            if covered {
                match target.checkpoint_before {
                    None => covered = false,
                    Some(boundary)
                        if earliest
                            .as_ref()
                            .is_none_or(|first| boundary.position < first.position) =>
                    {
                        earliest = Some(boundary);
                    }
                    Some(boundary)
                        if earliest.as_ref().is_some_and(|first| {
                            first.position == boundary.position
                                && first.checkpoint != boundary.checkpoint
                        }) =>
                    {
                        covered = false;
                    }
                    Some(_) => {}
                }
            }
        }
        if !full {
            break;
        }
    }
    result.all_expected_published_and_projected = all_expected_published_and_projected;
    if covered {
        result.checkpoint = earliest.map(|first| first.checkpoint);
    }
    Ok(result)
}

#[derive(serde::Deserialize)]
struct ExternalIdProbe {
    external_id: ExternalId,
}

#[derive(serde::Deserialize)]
struct DelegatedMediaProbe {
    #[serde(default)]
    media: Option<ExternalIdProbe>,
}

fn is_zero_media_source(source: &SourceTarget) -> bool {
    !source.directory
        && !source.public_metadata.is_empty()
        && PublicationMetadata::parse(&source.public_metadata).is_ok_and(|meta| !meta.has_media())
}

fn namespace_matches_provider(namespace: &str, provider: &str) -> bool {
    namespace == provider
        || namespace
            .strip_prefix(provider)
            .is_some_and(|rest| rest.starts_with(':'))
}

fn delegated_namespace_matches_owner(namespace: &str, owner_provider: &str) -> bool {
    if namespace.starts_with("trove:") {
        return false;
    }
    if namespace_matches_provider(namespace, owner_provider) {
        return true;
    }
    if let Ok(slug) = identity::canonical_provider_slug(owner_provider)
        && namespace_matches_provider(namespace, &slug)
    {
        return true;
    }
    if let Ok(base) = identity::canonical_entity_namespace(owner_provider, &AccountScope::Shared)
        && namespace_matches_provider(namespace, &base)
    {
        return true;
    }
    false
}

fn validate_public_metadata_namespaces(
    public_metadata: &[u8],
    public: &PublicationMetadata,
    effective_provider: &str,
    delegated_owner: Option<&DelegatedPublicationOwner>,
) -> Result<AccountScope> {
    // Validate ALL authors (`author` or multi-author `authors`), `work`, optional `media`,
    // and account scope consistency via the authoritative Catalog validator.
    let scope = public
        .effective_account_scope(effective_provider, &AccountScope::Shared)
        .map_err(super::super::subscriptions::catalog_error)?;
    public
        .validate_namespaces(effective_provider, &scope)
        .map_err(super::super::subscriptions::catalog_error)?;
    let scoped_work = public
        .work_external_id_scoped(effective_provider, &scope)
        .map_err(super::super::subscriptions::catalog_error)?;
    let scoped_authors = public
        .author_external_ids_scoped(effective_provider, &scope)
        .map_err(super::super::subscriptions::catalog_error)?;

    if let Some(owner) = delegated_owner {
        let probe: DelegatedMediaProbe = serde_json::from_slice(public_metadata)
            .map_err(|_| Error::Invalid("invalid public publication metadata"))?;
        for author in &scoped_authors {
            if !delegated_namespace_matches_owner(&author.namespace, &owner.provider) {
                return Err(Error::Invalid(
                    "delegated publication namespace is not authorized for verified owner",
                ));
            }
        }
        if !delegated_namespace_matches_owner(&scoped_work.namespace, &owner.provider) {
            return Err(Error::Invalid(
                "delegated publication namespace is not authorized for verified owner",
            ));
        }
        if let Some(media) = &probe.media
            && !delegated_namespace_matches_owner(&media.external_id.namespace, &owner.provider)
        {
            return Err(Error::Invalid(
                "delegated publication namespace is not authorized for verified owner",
            ));
        }
        if let Some(expected_work_key) = owner.source_key.as_deref()
            && scoped_work.value != expected_work_key
        {
            return Err(Error::Invalid(
                "delegated publication work identity does not match verified selection owner",
            ));
        }
        if let Some(expected_media_key) = owner.media_key.as_deref() {
            let Some(media) = &probe.media else {
                return Err(Error::Invalid(
                    "delegated publication missing media identity for verified selection owner",
                ));
            };
            if media.external_id.value != expected_media_key {
                return Err(Error::Invalid(
                    "delegated publication media identity does not match verified selection owner",
                ));
            }
        }
    }
    Ok(scope)
}

pub(crate) fn resolve_zero_media_publication<'a>(
    request_plugin_id: &'a str,
    delegated_owner: Option<&'a DelegatedPublicationOwner>,
    source: &SourceTarget,
) -> Result<(&'a str, PublicationMetadata)> {
    let effective_provider = match delegated_owner {
        Some(owner) => {
            crate::external::codec::valid_delegated_provider_id(&owner.provider)?;
            owner.provider.as_str()
        }
        None => request_plugin_id,
    };
    if identity::is_local_provider(effective_provider) {
        return Err(Error::Invalid(
            "local-import target requires published file bytes",
        ));
    }
    if source.public_metadata.is_empty() {
        return Err(Error::Invalid(
            "zero-media work publication requires structured public metadata",
        ));
    }
    let metadata = PublicationMetadata::parse(&source.public_metadata)
        .map_err(super::super::subscriptions::catalog_error)?;
    if metadata.has_media() {
        return Err(Error::Invalid(
            "media publication target is missing published file bytes",
        ));
    }
    validate_public_metadata_namespaces(
        &source.public_metadata,
        &metadata,
        effective_provider,
        delegated_owner,
    )?;
    Ok((effective_provider, metadata))
}

fn media_kind_str(name: &str, media_type: &str) -> &'static str {
    let normalized = normalize_mime(media_type);
    if let Some(mime) = normalized.as_deref() {
        if mime.starts_with("video/") {
            return "video";
        }
        if mime.starts_with("image/") {
            return "image";
        }
        if mime.starts_with("audio/") {
            return "audio";
        }
        if matches!(
            mime,
            "application/zip" | "application/x-7z-compressed" | "application/x-tar"
        ) {
            return "archive";
        }
        if matches!(mime, "application/pdf" | "text/plain") {
            return "document";
        }
    }
    let ext = std::path::Path::new(name)
        .extension()
        .and_then(|value| value.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some(
            "mp4" | "m4v" | "mkv" | "webm" | "mov" | "avi" | "mpeg" | "mpg" | "ts" | "wmv" | "flv",
        ) => "video",
        Some(
            "jpg" | "jpeg" | "png" | "gif" | "webp" | "tif" | "tiff" | "heic" | "avif" | "bmp",
        ) => "image",
        Some("mp3" | "m4a" | "wav" | "flac" | "ogg" | "opus" | "aac") => "audio",
        Some("zip" | "7z" | "rar" | "tar" | "gz") => "archive",
        Some("pdf" | "txt" | "rtf" | "doc" | "docx") => "document",
        _ => "file",
    }
}

fn synthesize_delegated_metadata(
    owner: &DelegatedPublicationOwner,
    work_key: &str,
    source: &SourceTarget,
    file: &ItemFile,
) -> Result<PublicationMetadata> {
    let media_key = owner.media_key.as_deref().unwrap_or(&source.id);
    let mime = normalize_mime(&file.media_type);
    let kind = media_kind_str(&source.name, &file.media_type);
    let mut media = serde_json::json!({
        "external_id": {
            "namespace": owner.provider,
            "value": media_key,
        },
        "name": source.name,
        "kind": kind,
    });
    if let Some(mime) = mime {
        media["mime"] = serde_json::Value::String(mime);
    }
    let envelope = serde_json::json!({
        "work": {
            "external_id": {
                "namespace": owner.provider,
                "value": work_key,
            },
            "title": source.name,
        },
        "media": media,
    });
    let bytes = serde_json::to_vec(&envelope).map_err(|_| Error::Schema)?;
    PublicationMetadata::parse(&bytes).map_err(super::super::subscriptions::catalog_error)
}

pub const MAX_LOCAL_COMPANION_BYTES: usize = 4096;
pub const LOCAL_OBSERVATION_SCHEMA_VERSION: u32 = 1;

const ALLOWED_LOCAL_SIDECAR_FORMATS: &[&str] = &[
    "nfo",
    "comic_info",
    "gallery_info_txt",
    "info_json",
    "json_sidecar",
];
const MAX_LOCAL_OBSERVATION_URLS: usize = 8;
const MAX_LOCAL_OBSERVATION_AUTHORS: usize = 32;
const MIN_LOCAL_DOWNLOADED_MS: i64 = -62_135_596_800_000;
const MAX_LOCAL_DOWNLOADED_MS: i64 = 253_402_300_799_999;

/// Sanitized, strictly bounded local observation handed off by `weft.local-import`
/// via `Target.public_metadata["local_observation"]`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalObservation {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidecar_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidecar_blake3: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_urls: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_client: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downloaded_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}

impl LocalObservation {
    pub fn has_observations(&self) -> bool {
        self.sidecar_format.is_some()
            || self.sidecar_blake3.is_some()
            || !self.source_urls.is_empty()
            || self.download_client.is_some()
            || self.downloaded_ms.is_some()
            || self.title.is_some()
            || self.description.is_some()
            || !self.authors.is_empty()
            || self.width.is_some()
            || self.height.is_some()
    }

    pub fn validate(&self) -> Result<()> {
        if self.schema_version != LOCAL_OBSERVATION_SCHEMA_VERSION {
            return Err(Error::Invalid(
                "unsupported local_observation schema_version",
            ));
        }
        if !self.has_observations() {
            return Err(Error::Invalid("empty local_observation payload"));
        }
        if let Some(format) = self.sidecar_format.as_deref()
            && !ALLOWED_LOCAL_SIDECAR_FORMATS.contains(&format)
        {
            return Err(Error::Invalid(
                "unsupported local_observation sidecar_format",
            ));
        }
        if let Some(hash) = self.sidecar_blake3.as_deref()
            && (hash.len() != 64
                || !hash
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        {
            return Err(Error::Invalid(
                "local_observation sidecar_blake3 must be 64 lowercase hex characters",
            ));
        }
        if let Some(rev) = self.media_revision.as_deref() {
            if rev.trim().is_empty() || rev.len() > 256 {
                return Err(Error::Invalid("invalid local_observation media_revision"));
            }
            facts::validate_public_text(rev, "local observation media_revision")
                .map_err(super::super::subscriptions::catalog_error)?;
        }
        if self.source_urls.len() > MAX_LOCAL_OBSERVATION_URLS {
            return Err(Error::Invalid("too many local_observation source_urls"));
        }
        for url in &self.source_urls {
            facts::validate_public_url(url, "local observation source_url")
                .map_err(super::super::subscriptions::catalog_error)?;
        }
        if let Some(client) = self.download_client.as_deref() {
            if client.trim().is_empty() || client.len() > 128 {
                return Err(Error::Invalid("invalid local_observation download_client"));
            }
            facts::validate_public_text(client, "local observation download_client")
                .map_err(super::super::subscriptions::catalog_error)?;
        }
        if let Some(ms) = self.downloaded_ms
            && !(MIN_LOCAL_DOWNLOADED_MS..=MAX_LOCAL_DOWNLOADED_MS).contains(&ms)
        {
            return Err(Error::Invalid("invalid local_observation downloaded_ms"));
        }
        if let Some(title) = self.title.as_deref() {
            if title.trim().is_empty() || title.len() > 1024 {
                return Err(Error::Invalid("invalid local_observation title"));
            }
            facts::validate_public_text(title, "local observation title")
                .map_err(super::super::subscriptions::catalog_error)?;
        }
        if let Some(description) = self.description.as_deref() {
            if description.trim().is_empty() || description.len() > facts::MAX_SUMMARY_BYTES {
                return Err(Error::Invalid("invalid local_observation description"));
            }
            facts::validate_public_text(description, "local observation description")
                .map_err(super::super::subscriptions::catalog_error)?;
        }
        if self.authors.len() > MAX_LOCAL_OBSERVATION_AUTHORS {
            return Err(Error::Invalid("too many local_observation authors"));
        }
        for author in &self.authors {
            if author.trim().is_empty() || author.len() > 256 {
                return Err(Error::Invalid("invalid local_observation author"));
            }
            facts::validate_public_text(author, "local observation author")
                .map_err(super::super::subscriptions::catalog_error)?;
        }
        if let Some(width) = self.width
            && (width == 0 || width > 1_000_000)
        {
            return Err(Error::Invalid("invalid local_observation width"));
        }
        if let Some(height) = self.height
            && (height == 0 || height > 1_000_000)
        {
            return Err(Error::Invalid("invalid local_observation height"));
        }
        Ok(())
    }

    /// Build a validated `trove:ext` map entry (`{"local_observation": ...}`) suitable
    /// for persisting non-secret clues onto the projected `trove:work`.
    ///
    /// Only preserves `sidecar_blake3` when `verified_companion_hash` is `true`
    /// (i.e. the ingested file itself is a verified metadata companion whose CAS
    /// BLAKE3 hash matched `sidecar_blake3`), preventing unverified media-level
    /// observations from planting arbitrary CAS blob pointers.
    pub fn to_work_ext(
        &self,
        verified_companion_hash: bool,
    ) -> Result<serde_json::Map<String, serde_json::Value>> {
        self.validate()?;
        let mut sanitized = self.clone();
        if !verified_companion_hash {
            sanitized.sidecar_blake3 = None;
        }
        let mut val = serde_json::to_value(&sanitized).map_err(|_| Error::Schema)?;
        if verified_companion_hash
            && sanitized.sidecar_blake3.is_some()
            && let Some(obj) = val.as_object_mut()
        {
            obj.insert("sidecar_verified".into(), serde_json::Value::Bool(true));
        }
        let mut ext = serde_json::Map::new();
        ext.insert("local_observation".into(), val);
        facts::validate_ext(&ext).map_err(super::super::subscriptions::catalog_error)?;
        Ok(ext)
    }
}

/// Fail-closed integrity check binding `local_observation.sidecar_blake3` to the
/// ingested companion CAS blob hash.
pub fn verify_local_observation_companion_hash(
    observation: &LocalObservation,
    companion_cas_hash: &str,
) -> Result<()> {
    observation.validate()?;
    if let Some(expected) = observation.sidecar_blake3.as_deref()
        && expected != companion_cas_hash
    {
        return Err(Error::Evidence(
            "local_observation sidecar_blake3 does not match ingested companion CAS blob",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedLocalDiscoveryEnvelope {
    companion: Option<LocalCompanionRole>,
    observation: Option<LocalObservation>,
}

fn parse_local_companion_observation(bytes: &[u8]) -> Result<ParsedLocalDiscoveryEnvelope> {
    struct DiscoveryObjectVisitor;

    impl<'de> serde::de::Visitor<'de> for DiscoveryObjectVisitor {
        type Value = ParsedLocalDiscoveryEnvelope;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(
                "a JSON object containing only allowlisted `companion` and/or `local_observation` fields",
            )
        }

        fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            let mut companion: Option<LocalCompanionRole> = None;
            let mut observation: Option<LocalObservation> = None;
            while let Some(key) = map.next_key::<String>()? {
                match key.as_str() {
                    "companion" => {
                        if companion.is_some() {
                            return Err(serde::de::Error::duplicate_field("companion"));
                        }
                        companion = Some(map.next_value::<LocalCompanionRole>()?);
                    }
                    "local_observation" => {
                        if observation.is_some() {
                            return Err(serde::de::Error::duplicate_field("local_observation"));
                        }
                        observation = Some(map.next_value::<LocalObservation>()?);
                    }
                    _ => {
                        return Err(serde::de::Error::unknown_field(
                            &key,
                            &["companion", "local_observation"],
                        ));
                    }
                }
            }
            if companion.is_none() && observation.is_none() {
                return Err(serde::de::Error::missing_field(
                    "companion or local_observation",
                ));
            }
            Ok(ParsedLocalDiscoveryEnvelope {
                companion,
                observation,
            })
        }
    }

    if bytes.len() > MAX_LOCAL_COMPANION_BYTES {
        return Err(Error::Invalid(
            "local discovery public_metadata exceeds 4 KiB limit",
        ));
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let parsed = serde::Deserializer::deserialize_map(&mut de, DiscoveryObjectVisitor)
        .map_err(|_| Error::Invalid("invalid local discovery public_metadata envelope"))?;
    de.end()
        .map_err(|_| Error::Invalid("trailing data in local discovery public_metadata"))?;
    if let Some(obs) = &parsed.observation {
        obs.validate()?;
    }
    Ok(parsed)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LocalPublicMetadataInput {
    Explicit(LocalTargetMetadata),
    Discovered {
        companion: Option<LocalCompanionRole>,
        observation: Option<LocalObservation>,
    },
}

/// Deterministic bounded slot key for persisting a stable `local-member:<uuid>`
/// per discovered `weft.local-import` target. Hashes `source.id` so long relative
/// paths (up to 3+ KiB hex-encoded) always fit within the 2048-byte slot limit.
pub(crate) fn local_member_slot_key(source_id: &str) -> Result<String> {
    if source_id.is_empty() {
        return Err(Error::Invalid("local-import target id must not be empty"));
    }
    Ok(format!(
        "local-target-v1:{}",
        blake3::hash(source_id.as_bytes()).to_hex()
    ))
}

/// Classify `public_metadata` emitted for a local provider target into either an
/// explicit persisted `LocalTargetMetadata` envelope or a live `weft.local-import`
/// discovery payload (empty bytes, `companion`, and/or `local_observation`).
/// Any unknown top-level key or invalid observation fails closed.
pub fn parse_local_public_metadata(bytes: &[u8]) -> Result<LocalPublicMetadataInput> {
    if bytes.is_empty() {
        return Ok(LocalPublicMetadataInput::Discovered {
            companion: None,
            observation: None,
        });
    }
    match LocalTargetMetadata::parse(bytes) {
        Ok(meta) => Ok(LocalPublicMetadataInput::Explicit(meta)),
        Err(_) => {
            let discovered = parse_local_companion_observation(bytes)?;
            Ok(LocalPublicMetadataInput::Discovered {
                companion: discovered.companion,
                observation: discovered.observation,
            })
        }
    }
}

pub(crate) fn local_promotion_evidence(
    source: &SourceTarget,
    file: Option<&ItemFile>,
    observation: Option<&LocalObservation>,
) -> identity::LocalPromotionEvidence {
    let mut evidence = identity::LocalPromotionEvidence::default();
    if let Some(obs) = observation {
        if let Some(url) = obs.source_urls.first()
            && facts::validate_public_url(url, "local promotion source url").is_ok()
        {
            evidence.source_url = Some(url.clone());
            if let Ok(parsed) = url::Url::parse(url)
                && let Some(host) = parsed.host_str()
            {
                let normalized = host.to_ascii_lowercase();
                if facts::validate_public_text(&normalized, "local promotion origin host").is_ok() {
                    evidence.origin_host = Some(normalized);
                }
            }
        }
        if let Some(client) = &obs.download_client {
            let candidate = identity::LocalPromotionEvidence {
                download_client: Some(client.clone()),
                ..Default::default()
            };
            if candidate.validate().is_ok() {
                evidence.download_client = candidate.download_client;
            }
        }
    }
    if !source.name.is_empty() {
        let candidate = identity::LocalPromotionEvidence {
            original_name: Some(source.name.clone()),
            ..Default::default()
        };
        if candidate.validate().is_ok() {
            evidence.original_name = candidate.original_name;
        }
    }
    if let Some(file) = file
        && !file.hash.is_empty()
    {
        let candidate = identity::LocalPromotionEvidence {
            content_hash: Some(file.hash.clone()),
            ..Default::default()
        };
        if candidate.validate().is_ok() {
            evidence.content_hash = candidate.content_hash;
        }
    }
    evidence
}

fn merge_promotion_evidence(
    base: &mut identity::LocalPromotionEvidence,
    fresh: identity::LocalPromotionEvidence,
) {
    if base.source_url.is_none() {
        base.source_url = fresh.source_url;
    }
    if base.origin_host.is_none() {
        base.origin_host = fresh.origin_host;
    }
    if base.download_client.is_none() {
        base.download_client = fresh.download_client;
    }
    if base.original_name.is_none() {
        base.original_name = fresh.original_name;
    }
    if base.content_hash.is_none() {
        base.content_hash = fresh.content_hash;
    }
}

/// Resolve an explicit or durably persisted `LocalTargetMetadata` (`local-member:<uuid>`)
/// along with any validated `LocalObservation` for a live local-import target before
/// ownership reservation or catalog projection.
pub(crate) async fn resolve_local_target_metadata_with_observation(
    management: &crate::ManagementStore,
    workspace_id: &str,
    effective_provider: &str,
    source: &SourceTarget,
    file: Option<&ItemFile>,
) -> Result<(LocalTargetMetadata, Option<LocalObservation>)> {
    match parse_local_public_metadata(&source.public_metadata)? {
        LocalPublicMetadataInput::Explicit(meta) => Ok((meta, None)),
        LocalPublicMetadataInput::Discovered {
            companion,
            observation,
        } => {
            if let (Some(LocalCompanionRole::Metadata), Some(obs), Some(file)) =
                (companion, observation.as_ref(), file)
            {
                verify_local_observation_companion_hash(obs, &file.hash)?;
            }
            let slot_key = local_member_slot_key(&source.id)?;
            let fresh_evidence = local_promotion_evidence(source, file, observation.as_ref());
            let mut meta = management
                .resolve_or_persist_local_member_metadata(
                    workspace_id,
                    effective_provider,
                    &slot_key,
                    fresh_evidence.clone(),
                )
                .await?;
            merge_promotion_evidence(&mut meta.local_member.promotion_evidence, fresh_evidence);
            if let Some(companion) = companion {
                meta = meta.with_companion(companion);
            }
            Ok((meta, observation))
        }
    }
}

/// Resolve an explicit or durably persisted `LocalTargetMetadata` (`local-member:<uuid>`)
/// for a live local-import target before ownership reservation or catalog projection.
pub(crate) async fn resolve_local_target_metadata(
    management: &crate::ManagementStore,
    workspace_id: &str,
    effective_provider: &str,
    source: &SourceTarget,
    file: Option<&ItemFile>,
) -> Result<LocalTargetMetadata> {
    resolve_local_target_metadata_with_observation(
        management,
        workspace_id,
        effective_provider,
        source,
        file,
    )
    .await
    .map(|(meta, _)| meta)
}

/// Canonical `(work_key, member_key, variant_key)` owner tuple derived from a
/// persisted `LocalTargetMetadata` envelope.
pub(crate) fn local_target_owner_keys(
    effective_provider: &str,
    local_target: &LocalTargetMetadata,
) -> Result<(String, String, String)> {
    let placeholder = ItemFile {
        hash: String::new(),
        size: 0,
        media_type: String::new(),
    };
    let public = PublicationMetadata::from_local_target(local_target, "local", &placeholder, None)
        .map_err(super::super::subscriptions::catalog_error)?;
    let work_key = public
        .work_external_id_scoped(effective_provider, &AccountScope::Shared)
        .and_then(|id| id.key())
        .map_err(super::super::subscriptions::catalog_error)?;
    let member_key = public
        .member_external_id_scoped(effective_provider, &AccountScope::Shared)
        .and_then(|id| id.key())
        .map_err(super::super::subscriptions::catalog_error)?;
    Ok((work_key, member_key, DEFAULT_VARIANT_KEY.to_owned()))
}

async fn resolve_target_publication_live<'a>(
    management: &crate::ManagementStore,
    workspace_id: &str,
    request_plugin_id: &'a str,
    delegated_owner: Option<&'a DelegatedPublicationOwner>,
    source: &SourceTarget,
    file: &ItemFile,
    local_collection: Option<&str>,
) -> Result<(&'a str, PublicationMetadata)> {
    let effective_provider = match delegated_owner {
        Some(owner) => {
            crate::external::codec::valid_delegated_provider_id(&owner.provider)?;
            owner.provider.as_str()
        }
        None => request_plugin_id,
    };
    if identity::is_local_provider(effective_provider) {
        let (local_target, observation) = resolve_local_target_metadata_with_observation(
            management,
            workspace_id,
            effective_provider,
            source,
            Some(file),
        )
        .await?;
        let mut metadata = PublicationMetadata::from_local_target(
            &local_target,
            &source.name,
            file,
            local_collection,
        )
        .map_err(super::super::subscriptions::catalog_error)?;
        if let Some(obs) = observation {
            let verified_companion = local_target.companion == Some(LocalCompanionRole::Metadata)
                && obs.sidecar_blake3.as_deref() == Some(file.hash.as_str());
            let obs_ext = obs.to_work_ext(verified_companion)?;
            metadata = metadata
                .with_work_ext(obs_ext)
                .map_err(super::super::subscriptions::catalog_error)?;
        }
        return Ok((effective_provider, metadata));
    }
    resolve_target_publication(
        request_plugin_id,
        delegated_owner,
        source,
        file,
        local_collection,
    )
}

pub(crate) fn resolve_target_publication<'a>(
    request_plugin_id: &'a str,
    delegated_owner: Option<&'a DelegatedPublicationOwner>,
    source: &SourceTarget,
    file: &ItemFile,
    local_collection: Option<&str>,
) -> Result<(&'a str, PublicationMetadata)> {
    let effective_provider = match delegated_owner {
        Some(owner) => {
            crate::external::codec::valid_delegated_provider_id(&owner.provider)?;
            owner.provider.as_str()
        }
        None => request_plugin_id,
    };
    if identity::is_local_provider(effective_provider) {
        // Local import targets strictly require persisted LocalTargetMetadata (`local-member:<uuid>`).
        let metadata = PublicationMetadata::from_target(
            effective_provider,
            &source.id,
            &source.name,
            file,
            local_collection,
            &source.public_metadata,
        )
        .map_err(super::super::subscriptions::catalog_error)?;
        return Ok((effective_provider, metadata));
    }
    if source.public_metadata.is_empty() {
        if let Some(owner) = delegated_owner
            && let Some(work_key) = owner.source_key.as_deref()
        {
            let metadata = synthesize_delegated_metadata(owner, work_key, source, file)?;
            return Ok((effective_provider, metadata));
        }
        let target_id = delegated_owner
            .and_then(|owner| owner.media_key.as_deref())
            .unwrap_or(&source.id);
        let metadata = PublicationMetadata::from_target(
            effective_provider,
            target_id,
            &source.name,
            file,
            local_collection,
            &[],
        )
        .map_err(super::super::subscriptions::catalog_error)?;
        return Ok((effective_provider, metadata));
    }
    let metadata = PublicationMetadata::from_target(
        effective_provider,
        &source.id,
        &source.name,
        file,
        local_collection,
        &source.public_metadata,
    )
    .map_err(super::super::subscriptions::catalog_error)?;
    if !metadata.has_media() {
        return Err(Error::Invalid(
            "media publication requires media metadata envelope",
        ));
    }
    validate_public_metadata_namespaces(
        &source.public_metadata,
        &metadata,
        effective_provider,
        delegated_owner,
    )?;
    Ok((effective_provider, metadata))
}

/// Resolve and validate the canonical logical owner `(source_provider, work_key, member_key, variant_key)`
/// BEFORE bytes are staged or committed to Weft's publication ledger.
/// Returns `Ok(None)` for valid zero-media work targets (which have no File ownership slot).
pub(crate) fn resolve_target_owner(
    request_plugin_id: &str,
    delegated_owner: Option<&DelegatedPublicationOwner>,
    source: &SourceTarget,
) -> Result<Option<LogicalFileOwner>> {
    let effective_provider = match delegated_owner {
        Some(owner) => {
            crate::external::codec::valid_delegated_provider_id(&owner.provider)?;
            owner.provider.as_str()
        }
        None => request_plugin_id,
    };
    if identity::is_local_provider(effective_provider) {
        let local_target = LocalTargetMetadata::parse(&source.public_metadata)
            .map_err(super::super::subscriptions::catalog_error)?;
        let (work_key, member_key, variant_key) =
            local_target_owner_keys(effective_provider, &local_target)?;
        return Ok(Some(LogicalFileOwner {
            source_provider: effective_provider.to_owned(),
            work_key,
            member_key,
            variant_key,
        }));
    }
    if !source.public_metadata.is_empty() {
        let public = PublicationMetadata::parse(&source.public_metadata)
            .map_err(super::super::subscriptions::catalog_error)?;
        let scope = validate_public_metadata_namespaces(
            &source.public_metadata,
            &public,
            effective_provider,
            delegated_owner,
        )?;
        if !public.has_media() {
            return Ok(None);
        }
        let work_key = public
            .work_external_id_scoped(effective_provider, &scope)
            .and_then(|id| id.key())
            .map_err(super::super::subscriptions::catalog_error)?;
        let member_key = public
            .member_external_id_scoped(effective_provider, &scope)
            .and_then(|id| id.key())
            .map_err(super::super::subscriptions::catalog_error)?;
        let variant_key = public.variant_key().to_owned();
        return Ok(Some(LogicalFileOwner {
            source_provider: effective_provider.to_owned(),
            work_key,
            member_key,
            variant_key,
        }));
    }
    let placeholder = ItemFile {
        hash: String::new(),
        size: source.size.unwrap_or(0),
        media_type: String::new(),
    };
    let (effective_provider, public) = resolve_target_publication(
        request_plugin_id,
        delegated_owner,
        source,
        &placeholder,
        None,
    )?;
    let scope = public
        .effective_account_scope(effective_provider, &AccountScope::Shared)
        .map_err(super::super::subscriptions::catalog_error)?;
    let work_key = public
        .work_external_id_scoped(effective_provider, &scope)
        .and_then(|id| id.key())
        .map_err(super::super::subscriptions::catalog_error)?;
    let member_key = public
        .member_external_id_scoped(effective_provider, &scope)
        .and_then(|id| id.key())
        .map_err(super::super::subscriptions::catalog_error)?;
    let variant_key = public.variant_key().to_owned();
    Ok(Some(LogicalFileOwner {
        source_provider: effective_provider.to_owned(),
        work_key,
        member_key,
        variant_key,
    }))
}

const LOCAL_IMPORT_PREFIX: &str = "local:v1:";
const MAX_LOCAL_IMPORT_RELATIVE_BYTES: usize = 4096;

fn parse_local_import_root_scope(root_id: &str) -> Result<Option<String>> {
    let Some(rest) = root_id.strip_prefix(LOCAL_IMPORT_PREFIX) else {
        return Ok(None);
    };
    let Some((scope, _)) = rest.split_once(':') else {
        return Err(Error::Invalid("invalid local-import root target id"));
    };
    if scope.is_empty() || scope.len() > 256 || !scope.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::Invalid("invalid local-import root scope"));
    }
    Ok(Some(scope.to_owned()))
}

fn hex_nibble(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(Error::Invalid("invalid local-import relative path hex")),
    }
}

fn decode_hex_bounded(hex: &str, max_bytes: usize) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) || hex.len() / 2 > max_bytes {
        return Err(Error::Invalid(
            "invalid local-import relative path encoding",
        ));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for &[hi_byte, lo_byte] in hex.as_bytes().as_chunks::<2>().0 {
        let hi = hex_nibble(hi_byte)?;
        let lo = hex_nibble(lo_byte)?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn resolve_local_import_location(
    source: &SourceTarget,
    expected_root_scope: Option<&str>,
    root_directory_name: Option<&str>,
) -> Result<Option<(Option<String>, String)>> {
    let Some(rest) = source.id.strip_prefix(LOCAL_IMPORT_PREFIX) else {
        if expected_root_scope.is_some() {
            return Err(Error::Invalid(
                "local-import target id missing expected prefix",
            ));
        }
        return Ok(None);
    };
    let Some((scope, encoded_rel)) = rest.split_once(':') else {
        return Err(Error::Invalid("invalid local-import target id"));
    };
    if scope.is_empty() || scope.len() > 256 || !scope.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::Invalid("invalid local-import root scope"));
    }
    if let Some(expected) = expected_root_scope
        && scope != expected
    {
        return Err(Error::Invalid(
            "local-import target root scope does not match job root",
        ));
    }
    let rel = if encoded_rel.is_empty() {
        source.name.clone()
    } else {
        let decoded = decode_hex_bounded(encoded_rel, MAX_LOCAL_IMPORT_RELATIVE_BYTES)?;
        String::from_utf8(decoded)
            .map_err(|_| Error::Invalid("non-UTF-8 local-import relative path"))?
    };
    if rel.is_empty()
        || rel.starts_with('/')
        || rel.ends_with('/')
        || rel.contains(['\\', '\0'])
        || rel
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::Invalid("invalid local-import relative path"));
    }
    let rel = match root_directory_name.map(str::trim).filter(|n| !n.is_empty()) {
        Some(dir) => {
            if dir.contains(['/', '\\', '\0']) || dir == "." || dir == ".." {
                return Err(Error::Invalid("invalid local-import root directory name"));
            }
            format!("{dir}/{rel}")
        }
        None => rel,
    };
    Ok(Some((Some(scope.to_owned()), rel)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::{PublicationFile, TrashMember, TrashMemberRequest, TrashOrigin},
        recently_deleted::{SUBSCRIBED_MEMBER_EXCLUSION, TrashScope},
    };
    use std::sync::Arc;
    use trove_core::library::{
        ItemContentKind, ItemMutation, ItemQuery, ItemQueryScope,
        catalog::{
            ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, HAS_BODY_RELATION, LOCATED_AT_RELATION,
            SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION, WORK_BODY_TYPE, WORK_TYPE,
            facts::{
                IS_PREFERRED, SOURCE_DIR_COMPONENTS, SOURCE_PARENT_DIR, SOURCE_PROVIDER,
                SOURCE_REL_PATH, SOURCE_ROOT_ID, SUMMARY_PROPERTY, VARIANT_KEY,
            },
        },
        views::{DirectoryKey, presets::DATE_TYPE_VIEW},
    };
    use weft_core::{
        files::FileStore, items::ItemBodyKey, managed_files::ManagedFiles, service::Owner,
    };
    use weft_ingest::jobs::{
        DiscoveryPage, IncrementalDiscovery, JobError, JobKey, publish_job_target,
    };
    use weft_storage::items::ItemSpaceKey;

    fn id() -> String {
        uuid::Uuid::now_v7().to_string()
    }

    struct PublishHarness<'a> {
        root: &'a std::path::Path,
        platform: &'a Arc<weft_storage::Store>,
        files: &'a ManagedFiles,
        jobs: &'a JobStore,
        space: &'a ItemSpaceKey,
    }

    impl PublishHarness<'_> {
        async fn publish(
            &self,
            plugin_id: &str,
            target_id: &str,
            name: &str,
            bytes: &[u8],
            public_metadata: Vec<u8>,
        ) -> (SubmitJob, String) {
            let path = self.root.join(format!("{}-{name}", id()));
            std::fs::write(&path, bytes).unwrap();
            let manifest = self.files.import_file(&path).await.unwrap();
            let file = ItemFile {
                hash: manifest.hash,
                size: manifest.size,
                media_type: "video/mp4".into(),
            };
            let request = SubmitJob {
                key: JobKey {
                    namespace: "trove".into(),
                    command_id: id(),
                },
                publication_scope: format!("scope-{}", id()),
                target_node: self.platform.identity().await.unwrap(),
                plugin_id: plugin_id.into(),
                artifact: "v1".into(),
                space: self.space.clone(),
                parent_item_id: None,
                source: target_id.into(),
                incremental: None,
                expected_root: None,
                name: name.into(),
                max_file_bytes: 1024 * 1024,
            };
            self.jobs.submit(request.clone()).await.unwrap();
            let claim = self
                .jobs
                .claim(&request.key, &request.target_node, "test-worker", 60_000)
                .await
                .unwrap();
            let target = self
                .jobs
                .record_root(
                    &claim,
                    SourceTarget {
                        id: target_id.into(),
                        name: name.into(),
                        version: "v1".into(),
                        size: Some(file.size),
                        directory: false,
                        public_metadata,
                    },
                )
                .await
                .unwrap();
            let stage = format!("{}.part", id());
            self.jobs
                .pin_publication(&claim, &target.key)
                .await
                .unwrap();
            self.jobs
                .start_staging(&claim, &target.key, &stage)
                .await
                .unwrap();
            self.jobs
                .progress(&claim, &target.key, &stage, file.size)
                .await
                .unwrap();
            self.jobs
                .prepare(&claim, &target.key, Some(file.clone()))
                .await
                .unwrap();
            self.jobs
                .sealed(&claim, &target.key, &file.hash, file.size)
                .await
                .unwrap();
            let receipt = publish_job_target(self.platform, &claim, &target.key)
                .await
                .unwrap();
            self.jobs.complete(&claim).await.unwrap();
            (request, receipt.object.item_id)
        }
    }

    #[tokio::test]
    async fn delegated_owner_attributes_catalog_supports_multi_variant_and_blocks_spoofing() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("pub.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), "delegation-ws");
        let space = library.space();
        library.catalog().initialize().await.unwrap();

        let alpha_view: ProviderViewSpec = serde_json::from_value(serde_json::json!({
            "id": "alpha",
            "short_code": "al",
            "layout": "creator_flat"
        }))
        .unwrap();
        let delegated = DelegatedPublicationOwner {
            provider: "trove.alpha".into(),
            source_key: Some("alpha:post:42".into()),
            media_key: Some("share:abc123def456".into()),
        };

        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &space,
        };

        // 1. Relay publishes with empty public_metadata -> host attributes Work/Artifact
        //    to verified delegated owner ("trove.alpha" / view "alpha"), NOT "trove.relay".
        let (job1, file1) = harness
            .publish(
                "trove.relay",
                "file:task-1",
                "clip.mp4",
                b"original-video-bytes",
                Vec::new(),
            )
            .await;
        Publications::with_delegated_owner(
            &store,
            &platform,
            Some(alpha_view.clone()),
            Some(delegated.clone()),
        )
        .drain(&library, &jobs, &job1)
        .await
        .unwrap();

        let works = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "alpha:post:42".into(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(works.entries.len(), 1);
        let work = library
            .catalog()
            .get(works.entries[0].item.id.clone())
            .await
            .unwrap();
        assert_eq!(work.properties[SOURCE_PROVIDER], "alpha");
        assert_eq!(work.properties["trove:publication_provider"], "trove.alpha");

        let artifacts = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work.summary.id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(artifacts.entries.len(), 1);
        let artifact_id = artifacts.entries[0].item.id.clone();
        let artifact = library.catalog().get(artifact_id.clone()).await.unwrap();
        assert!(artifact.summary.types.iter().any(|t| t == ARTIFACT_TYPE));
        assert_eq!(artifact.properties[SOURCE_PROVIDER], "alpha");

        // 2. Relay publishes a second variant ("4k", is_preferred = true) with rich
        //    metadata matching the verified delegated owner -> same Artifact gains
        //    a second representation with a distinct isolated File item.
        let variant_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "alpha:post:42" },
                "title": "Alpha Video"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" },
                "name": "clip-4k.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "variant_key": "4k",
                "is_preferred": true
            }
        }))
        .unwrap();
        let (job2, file2) = harness
            .publish(
                "trove.relay",
                "file:task-2",
                "clip-4k.mp4",
                b"4k-video-bytes-distinct",
                variant_meta,
            )
            .await;
        assert_ne!(file1, file2);
        Publications::with_delegated_owner(
            &store,
            &platform,
            Some(alpha_view.clone()),
            Some(delegated.clone()),
        )
        .drain(&library, &jobs, &job2)
        .await
        .unwrap();

        let reps = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(reps.entries.len(), 2);
        assert!(reps.entries.iter().any(|entry| {
            entry.item.id == file1
                && entry.edge.as_ref().unwrap().properties[VARIANT_KEY] == "original"
                && entry.edge.as_ref().unwrap().properties[IS_PREFERRED] == false
        }));
        assert!(reps.entries.iter().any(|entry| {
            entry.item.id == file2
                && entry.edge.as_ref().unwrap().properties[VARIANT_KEY] == "4k"
                && entry.edge.as_ref().unwrap().properties[IS_PREFERRED] == true
        }));

        // 3. Anti-spoofing: delegated relay metadata claiming wrong namespace, wrong
        //    work source_key, or wrong media_key within the same Work (cross-artifact
        //    hijacking) must fail as InvalidEnvelope without creating records.
        for bad_meta in [
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.victim", "value": "alpha:post:42" }, "title": "Spoof" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" }, "name": "s.mp4", "kind": "video" }
            }),
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:999" }, "title": "Wrong Work" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" }, "name": "s.mp4", "kind": "video" }
            }),
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:42" }, "title": "Same Work Hijack" },
                "media": {
                    "external_id": { "namespace": "trove.alpha", "value": "share:different-artifact" },
                    "name": "hijack.mp4",
                    "kind": "video",
                    "is_preferred": true
                }
            }),
        ] {
            let (bad_job, _) = harness
                .publish(
                    "trove.relay",
                    "file:spoof",
                    "s.mp4",
                    b"spoof-bytes",
                    serde_json::to_vec(&bad_meta).unwrap(),
                )
                .await;
            assert!(matches!(
                Publications::with_delegated_owner(
                    &store,
                    &platform,
                    Some(alpha_view.clone()),
                    Some(delegated.clone()),
                )
                .drain(&library, &jobs, &bad_job)
                .await,
                Err(ProjectionFailure::InvalidEnvelope(_))
            ));
        }
        // Confirm the cross-artifact hijack attempt created no second Artifact on Work 42.
        let post_hijack_artifacts = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work.summary.id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(post_hijack_artifacts.entries.len(), 1);
        assert_eq!(post_hijack_artifacts.entries[0].item.id, artifact_id);

        // 4. Anti-spoofing: non-delegated plugin claiming another `trove.*` namespace
        //    or reserved `trove:*` namespace is rejected.
        for bad_ns in ["trove.victim", "trove:concept"] {
            let rogue_meta = serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": bad_ns, "value": "post:1" }, "title": "Rogue" },
                "media": { "external_id": { "namespace": "trove.rogue", "value": "m:1" }, "name": "r.mp4", "kind": "video" }
            }))
            .unwrap();
            let (rogue_job, _) = harness
                .publish(
                    "trove.rogue",
                    "file:rogue",
                    "r.mp4",
                    b"rogue-bytes",
                    rogue_meta,
                )
                .await;
            assert!(matches!(
                Publications::new(&store, &platform, None)
                    .drain(&library, &jobs, &rogue_job)
                    .await,
                Err(ProjectionFailure::InvalidEnvelope(_))
            ));
        }

        // 5. Write-ownership isolation: two unrelated works with identical bytes get
        //    separate File items (CAS dedup underneath), while reusing one File item
        //    for an unrelated catalog member is rejected.
        let identical = b"identical-cas-dedup-bytes";
        let meta_w1 = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:101" }, "title": "W1" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "m:101" }, "name": "w1.mp4", "kind": "video" }
        }))
        .unwrap();
        let meta_w2 = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:102" }, "title": "W2" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "m:102" }, "name": "w2.mp4", "kind": "video" }
        }))
        .unwrap();
        let (job_w1, file_w1) = harness
            .publish("trove.alpha", "t101", "w1.mp4", identical, meta_w1.clone())
            .await;
        let (job_w2, file_w2) = harness
            .publish("trove.alpha", "t102", "w2.mp4", identical, meta_w2.clone())
            .await;
        assert_ne!(file_w1, file_w2);
        Publications::new(&store, &platform, Some(alpha_view.clone()))
            .drain(&library, &jobs, &job_w1)
            .await
            .unwrap();
        Publications::new(&store, &platform, Some(alpha_view))
            .drain(&library, &jobs, &job_w2)
            .await
            .unwrap();

        let parsed_w1 = PublicationMetadata::parse(&meta_w1).unwrap();
        let owner_w1 = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_w1.work_external_id().key().unwrap(),
            member_key: parsed_w1
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        let parsed_w2 = PublicationMetadata::parse(&meta_w2).unwrap();
        let owner_w2 = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_w2.work_external_id().key().unwrap(),
            member_key: parsed_w2
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        assert!(
            store
                .reserve_file_ownership(&space, None, &file_w1, &owner_w1)
                .await
                .is_ok()
        );
        assert!(matches!(
            store
                .reserve_file_ownership(&space, None, &file_w1, &owner_w2)
                .await,
            Err(Error::Conflict)
        ));

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pre_set_file_ownership_guard_blocks_cross_member_byte_overwrite_and_concurrent_unbound_race()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("ownership.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), "ownership-ws");
        let space = library.space();
        library.catalog().initialize().await.unwrap();

        let shared_scope = format!("shared-scope-{}", id());
        let meta_a = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "post:a" }, "title": "Work A" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "media:a" }, "name": "a.mp4", "kind": "video" }
        }))
        .unwrap();
        let meta_b = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "post:b" }, "title": "Work B" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "media:b" }, "name": "b.mp4", "kind": "video" }
        }))
        .unwrap();

        // 1. Publish Member A into `(shared_scope, target_id = "slot-1")` via incremental job.
        let path_a = dir.path().join("a.mp4");
        std::fs::write(&path_a, b"member-a-original-bytes").unwrap();
        let man_a = files.import_file(&path_a).await.unwrap();
        let file_a = ItemFile {
            hash: man_a.hash.clone(),
            size: man_a.size,
            media_type: "video/mp4".into(),
        };
        let req_a = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: shared_scope.clone(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "sub-root".into(),
            incremental: Some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: "sub".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(req_a.clone()).await.unwrap();
        let claim_a = jobs
            .claim(&req_a.key, &req_a.target_node, "w", 60_000)
            .await
            .unwrap()
            .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
        let root_a = jobs
            .record_root(
                &claim_a,
                SourceTarget {
                    id: "sub-root".into(),
                    name: "sub".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim_a, &root_a.key).await.unwrap();
        jobs.prepare(&claim_a, &root_a.key, None).await.unwrap();
        publish_job_target(&platform, &claim_a, &root_a.key)
            .await
            .unwrap();
        let target_a = &jobs
            .record_page(
                &claim_a,
                &root_a.key,
                &[],
                DiscoveryPage {
                    targets: &[SourceTarget {
                        id: "slot-1".into(),
                        name: "a.mp4".into(),
                        version: "v1".into(),
                        size: Some(file_a.size),
                        directory: false,
                        public_metadata: meta_a.clone(),
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap()[0];
        let stage_a = format!("{}.part", id());
        jobs.pin_publication(&claim_a, &target_a.key).await.unwrap();
        jobs.start_staging(&claim_a, &target_a.key, &stage_a)
            .await
            .unwrap();
        jobs.progress(&claim_a, &target_a.key, &stage_a, file_a.size)
            .await
            .unwrap();
        jobs.prepare(&claim_a, &target_a.key, Some(file_a.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim_a, &target_a.key, &file_a.hash, file_a.size)
            .await
            .unwrap();
        let receipt_a = publish_job_target(&platform, &claim_a, &target_a.key)
            .await
            .unwrap();
        jobs.complete(&claim_a).await.unwrap();
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_a)
            .await
            .unwrap();

        // 2. A second job reusing `(shared_scope, target_id = "slot-1")` with different bytes
        //    for Member B MUST fail closed BEFORE `SetFile` replaces Member A's File bytes.
        let path_b = dir.path().join("b.mp4");
        std::fs::write(&path_b, b"member-b-hijack-replacement-bytes").unwrap();
        let man_b = files.import_file(&path_b).await.unwrap();
        let file_b = ItemFile {
            hash: man_b.hash.clone(),
            size: man_b.size,
            media_type: "video/mp4".into(),
        };
        let hijack_source = SourceTarget {
            id: "slot-1".into(),
            // Keep the exact same filename so `weft-ingest`'s placement baseline matches;
            // ONLY our pre-`SetFile` ownership guard can prevent cross-member byte replacement.
            name: "a.mp4".into(),
            version: "v2".into(),
            size: Some(file_b.size),
            directory: false,
            public_metadata: meta_b.clone(),
        };
        let req_b = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: shared_scope.clone(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "sub-root".into(),
            incremental: Some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: "sub".into(),
            max_file_bytes: 1024 * 1024,
        };
        // Pre-ingest `reserve_publication_owner` gate (used by external/expected_root paths) fails closed.
        assert!(matches!(
            store
                .reserve_publication_owner(&jobs, &req_b, None, &hijack_source)
                .await,
            Err(Error::Conflict)
        ));
        // Incremental `SUBSCRIBED_MEMBER_EXCLUSION` gate inside `publish_job_target` ALSO fails
        // closed with `JobError::Conflict` before `SetFile` executes.
        jobs.submit(req_b.clone()).await.unwrap();
        let claim_b = jobs
            .claim(&req_b.key, &req_b.target_node, "w", 60_000)
            .await
            .unwrap()
            .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
        let root_b = jobs
            .record_root(
                &claim_b,
                SourceTarget {
                    id: "sub-root".into(),
                    name: "sub".into(),
                    version: "v2".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim_b, &root_b.key).await.unwrap();
        jobs.prepare(&claim_b, &root_b.key, None).await.unwrap();
        publish_job_target(&platform, &claim_b, &root_b.key)
            .await
            .unwrap();
        let target_b = &jobs
            .record_page(
                &claim_b,
                &root_b.key,
                &[],
                DiscoveryPage {
                    targets: &[hijack_source],
                    ..Default::default()
                },
            )
            .await
            .unwrap()[0];
        let stage_b = format!("{}.part", id());
        jobs.pin_publication(&claim_b, &target_b.key).await.unwrap();
        jobs.start_staging(&claim_b, &target_b.key, &stage_b)
            .await
            .unwrap();
        jobs.progress(&claim_b, &target_b.key, &stage_b, file_b.size)
            .await
            .unwrap();
        jobs.prepare(&claim_b, &target_b.key, Some(file_b.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim_b, &target_b.key, &file_b.hash, file_b.size)
            .await
            .unwrap();
        assert!(matches!(
            publish_job_target(&platform, &claim_b, &target_b.key).await,
            Err(JobError::Conflict)
        ));
        // Member A's File item MUST still hold Member A's original bytes untouched.
        let file_a_after = library.get(receipt_a.object.item_id.clone()).await.unwrap();
        assert_eq!(file_a_after.summary.file.as_ref(), Some(&file_a));

        // 3. Concurrent reservation race on an unbound File item: strictly ONE logical owner wins.
        let unbound_id = library
            .apply(
                id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "u".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "unbound.mp4".into(),
                    properties: Default::default(),
                    file: Some(file_b),
                }],
            )
            .await
            .unwrap()
            .created_items["u"]
            .clone();
        let parsed_a = PublicationMetadata::parse(&meta_a).unwrap();
        let parsed_b = PublicationMetadata::parse(&meta_b).unwrap();
        let owner_a = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_a.work_external_id().key().unwrap(),
            member_key: parsed_a
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        let owner_b = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_b.work_external_id().key().unwrap(),
            member_key: parsed_b
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        let (r1, r2) = tokio::join!(
            store.reserve_file_ownership(&space, None, &unbound_id, &owner_a),
            store.reserve_file_ownership(&space, None, &unbound_id, &owner_b),
        );
        assert_eq!(
            [r1.is_ok(), r2.is_ok()]
                .into_iter()
                .filter(|ok| *ok)
                .count(),
            1
        );
        assert_eq!(
            [
                matches!(r1, Err(Error::Conflict)),
                matches!(r2, Err(Error::Conflict))
            ]
            .into_iter()
            .filter(|c| *c)
            .count(),
            1
        );

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn secondary_variant_deletion_suppresses_only_deleted_variant_while_original_continues_updating()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("variant-suppression.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "variant-suppression-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let scope = TrashScope::library_owner(workspace).unwrap();
        library.catalog().initialize().await.unwrap();

        let sub_scope = format!("sub-scope-{}", id());
        let meta_variant = |title: &str, variant: &str, name: &str| {
            serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "post:mv1" }, "title": title },
                "media": {
                    "external_id": { "namespace": "trove.alpha", "value": "media:mv1" },
                    "name": name,
                    "kind": "video",
                    "mime": "video/mp4",
                    "variant_key": variant,
                    "is_preferred": variant == "original"
                }
            }))
            .unwrap()
        };

        let import = |name: &str, bytes: &[u8]| {
            let p = dir.path().join(format!("{}-{name}", id()));
            std::fs::write(&p, bytes).unwrap();
            p
        };

        // Helper to publish one incremental target under `sub_scope` with `SUBSCRIBED_MEMBER_EXCLUSION`.
        let publish_sub =
            |target_id: &str, version: &str, name: &str, bytes: &[u8], meta: Vec<u8>| {
                let p = import(name, bytes);
                let sub_scope = sub_scope.clone();
                let space = space.clone();
                let target_id = target_id.to_owned();
                let version = version.to_owned();
                let name = name.to_owned();
                let platform = platform.clone();
                let files = &files;
                let jobs = &jobs;
                async move {
                    let man = files.import_file(&p).await.unwrap();
                    let f = ItemFile {
                        hash: man.hash,
                        size: man.size,
                        media_type: "video/mp4".into(),
                    };
                    let req = SubmitJob {
                        key: JobKey {
                            namespace: "trove".into(),
                            command_id: id(),
                        },
                        publication_scope: sub_scope,
                        target_node: platform.identity().await.unwrap(),
                        plugin_id: "trove.alpha".into(),
                        artifact: "v1".into(),
                        space,
                        parent_item_id: None,
                        source: "root".into(),
                        incremental: Some(IncrementalDiscovery::Initial),
                        expected_root: None,
                        name: "sub".into(),
                        max_file_bytes: 1024 * 1024,
                    };
                    jobs.submit(req.clone()).await.unwrap();
                    let claim = jobs
                        .claim(&req.key, &req.target_node, "w", 60_000)
                        .await
                        .unwrap()
                        .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
                    let root = jobs
                        .record_root(
                            &claim,
                            SourceTarget {
                                id: "root".into(),
                                name: "sub".into(),
                                version: version.clone(),
                                size: None,
                                directory: true,
                                public_metadata: Vec::new(),
                            },
                        )
                        .await
                        .unwrap();
                    jobs.pin_publication(&claim, &root.key).await.unwrap();
                    jobs.prepare(&claim, &root.key, None).await.unwrap();
                    publish_job_target(&platform, &claim, &root.key)
                        .await
                        .unwrap();
                    let target = &jobs
                        .record_page(
                            &claim,
                            &root.key,
                            &[],
                            DiscoveryPage {
                                targets: &[SourceTarget {
                                    id: target_id,
                                    name: name.clone(),
                                    version,
                                    size: Some(f.size),
                                    directory: false,
                                    public_metadata: meta,
                                }],
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap()[0];
                    if jobs.exclude_if_needed(&claim, target).await.unwrap() {
                        jobs.complete(&claim).await.unwrap();
                        return (req, f, None);
                    }
                    let stage = format!("{}.part", id());
                    jobs.pin_publication(&claim, &target.key).await.unwrap();
                    jobs.start_staging(&claim, &target.key, &stage)
                        .await
                        .unwrap();
                    jobs.progress(&claim, &target.key, &stage, f.size)
                        .await
                        .unwrap();
                    jobs.prepare(&claim, &target.key, Some(f.clone()))
                        .await
                        .unwrap();
                    jobs.sealed(&claim, &target.key, &f.hash, f.size)
                        .await
                        .unwrap();
                    let receipt = publish_job_target(&platform, &claim, &target.key)
                        .await
                        .unwrap();
                    jobs.complete(&claim).await.unwrap();
                    (req, f, Some(receipt.object.item_id))
                }
            };

        // 1. Publish both "original" and "1080p" onto the same Artifact.
        let (req_orig, file_orig, orig_id) = publish_sub(
            "t-orig",
            "v1",
            "clip.mp4",
            b"orig-v1-bytes",
            meta_variant("Clip V1", "original", "clip.mp4"),
        )
        .await;
        let orig_id = orig_id.unwrap();
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_orig)
            .await
            .unwrap();
        let (req_1080, file_1080, id_1080) = publish_sub(
            "t-1080",
            "v1",
            "clip-1080p.mp4",
            b"1080p-v1-bytes",
            meta_variant("Clip V1", "1080p", "clip-1080p.mp4"),
        )
        .await;
        let id_1080 = id_1080.unwrap();
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_1080)
            .await
            .unwrap();

        let work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "post:mv1".into(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let art_id = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let reps = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: art_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap()
            .entries;
        assert_eq!(reps.len(), 2);
        let binding_1080 = reps
            .iter()
            .find(|e| e.item.id == id_1080)
            .unwrap()
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();
        let binding_orig = reps
            .iter()
            .find(|e| e.item.id == orig_id)
            .unwrap()
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();

        // 2. Delete ONLY the secondary "1080p" representation (non-last binding).
        let now = 1_796_227_200_000_i64;
        let trash_1080 = store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work_id.clone(),
                        artifact_id: art_id.clone(),
                        binding_id: binding_1080,
                        file_id: id_1080,
                        file: Some(PublicationFile {
                            hash: file_1080.hash.clone(),
                            size: file_1080.size,
                            media_type: file_1080.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "clip-1080p.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(now),
            )
            .await
            .unwrap();
        assert!(library.get(art_id.clone()).await.unwrap().summary.alive);

        // 3. Secondary "1080p" IS suppressed by SUBSCRIBED_MEMBER_EXCLUSION.
        let (_, _, skipped_1080) = publish_sub(
            "t-1080",
            "v2",
            "clip-1080p.mp4",
            b"1080p-v2-bytes",
            meta_variant("Clip V2", "1080p", "clip-1080p.mp4"),
        )
        .await;
        assert!(skipped_1080.is_none());

        // 4. Original variant CONTINUES updating cleanly (both while 1080p is RECOVERABLE and after EXPIRED).
        let (req_orig_v2, file_orig_v2, orig_v2_id) = publish_sub(
            "t-orig",
            "v2",
            "clip.mp4",
            b"orig-v2-updated-bytes",
            meta_variant("Clip V2 Updated", "original", "clip.mp4"),
        )
        .await;
        assert_eq!(orig_v2_id.as_deref(), Some(orig_id.as_str()));
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_orig_v2)
            .await
            .unwrap();
        assert_eq!(
            library.get(work_id.clone()).await.unwrap().summary.title,
            "Clip V2 Updated"
        );
        assert_eq!(
            library
                .get(orig_id.clone())
                .await
                .unwrap()
                .summary
                .file
                .as_ref(),
            Some(&file_orig_v2)
        );

        // Expire the deleted 1080p entry; original MUST still update while 1080p remains suppressed.
        let past_expiry = trash_1080.expires_at_ms + 1;
        store
            .expire_recently_deleted_at_for_test(past_expiry)
            .await
            .unwrap();
        let (_, _, still_skipped_1080) = publish_sub(
            "t-1080",
            "v3",
            "clip-1080p.mp4",
            b"1080p-v3-bytes",
            meta_variant("Clip V3", "1080p", "clip-1080p.mp4"),
        )
        .await;
        assert!(still_skipped_1080.is_none());
        let (req_orig_v3, file_orig_v3, orig_v3_id) = publish_sub(
            "t-orig",
            "v3",
            "clip.mp4",
            b"orig-v3-after-expiry-bytes",
            meta_variant("Clip V3 After Expiry", "original", "clip.mp4"),
        )
        .await;
        assert_eq!(orig_v3_id.as_deref(), Some(orig_id.as_str()));
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_orig_v3)
            .await
            .unwrap();
        assert_eq!(
            library.get(work_id.clone()).await.unwrap().summary.title,
            "Clip V3 After Expiry"
        );
        assert_ne!(file_orig.hash, file_orig_v3.hash);

        // 5. Deleting the LAST remaining binding ("original") engages whole-member wildcard suppression,
        //    suppressing "original", "1080p", AND any new variant ("4k").
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work_id.clone(),
                        artifact_id: art_id.clone(),
                        binding_id: binding_orig,
                        file_id: orig_id,
                        file: Some(PublicationFile {
                            hash: file_orig_v3.hash.clone(),
                            size: file_orig_v3.size,
                            media_type: file_orig_v3.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "clip.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(past_expiry + 10),
            )
            .await
            .unwrap();
        assert!(!library.get(art_id).await.unwrap().summary.alive);
        let (_, _, skipped_4k) = publish_sub(
            "t-4k",
            "v1",
            "clip-4k.mp4",
            b"4k-blocked-bytes",
            meta_variant("Clip V4", "4k", "clip-4k.mp4"),
        )
        .await;
        assert!(skipped_4k.is_none());

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    fn encode_hex(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{byte:02x}");
        }
        out
    }

    #[tokio::test]
    async fn local_import_nested_directory_attaches_verified_source_location_without_host_path() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("local-source-location.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), "local-source-loc-ws");
        let space = library.space();
        library.catalog().initialize().await.unwrap();

        let root_dir = dir.path().join("secret-host-folder");
        std::fs::create_dir_all(root_dir.join("sub")).unwrap();
        let host_clip_path = root_dir.join("sub/clip.mp4");
        std::fs::write(&host_clip_path, b"nested-local-video-bytes").unwrap();
        let manifest = files.import_file(&host_clip_path).await.unwrap();
        let item_file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        };

        let root_scope = blake3::hash(b"verified-root-scope-v1").to_hex().to_string();
        let root_target_id = format!("local:v1:{root_scope}:");
        let nested_target_id = format!("local:v1:{root_scope}:{}", encode_hex(b"sub/clip.mp4"));

        let local_target_bytes =
            trove_core::library::catalog::projection::LocalTargetMetadata::new(
                trove_core::library::catalog::identity::LocalMemberIdentity::new_v7(
                    trove_core::library::catalog::identity::LocalPromotionEvidence {
                        original_name: Some("clip.mp4".into()),
                        ..Default::default()
                    },
                )
                .unwrap(),
            )
            .unwrap()
            .to_bytes()
            .unwrap();

        let submit_local = |root_id: String, child_id: String, child_name: &str| {
            let platform = platform.clone();
            let jobs = &jobs;
            let space = space.clone();
            let item_file = item_file.clone();
            let child_name = child_name.to_owned();
            let local_target_bytes = local_target_bytes.clone();
            async move {
                let req = SubmitJob {
                    key: JobKey {
                        namespace: "trove".into(),
                        command_id: id(),
                    },
                    publication_scope: format!("local-scope-{}", id()),
                    target_node: platform.identity().await.unwrap(),
                    plugin_id: "weft.local-import".into(),
                    artifact: "v1".into(),
                    space,
                    parent_item_id: None,
                    source: root_id.clone(),
                    incremental: None,
                    expected_root: None,
                    name: "films".into(),
                    max_file_bytes: 1024 * 1024,
                };
                jobs.submit(req.clone()).await.unwrap();
                let claim = jobs
                    .claim(&req.key, &req.target_node, "w", 60_000)
                    .await
                    .unwrap();
                let root = jobs
                    .record_root(
                        &claim,
                        SourceTarget {
                            id: root_id,
                            name: "films".into(),
                            version: "v1".into(),
                            size: None,
                            directory: true,
                            public_metadata: Vec::new(),
                        },
                    )
                    .await
                    .unwrap();
                jobs.pin_publication(&claim, &root.key).await.unwrap();
                jobs.prepare(&claim, &root.key, None).await.unwrap();
                publish_job_target(&platform, &claim, &root.key)
                    .await
                    .unwrap();
                let target = &jobs
                    .record_page(
                        &claim,
                        &root.key,
                        &[],
                        DiscoveryPage {
                            targets: &[SourceTarget {
                                id: child_id,
                                name: child_name,
                                version: "v1".into(),
                                size: Some(item_file.size),
                                directory: false,
                                public_metadata: local_target_bytes,
                            }],
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()[0];
                let stage = format!("{}.part", id());
                jobs.pin_publication(&claim, &target.key).await.unwrap();
                jobs.start_staging(&claim, &target.key, &stage)
                    .await
                    .unwrap();
                jobs.progress(&claim, &target.key, &stage, item_file.size)
                    .await
                    .unwrap();
                jobs.prepare(&claim, &target.key, Some(item_file.clone()))
                    .await
                    .unwrap();
                jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
                    .await
                    .unwrap();
                let receipt = publish_job_target(&platform, &claim, &target.key)
                    .await
                    .unwrap();
                jobs.complete(&claim).await.unwrap();
                (req, receipt.object.item_id)
            }
        };

        // 1. Valid nested local directory import (`sub/clip.mp4`) creates a verified
        //    `trove:source_location` without ever leaking the absolute host directory path.
        let (req, file_id) =
            submit_local(root_target_id.clone(), nested_target_id, "clip.mp4").await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req)
            .await
            .unwrap();

        let artifacts = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: file_id,
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(artifacts.entries.len(), 1);
        let artifact_id = artifacts.entries[0].item.id.clone();

        let locations = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact_id,
                        relation: LOCATED_AT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(locations.entries.len(), 1);
        let location = library
            .get(locations.entries[0].item.id.clone())
            .await
            .unwrap();
        assert!(
            location
                .summary
                .types
                .iter()
                .any(|ty| ty == SOURCE_LOCATION_TYPE)
        );
        assert_eq!(location.properties[SOURCE_ROOT_ID], root_scope);
        assert_eq!(location.properties[SOURCE_REL_PATH], "films/sub/clip.mp4");
        assert_eq!(location.properties[SOURCE_PARENT_DIR], "films/sub");
        assert_eq!(
            location.properties[SOURCE_DIR_COMPONENTS],
            serde_json::json!(["films", "sub"])
        );
        let serialized_props = serde_json::to_string(&location.properties).unwrap();
        assert!(
            !serialized_props.contains(&dir.path().display().to_string()),
            "absolute temp dir path must never appear in source_location properties: {serialized_props}"
        );
        assert!(
            !serialized_props.contains("secret-host-folder"),
            "host folder name must never appear in source_location properties: {serialized_props}"
        );

        // 2. Path traversal, absolute path, and mismatched root scope MUST fail closed.
        let other_scope = blake3::hash(b"other-root-scope").to_hex().to_string();
        for bad_target_id in [
            format!("local:v1:{root_scope}:{}", encode_hex(b"../escape.mp4")),
            format!("local:v1:{root_scope}:{}", encode_hex(b"/tmp/abs.mp4")),
            format!("local:v1:{other_scope}:{}", encode_hex(b"sub/clip.mp4")),
        ] {
            let (bad_req, _) = submit_local(root_target_id.clone(), bad_target_id, "bad.mp4").await;
            assert!(matches!(
                Publications::new(&store, &platform, None)
                    .drain(&library, &jobs, &bad_req)
                    .await,
                Err(ProjectionFailure::InvalidEnvelope(_))
            ));
        }

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn retained_work_subscribed_member_writes_full_long_body_over_2kib() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("retained-work-body.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "retained-work-body-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let scope = TrashScope::library_owner(workspace).unwrap();
        library.catalog().initialize().await.unwrap();

        let sub_scope = format!("sub-body-scope-{}", id());
        let publish_page = |target_id: &str, name: &str, bytes: &[u8], meta: Vec<u8>| {
            let path = dir.path().join(format!("{}-{name}", id()));
            std::fs::write(&path, bytes).unwrap();
            let platform = platform.clone();
            let jobs = &jobs;
            let files = &files;
            let space = space.clone();
            let sub_scope = sub_scope.clone();
            let target_id = target_id.to_owned();
            let name = name.to_owned();
            async move {
                let man = files.import_file(&path).await.unwrap();
                let item_file = ItemFile {
                    hash: man.hash,
                    size: man.size,
                    media_type: "video/mp4".into(),
                };
                let req = SubmitJob {
                    key: JobKey {
                        namespace: "trove".into(),
                        command_id: id(),
                    },
                    publication_scope: sub_scope,
                    target_node: platform.identity().await.unwrap(),
                    plugin_id: "trove.alpha".into(),
                    artifact: "v1".into(),
                    space,
                    parent_item_id: None,
                    source: "root".into(),
                    incremental: Some(IncrementalDiscovery::Initial),
                    expected_root: None,
                    name: "sub".into(),
                    max_file_bytes: 1024 * 1024,
                };
                jobs.submit(req.clone()).await.unwrap();
                let claim = jobs
                    .claim(&req.key, &req.target_node, "w", 60_000)
                    .await
                    .unwrap()
                    .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
                let root = jobs
                    .record_root(
                        &claim,
                        SourceTarget {
                            id: "root".into(),
                            name: "sub".into(),
                            version: "v1".into(),
                            size: None,
                            directory: true,
                            public_metadata: Vec::new(),
                        },
                    )
                    .await
                    .unwrap();
                jobs.pin_publication(&claim, &root.key).await.unwrap();
                jobs.prepare(&claim, &root.key, None).await.unwrap();
                publish_job_target(&platform, &claim, &root.key)
                    .await
                    .unwrap();
                let target = &jobs
                    .record_page(
                        &claim,
                        &root.key,
                        &[],
                        DiscoveryPage {
                            targets: &[SourceTarget {
                                id: target_id,
                                name,
                                version: "v1".into(),
                                size: Some(item_file.size),
                                directory: false,
                                public_metadata: meta,
                            }],
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()[0];
                let stage = format!("{}.part", id());
                jobs.pin_publication(&claim, &target.key).await.unwrap();
                jobs.start_staging(&claim, &target.key, &stage)
                    .await
                    .unwrap();
                jobs.progress(&claim, &target.key, &stage, item_file.size)
                    .await
                    .unwrap();
                jobs.prepare(&claim, &target.key, Some(item_file.clone()))
                    .await
                    .unwrap();
                jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
                    .await
                    .unwrap();
                let receipt = publish_job_target(&platform, &claim, &target.key)
                    .await
                    .unwrap();
                jobs.complete(&claim).await.unwrap();
                (req, item_file, receipt.object.item_id)
            }
        };

        // 1. Seed canonical Work W with Page 1 (short summary), then delete Page 1 into
        //    `recently_deleted` so Work W is hidden and retained.
        let page1_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:long-body" },
                "title": "Long Body Work",
                "summary": "short initial summary"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:page1" },
                "name": "page1.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req1, file1, file1_id) =
            publish_page("page-1", "page1.mp4", b"page1-bytes", page1_meta).await;
        // A completed ingest can still have outstanding catalog projections.
        assert!(matches!(
            store.index_job_results(&jobs, &req1.key).await,
            Err(crate::Error::Conflict)
        ));
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req1)
            .await
            .unwrap();

        let work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "post:long-body".into(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let page1_art_id = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let page1_binding = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: page1_art_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();

        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work_id.clone(),
                        artifact_id: page1_art_id.clone(),
                        binding_id: page1_binding,
                        file_id: file1_id,
                        file: Some(PublicationFile {
                            hash: file1.hash,
                            size: file1.size,
                            media_type: file1.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "page1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();
        assert!(!library.get(work_id.clone()).await.unwrap().summary.alive);

        // 2. Project subscribed Page 2 onto the retained/hidden Work W with a > 2 KiB body.
        let long_body = format!(
            "Header paragraph.\n{}\nTrailing sentinel: end-of-retained-work-body.",
            "Detailed chapter prose for retained work body finalization. ".repeat(64)
        );
        assert!(long_body.len() > 2048);
        let page2_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:long-body" },
                "title": "Long Body Work",
                "body": long_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:page2" },
                "name": "page2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req2, _, _) = publish_page("page-2", "page2.mp4", b"page2-bytes", page2_meta).await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req2)
            .await
            .unwrap();

        // Work W is revived under the SAME UUID, Page 1 stays hidden, summary holds <= 2 KiB
        // prefix, and the linked `trove:work_body` holds the complete > 2 KiB text verbatim.
        let work_after = library.get(work_id.clone()).await.unwrap();
        assert!(work_after.summary.alive);
        assert!(!library.get(page1_art_id).await.unwrap().summary.alive);
        let summary = work_after.properties[SUMMARY_PROPERTY].as_str().unwrap();
        assert!(summary.len() <= 2048);
        assert!(long_body.starts_with(summary));

        let bodies = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id,
                        relation: HAS_BODY_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(bodies.entries.len(), 1);
        assert!(
            bodies.entries[0]
                .item
                .types
                .iter()
                .any(|ty| ty == WORK_BODY_TYPE)
        );
        let body_snapshot = platform
            .item_body_get(&ItemBodyKey {
                space: space.clone(),
                item_id: bodies.entries[0].item.id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(body_snapshot.text.as_deref(), Some(long_body.as_str()));

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn retained_work_with_existing_long_body_over_2kib_projects_second_member() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("retained-existing-long-body.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "retained-existing-long-body-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let scope = TrashScope::library_owner(workspace).unwrap();
        library.catalog().initialize().await.unwrap();

        let sub_scope = format!("sub-existing-body-{}", id());
        let publish_page = |target_id: &str, name: &str, bytes: &[u8], meta: Vec<u8>| {
            let path = dir.path().join(format!("{}-{name}", id()));
            std::fs::write(&path, bytes).unwrap();
            let platform = platform.clone();
            let jobs = &jobs;
            let files = &files;
            let space = space.clone();
            let sub_scope = sub_scope.clone();
            let target_id = target_id.to_owned();
            let name = name.to_owned();
            async move {
                let man = files.import_file(&path).await.unwrap();
                let item_file = ItemFile {
                    hash: man.hash,
                    size: man.size,
                    media_type: "video/mp4".into(),
                };
                let req = SubmitJob {
                    key: JobKey {
                        namespace: "trove".into(),
                        command_id: id(),
                    },
                    publication_scope: sub_scope,
                    target_node: platform.identity().await.unwrap(),
                    plugin_id: "trove.alpha".into(),
                    artifact: "v1".into(),
                    space,
                    parent_item_id: None,
                    source: "root".into(),
                    incremental: Some(IncrementalDiscovery::Initial),
                    expected_root: None,
                    name: "sub".into(),
                    max_file_bytes: 1024 * 1024,
                };
                jobs.submit(req.clone()).await.unwrap();
                let claim = jobs
                    .claim(&req.key, &req.target_node, "w", 60_000)
                    .await
                    .unwrap()
                    .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
                let root = jobs
                    .record_root(
                        &claim,
                        SourceTarget {
                            id: "root".into(),
                            name: "sub".into(),
                            version: "v1".into(),
                            size: None,
                            directory: true,
                            public_metadata: Vec::new(),
                        },
                    )
                    .await
                    .unwrap();
                jobs.pin_publication(&claim, &root.key).await.unwrap();
                jobs.prepare(&claim, &root.key, None).await.unwrap();
                publish_job_target(&platform, &claim, &root.key)
                    .await
                    .unwrap();
                let target = &jobs
                    .record_page(
                        &claim,
                        &root.key,
                        &[],
                        DiscoveryPage {
                            targets: &[SourceTarget {
                                id: target_id,
                                name,
                                version: "v1".into(),
                                size: Some(item_file.size),
                                directory: false,
                                public_metadata: meta,
                            }],
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()[0];
                let stage = format!("{}.part", id());
                jobs.pin_publication(&claim, &target.key).await.unwrap();
                jobs.start_staging(&claim, &target.key, &stage)
                    .await
                    .unwrap();
                jobs.progress(&claim, &target.key, &stage, item_file.size)
                    .await
                    .unwrap();
                jobs.prepare(&claim, &target.key, Some(item_file.clone()))
                    .await
                    .unwrap();
                jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
                    .await
                    .unwrap();
                let receipt = publish_job_target(&platform, &claim, &target.key)
                    .await
                    .unwrap();
                jobs.complete(&claim).await.unwrap();
                (req, item_file, receipt.object.item_id)
            }
        };

        // 1. Seed Work W with Page 1 carrying a >2 KiB long body, then delete Page 1 so W is hidden.
        let page1_body = format!(
            "Page 1 intro.\n{}\nPage 1 sentinel.",
            "Original long body paragraph exceeding two kilobytes. ".repeat(64)
        );
        assert!(page1_body.len() > 2048);
        let page1_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:existing-long-body" },
                "title": "Existing Long Body Work",
                "body": page1_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:page1" },
                "name": "page1.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req1, file1, file1_id) =
            publish_page("page-1", "page1.mp4", b"page1-bytes", page1_meta).await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req1)
            .await
            .unwrap();

        let work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "post:existing-long-body".into(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let page1_art_id = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let page1_binding = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: page1_art_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();

        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work_id.clone(),
                        artifact_id: page1_art_id.clone(),
                        binding_id: page1_binding,
                        file_id: file1_id,
                        file: Some(PublicationFile {
                            hash: file1.hash,
                            size: file1.size,
                            media_type: file1.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "page1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();
        assert!(!library.get(work_id.clone()).await.unwrap().summary.alive);

        // 2. Project Page 2 carrying a new >2 KiB long body onto hidden Work W (P1-6).
        let page2_body = format!(
            "Page 2 updated intro.\n{}\nPage 2 sentinel.",
            "Second member long body paragraph exceeding two kilobytes. ".repeat(64)
        );
        assert!(page2_body.len() > 2048);
        let page2_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:existing-long-body" },
                "title": "Existing Long Body Work",
                "body": page2_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:page2" },
                "name": "page2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req2, _, _) = publish_page("page-2", "page2.mp4", b"page2-bytes", page2_meta).await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req2)
            .await
            .unwrap();

        // Work ID preserved, Work visible, Page 1 still hidden, Page 2 visible,
        // ZERO quarantines, exactly ONE HAS_BODY_RELATION edge, full text matches Page 2.
        assert!(library.get(work_id.clone()).await.unwrap().summary.alive);
        assert!(!library.get(page1_art_id).await.unwrap().summary.alive);
        let visible_arts = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(visible_arts.entries.len(), 1);
        assert!(
            store
                .list_projection_quarantines_for_command(
                    workspace,
                    "trove.alpha",
                    &req2.key.command_id,
                )
                .await
                .unwrap()
                .is_empty(),
            "second member must not be quarantined"
        );
        let bodies = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: HAS_BODY_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(
            bodies.entries.len(),
            1,
            "work must have exactly one has_body relation"
        );
        let body_snapshot = platform
            .item_body_get(&ItemBodyKey {
                space: space.clone(),
                item_id: bodies.entries[0].item.id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(body_snapshot.text.as_deref(), Some(page2_body.as_str()));

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_test_file_target(
        dir: &std::path::Path,
        platform: &Arc<weft_storage::Store>,
        jobs: &JobStore,
        files: &ManagedFiles,
        space: &weft_storage::items::ItemSpaceKey,
        sub_scope: &str,
        target_id: &str,
        name: &str,
        bytes: &[u8],
        meta: Vec<u8>,
        incremental: bool,
    ) -> (SubmitJob, String, ItemFile, String) {
        let path = dir.join(format!("{}-{name}", id()));
        std::fs::write(&path, bytes).unwrap();
        let man = files.import_file(&path).await.unwrap();
        let item_file = ItemFile {
            hash: man.hash,
            size: man.size,
            media_type: "video/mp4".into(),
        };
        let req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: sub_scope.to_owned(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "root".into(),
            incremental: incremental.then_some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: "sub".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(req.clone()).await.unwrap();
        let mut claim = jobs
            .claim(&req.key, &req.target_node, "w", 60_000)
            .await
            .unwrap();
        if incremental {
            claim = claim.with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
        }
        let root = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "root".into(),
                    name: "sub".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &root.key).await.unwrap();
        jobs.prepare(&claim, &root.key, None).await.unwrap();
        publish_job_target(platform, &claim, &root.key)
            .await
            .unwrap();
        let target = &jobs
            .record_page(
                &claim,
                &root.key,
                &[],
                DiscoveryPage {
                    targets: &[SourceTarget {
                        id: target_id.to_owned(),
                        name: name.to_owned(),
                        version: "v1".into(),
                        size: Some(item_file.size),
                        directory: false,
                        public_metadata: meta,
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap()[0];
        let stage = format!("{}.part", id());
        jobs.pin_publication(&claim, &target.key).await.unwrap();
        jobs.start_staging(&claim, &target.key, &stage)
            .await
            .unwrap();
        jobs.progress(&claim, &target.key, &stage, item_file.size)
            .await
            .unwrap();
        jobs.prepare(&claim, &target.key, Some(item_file.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
            .await
            .unwrap();
        let receipt = publish_job_target(platform, &claim, &target.key)
            .await
            .unwrap();
        jobs.complete(&claim).await.unwrap();
        (req, target.key.clone(), item_file, receipt.object.item_id)
    }

    #[tokio::test]
    async fn p0_2_unlocked_user_body_edit_after_graph_commit_never_overwritten_across_retries_and_reopen()
     {
        use trove_core::library::catalog::projection::{WorkBodyPatch, WorkMetadataPatch};

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("body-conflict-race.db");
        let url = format!("sqlite:{}", db_path.display());
        let cas_path = dir.path().join("cas");
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(&cas_path).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "body-conflict-race-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let scope = TrashScope::library_owner(workspace).unwrap();
        library.catalog().initialize().await.unwrap();
        let sub_scope = format!("sub-race-scope-{}", id());

        // Exact P0-2 counterexample: seed Work W with Page 1 (short summary), delete Page 1
        // so W is hidden, then project Page 2 (>2 KiB body) and inject an UNLOCKED user
        // `patch_work_metadata` (long body + summary) RIGHT AFTER retained graph commit and
        // BEFORE `finalize_publication_body`.
        let page1_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:race-body" },
                "title": "Race Body Work",
                "summary": "initial short summary"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:p1" },
                "name": "p1.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req1, _, file1, file1_id) = publish_test_file_target(
            dir.path(),
            &platform,
            &jobs,
            &files,
            &space,
            &sub_scope,
            "p1",
            "p1.mp4",
            b"p1",
            page1_meta,
            true,
        )
        .await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req1)
            .await
            .unwrap();

        let work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "post:race-body".into(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let page1_art_id = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let page1_binding = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: page1_art_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work_id.clone(),
                        artifact_id: page1_art_id,
                        binding_id: page1_binding,
                        file_id: file1_id,
                        file: Some(PublicationFile {
                            hash: file1.hash,
                            size: file1.size,
                            media_type: file1.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "p1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();
        assert!(!library.get(work_id.clone()).await.unwrap().summary.alive);

        let provider_body = format!(
            "PROVIDER_BODY_START\n{}\nPROVIDER_BODY_END",
            "Provider long body text that must NOT overwrite user edits. ".repeat(64)
        );
        let user_summary = "USER_CUSTOM_SUMMARY_UNLOCKED";
        let user_body = format!(
            "USER_BODY_START\n{}\nUSER_BODY_END",
            "User edited unlocked long body saved between graph commit and body finalize. "
                .repeat(64)
        );
        assert!(provider_body.len() > 2048 && user_body.len() > 2048);

        let page2_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:race-body" },
                "title": "Race Body Work",
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:p2" },
                "name": "p2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req2, p2_target_key, file2, file2_id) = publish_test_file_target(
            dir.path(),
            &platform,
            &jobs,
            &files,
            &space,
            &sub_scope,
            "p2",
            "p2.mp4",
            b"p2",
            page2_meta.clone(),
            true,
        )
        .await;
        let parsed_p2 = PublicationMetadata::parse(&page2_meta).unwrap();
        let mut baseline = Some(
            store
                .capture_target_body_baseline(&library, "trove.alpha", None, &parsed_p2, true)
                .await
                .unwrap(),
        );
        let mut work_cache = None;
        let injected = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let injected_hook = injected.clone();
        let store_hook = store.clone();
        let work_id_hook = work_id.clone();
        let user_body_hook = user_body.clone();
        let err = Box::pin(store.project_subscribed_member_with_hook(
            &platform,
            &library,
            "trove.alpha",
            PublishedFile {
                item_id: &file2_id,
                file: Some(&file2),
                first_published_at_ms: None,
                reimported_at_ms: None,
                view: None,
                account_scope: None,
            },
            &parsed_p2,
            DEFAULT_VARIANT_KEY,
            None,
            &mut work_cache,
            &mut baseline,
            move || {
                let injected = injected_hook.clone();
                let lib = store_hook.library(workspace).unwrap();
                let wid = work_id_hook.clone();
                let body = user_body_hook.clone();
                async move {
                    if !injected.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        lib.catalog()
                            .patch_work_metadata(
                                &wid,
                                &WorkMetadataPatch {
                                    summary: Some(user_summary.into()),
                                    body: WorkBodyPatch::Set { text: body.clone() },
                                    ..Default::default()
                                },
                                None,
                                None,
                            )
                            .await
                            .unwrap();
                        assert_eq!(
                            lib.catalog()
                                .read_work_body_text(&wid)
                                .await
                                .unwrap()
                                .as_deref(),
                            Some(body.as_str())
                        );
                    }
                }
            },
        ))
        .await
        .unwrap_err();
        assert!(
            is_body_conflict_error(&err),
            "expected body conflict, got: {err}"
        );
        assert_eq!(
            library
                .catalog()
                .read_work_body_text(&work_id)
                .await
                .unwrap()
                .as_deref(),
            Some(user_body.as_str())
        );
        assert_eq!(
            library.get(work_id.clone()).await.unwrap().properties[SUMMARY_PROPERTY].as_str(),
            Some(user_summary)
        );

        // Persist the captured baseline (simulating durable baseline saved before graph commit)
        // and verify subsequent `Publications::drain_with_retry` AND full DB reopen NEVER
        // overwrite user's body/summary and NEVER falsely mark the target projected!
        let p2_work_key = parsed_p2
            .work_external_id_scoped("trove.alpha", &AccountScope::Shared)
            .unwrap()
            .key()
            .unwrap();
        store
            .save_target_projection_body_state(&TargetProjectionBodyState {
                version: 1,
                workspace_id: workspace.into(),
                command_id: req2.key.command_id.clone(),
                target_key: p2_target_key.clone(),
                work_key: p2_work_key,
                baseline: baseline.clone().unwrap(),
                conflicted: false,
            })
            .await
            .unwrap();
        let stop = CancellationToken::new();
        let drain_err = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &req2, &stop),
        )
        .await
        .unwrap_err();
        assert!(matches!(drain_err, ProjectionFailure::BodyConflict(_)));
        assert!(
            !jobs
                .target(&req2.key, &p2_target_key)
                .await
                .unwrap()
                .projected,
            "conflicted target must NOT be marked projected"
        );
        assert_eq!(
            library
                .catalog()
                .read_work_body_text(&work_id)
                .await
                .unwrap()
                .as_deref(),
            Some(user_body.as_str())
        );
        assert_eq!(
            library.get(work_id.clone()).await.unwrap().properties[SUMMARY_PROPERTY].as_str(),
            Some(user_summary)
        );
        let saved_state = store
            .target_projection_body_state(workspace, &req2.key.command_id, &p2_target_key)
            .await
            .unwrap()
            .unwrap();
        assert!(
            saved_state.conflicted,
            "conflict state must be durably persisted"
        );

        // Close and reopen DB + ManagementStore from scratch -> retrying still preserves user
        // body & summary and never falsely confirms the target!
        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();

        let owner2 = Owner::open(&url).await.unwrap();
        let platform2 = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store2 = crate::ManagementStore::open(&platform2).await.unwrap();
        store2.attach_owner(&owner2);
        let jobs2 = JobStore::new(&platform2);
        let library2 = Library::local(owner2.clone(), workspace);
        let reopen_err = Box::pin(
            Publications::new(&store2, &platform2, None)
                .drain_with_retry(&library2, &jobs2, &req2, &stop),
        )
        .await
        .unwrap_err();
        assert!(matches!(reopen_err, ProjectionFailure::BodyConflict(_)));
        assert_eq!(
            library2
                .catalog()
                .read_work_body_text(&work_id)
                .await
                .unwrap()
                .as_deref(),
            Some(user_body.as_str())
        );
        assert_eq!(
            library2.get(work_id).await.unwrap().properties[SUMMARY_PROPERTY].as_str(),
            Some(user_summary)
        );
        drop((library2, jobs2, store2));
        owner2.close().await.unwrap();
        Arc::try_unwrap(platform2)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn p0_2_unrelated_graph_commit_between_graph_commit_and_body_finalize_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("unrelated-graph.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "unrelated-graph-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let scope = TrashScope::library_owner(workspace).unwrap();
        library.catalog().initialize().await.unwrap();
        let sub_scope = format!("sub-unrelated-scope-{}", id());
        let stop = CancellationToken::new();
        let provider_body = format!(
            "PROVIDER_BODY_START\n{}\nPROVIDER_BODY_END",
            "Provider long body text. ".repeat(100)
        );

        // Unrelated graph change between graph commit and body finalize MUST succeed!
        let unrelated_work_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:unrelated-ok" },
                "title": "Unrelated OK Work",
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:u1" },
                "name": "u1.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req_ok, ok_key, _, _) = publish_test_file_target(
            dir.path(),
            &platform,
            &jobs,
            &files,
            &space,
            &sub_scope,
            "u1",
            "u1.mp4",
            b"u1",
            unrelated_work_meta,
            false,
        )
        .await;
        Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &req_ok, &stop),
        )
        .await
        .unwrap();
        assert!(jobs.target(&req_ok.key, &ok_key).await.unwrap().projected);
        let unrelated_work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "post:unrelated-ok".into(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        // Inject an unrelated graph commit (creating a tag item) between graph commit and body
        // finalize on a retained work -> must NOT false-conflict and MUST succeed!
        let unrelated_p1_art = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: unrelated_work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let unrelated_p1_edge = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: unrelated_p1_art.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        let unrelated_p1_file_id = unrelated_p1_edge.entries[0].item.id.clone();
        let unrelated_p1_binding = unrelated_p1_edge.entries[0]
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();
        let unrelated_p1_file = library
            .get(unrelated_p1_file_id.clone())
            .await
            .unwrap()
            .summary
            .file
            .unwrap();
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: unrelated_work_id.clone(),
                        artifact_id: unrelated_p1_art,
                        binding_id: unrelated_p1_binding,
                        file_id: unrelated_p1_file_id,
                        file: Some(PublicationFile {
                            hash: unrelated_p1_file.hash,
                            size: unrelated_p1_file.size,
                            media_type: unrelated_p1_file.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "u1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();
        let unrelated_p2_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:unrelated-ok" },
                "title": "Unrelated OK Work",
                "body": format!("{provider_body}\nSECOND_PROVIDER_EDIT"),
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:u2" },
                "name": "u2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (_, _, file_u2, file_u2_id) = publish_test_file_target(
            dir.path(),
            &platform,
            &jobs,
            &files,
            &space,
            &sub_scope,
            "u2",
            "u2.mp4",
            b"u2",
            unrelated_p2_meta.clone(),
            true,
        )
        .await;
        let parsed_u2 = PublicationMetadata::parse(&unrelated_p2_meta).unwrap();
        let mut baseline_u2 = Some(
            store
                .capture_target_body_baseline(&library, "trove.alpha", None, &parsed_u2, true)
                .await
                .unwrap(),
        );
        let mut cache_u2 = None;
        let injected_unrelated = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let injected_unrelated_hook = injected_unrelated.clone();
        let store_u2_hook = store.clone();
        Box::pin(store.project_subscribed_member_with_hook(
            &platform,
            &library,
            "trove.alpha",
            PublishedFile {
                item_id: &file_u2_id,
                file: Some(&file_u2),
                first_published_at_ms: None,
                reimported_at_ms: None,
                view: None,
                account_scope: None,
            },
            &parsed_u2,
            DEFAULT_VARIANT_KEY,
            None,
            &mut cache_u2,
            &mut baseline_u2,
            move || {
                let injected = injected_unrelated_hook.clone();
                let lib = store_u2_hook.library(workspace).unwrap();
                async move {
                    if !injected.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        lib.catalog()
                            .create(
                                format!("unrelated-commit-{}", id()),
                                trove_core::library::catalog::Record {
                                    type_id: trove_core::library::catalog::TAG_TYPE.into(),
                                    title: "Unrelated Tag".into(),
                                    external_id: None,
                                    properties: Default::default(),
                                },
                            )
                            .await
                            .unwrap();
                    }
                }
            },
        ))
        .await
        .expect("unrelated graph commit between graph commit and body finalize must succeed");
        assert!(
            library
                .catalog()
                .read_work_body_text(&unrelated_work_id)
                .await
                .unwrap()
                .as_deref()
                .is_some_and(|t| t.contains("SECOND_PROVIDER_EDIT")),
            "unrelated graph commit must not block provider body update"
        );

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn p0_2_same_batch_earlier_transient_error_never_masks_body_conflict_or_blocks_healthy_sibling()
     {
        use trove_core::library::catalog::projection::{WorkBodyPatch, WorkMetadataPatch};

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("batch-masking.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "batch-masking-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        library.catalog().initialize().await.unwrap();
        let stop = CancellationToken::new();
        let provider_body = format!(
            "PROVIDER_BODY_START\n{}\nPROVIDER_BODY_END",
            "Provider long body text that must NOT overwrite user edits. ".repeat(64)
        );
        let user_body = format!(
            "USER_BODY_START\n{}\nUSER_BODY_END",
            "User edited unlocked long body saved concurrently. ".repeat(64)
        );

        // Same-batch masking check: one batch with a transient-failing earlier target
        // (temporarily tombstoned File item -> retryable `InvalidArgument`), a conflicting
        // zero-media target, AND an unrelated healthy file target!
        // - Healthy sibling MUST be projected.
        // - Conflicting target MUST be durably marked `conflicted = true` on pass 1 and
        //   NEVER overwritten on subsequent retries even though the earlier target failed
        //   transiently first!
        let zm_work_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:zm-conflict" },
                "title": "Zero Media Work",
                "body": provider_body,
                "body_format": "markdown"
            }
        }))
        .unwrap();
        let zm_parsed = PublicationMetadata::parse(&zm_work_meta).unwrap();
        let zm_work_id = Box::pin(library.catalog().project_work_metadata(
            "trove.alpha",
            None,
            None,
            &zm_parsed,
        ))
        .await
        .unwrap();
        let zm_baseline = store
            .capture_target_body_baseline(&library, "trove.alpha", None, &zm_parsed, false)
            .await
            .unwrap();
        library
            .catalog()
            .patch_work_metadata(
                &zm_work_id,
                &WorkMetadataPatch {
                    summary: Some("ZM_USER_SUMMARY".into()),
                    body: WorkBodyPatch::Set {
                        text: user_body.clone(),
                    },
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap();

        let batch_req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: format!("batch-scope-{}", id()),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "root".into(),
            incremental: None,
            expected_root: None,
            name: "batch".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(batch_req.clone()).await.unwrap();
        let claim = jobs
            .claim(&batch_req.key, &batch_req.target_node, "w", 60_000)
            .await
            .unwrap();
        let root = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "root".into(),
                    name: "batch".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &root.key).await.unwrap();
        jobs.prepare(&claim, &root.key, None).await.unwrap();
        publish_job_target(&platform, &claim, &root.key)
            .await
            .unwrap();
        let sibling_path = dir.path().join("healthy-sibling.mp4");
        std::fs::write(&sibling_path, b"healthy-bytes").unwrap();
        let sibling_man = files.import_file(&sibling_path).await.unwrap();
        let sibling_file = ItemFile {
            hash: sibling_man.hash,
            size: sibling_man.size,
            media_type: "video/mp4".into(),
        };
        let transient_path = dir.path().join("transient-first.mp4");
        std::fs::write(&transient_path, b"transient-bytes").unwrap();
        let transient_man = files.import_file(&transient_path).await.unwrap();
        let transient_file = ItemFile {
            hash: transient_man.hash,
            size: transient_man.size,
            media_type: "video/mp4".into(),
        };
        let transient_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:transient-first" },
                "title": "Transient First"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:transient-1" },
                "name": "transient.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let sibling_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:healthy-sibling" },
                "title": "Healthy Sibling"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:healthy-1" },
                "name": "healthy.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let page = jobs
            .record_page(
                &claim,
                &root.key,
                &[],
                DiscoveryPage {
                    targets: &[
                        SourceTarget {
                            id: "00-transient-target".into(),
                            name: "transient.mp4".into(),
                            version: "v1".into(),
                            size: Some(transient_file.size),
                            directory: false,
                            public_metadata: transient_meta,
                        },
                        SourceTarget {
                            id: "01-zm-target".into(),
                            name: "zm.json".into(),
                            version: "v1".into(),
                            size: None,
                            directory: true,
                            public_metadata: zm_work_meta,
                        },
                        SourceTarget {
                            id: "02-healthy-target".into(),
                            name: "healthy.mp4".into(),
                            version: "v1".into(),
                            size: Some(sibling_file.size),
                            directory: false,
                            public_metadata: sibling_meta,
                        },
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let transient_key = page[0].key.clone();
        let zm_key = page[1].key.clone();
        let sibling_key = page[2].key.clone();
        let stg_t = format!("{}.part", id());
        jobs.pin_publication(&claim, &transient_key).await.unwrap();
        jobs.start_staging(&claim, &transient_key, &stg_t)
            .await
            .unwrap();
        jobs.progress(&claim, &transient_key, &stg_t, transient_file.size)
            .await
            .unwrap();
        jobs.prepare(&claim, &transient_key, Some(transient_file.clone()))
            .await
            .unwrap();
        jobs.sealed(
            &claim,
            &transient_key,
            &transient_file.hash,
            transient_file.size,
        )
        .await
        .unwrap();
        let transient_receipt = publish_job_target(&platform, &claim, &transient_key)
            .await
            .unwrap();
        // Temporarily tombstone the first target's File item so it produces a retryable
        // transient error BEFORE the conflicting zero-media target in the same batch.
        library
            .apply(
                format!("tombstone-{}", id()),
                None,
                vec![ItemMutation::Delete {
                    item: trove_core::library::ItemRef::Id(
                        transient_receipt.object.item_id.clone(),
                    ),
                }],
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &zm_key).await.unwrap();
        jobs.prepare(&claim, &zm_key, None).await.unwrap();
        publish_job_target(&platform, &claim, &zm_key)
            .await
            .unwrap();
        jobs.record_page(&claim, &zm_key, &[], DiscoveryPage::default())
            .await
            .unwrap();
        let stg = format!("{}.part", id());
        jobs.pin_publication(&claim, &sibling_key).await.unwrap();
        jobs.start_staging(&claim, &sibling_key, &stg)
            .await
            .unwrap();
        jobs.progress(&claim, &sibling_key, &stg, sibling_file.size)
            .await
            .unwrap();
        jobs.prepare(&claim, &sibling_key, Some(sibling_file.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim, &sibling_key, &sibling_file.hash, sibling_file.size)
            .await
            .unwrap();
        publish_job_target(&platform, &claim, &sibling_key)
            .await
            .unwrap();
        jobs.complete(&claim).await.unwrap();
        let zm_work_key = zm_parsed
            .work_external_id_scoped("trove.alpha", &AccountScope::Shared)
            .unwrap()
            .key()
            .unwrap();
        store
            .save_target_projection_body_state(&TargetProjectionBodyState {
                version: 1,
                workspace_id: workspace.into(),
                command_id: batch_req.key.command_id.clone(),
                target_key: zm_key.clone(),
                work_key: zm_work_key,
                baseline: zm_baseline,
                conflicted: false,
            })
            .await
            .unwrap();

        // Drain retries the transient failure (without touching or overwriting `zm_key`),
        // projects the healthy sibling, and durably marks `zm_key` conflicted!
        let _ = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &batch_req, &stop),
        )
        .await
        .unwrap_err();
        assert!(
            jobs.target(&batch_req.key, &sibling_key)
                .await
                .unwrap()
                .projected,
            "unrelated healthy sibling must succeed even when earlier transient and body conflict occur"
        );
        assert!(
            !jobs
                .target(&batch_req.key, &zm_key)
                .await
                .unwrap()
                .projected,
            "conflicting zero-media target must stay unprojected"
        );
        assert!(
            store
                .target_projection_body_state(workspace, &batch_req.key.command_id, &zm_key)
                .await
                .unwrap()
                .unwrap()
                .conflicted,
            "body conflict in same batch as earlier transient error must NOT be masked"
        );
        assert_eq!(
            library
                .catalog()
                .read_work_body_text(&zm_work_id)
                .await
                .unwrap()
                .as_deref(),
            Some(user_body.as_str())
        );

        // Close and reopen DB + ManagementStore -> zero-media user body STILL preserved!
        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();

        let owner2 = Owner::open(&url).await.unwrap();
        let platform2 = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store2 = crate::ManagementStore::open(&platform2).await.unwrap();
        store2.attach_owner(&owner2);
        let jobs2 = JobStore::new(&platform2);
        let library2 = Library::local(owner2.clone(), workspace);
        let _ = Box::pin(
            Publications::new(&store2, &platform2, None)
                .drain_with_retry(&library2, &jobs2, &batch_req, &stop),
        )
        .await
        .unwrap_err();
        assert_eq!(
            library2
                .catalog()
                .read_work_body_text(&zm_work_id)
                .await
                .unwrap()
                .as_deref(),
            Some(user_body.as_str())
        );

        drop((library2, jobs2, store2));
        owner2.close().await.unwrap();
        Arc::try_unwrap(platform2)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn p0_2_sibling_target_fence_offline_integrity_and_superseded_receipt_guards() {
        use trove_core::library::catalog::projection::{WorkBodyPatch, WorkMetadataPatch};

        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("fence-offline-superseded.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "fence-offline-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        library.catalog().initialize().await.unwrap();
        let stop = CancellationToken::new();

        let provider_body = format!(
            "PROVIDER_BODY_START\n{}\nPROVIDER_BODY_END",
            "Provider long body text that must NOT overwrite user edits. ".repeat(64)
        );
        let user_summary = "USER_FENCED_SUMMARY";
        let user_body = format!(
            "USER_FENCED_BODY_START\n{}\nUSER_FENCED_BODY_END",
            "User edited unlocked body protected against sibling overwrite. ".repeat(64)
        );

        let p1_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:shared-fenced" },
                "title": "Shared Fenced Work",
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:shared-p1" },
                "name": "p1.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let p2_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:shared-fenced" },
                "title": "Shared Fenced Work",
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:shared-p2" },
                "name": "p2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let unrelated_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:other-healthy" },
                "title": "Other Healthy Work",
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:other-1" },
                "name": "other.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();

        // Seed Work W initially, capture pre-edit baseline for p1, then apply user edit.
        let seed_work_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:shared-fenced" },
                "title": "Shared Fenced Work",
                "body": provider_body,
                "body_format": "markdown"
            }
        }))
        .unwrap();
        let seed_parsed = PublicationMetadata::parse(&seed_work_meta).unwrap();
        let p1_parsed = PublicationMetadata::parse(&p1_meta).unwrap();
        let work_id = Box::pin(library.catalog().project_work_metadata(
            "trove.alpha",
            None,
            None,
            &seed_parsed,
        ))
        .await
        .unwrap();
        let baseline_p1 = store
            .capture_target_body_baseline(&library, "trove.alpha", None, &p1_parsed, false)
            .await
            .unwrap();
        library
            .catalog()
            .patch_work_metadata(
                &work_id,
                &WorkMetadataPatch {
                    summary: Some(user_summary.into()),
                    body: WorkBodyPatch::Set {
                        text: user_body.clone(),
                    },
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap();

        // Build ONE command with 3 targets: p1 (shared W, conflicts), p2 (shared W, sibling),
        // and unrelated (Work W2, must still succeed!).
        let req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: format!("fence-scope-{}", id()),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "root".into(),
            incremental: None,
            expected_root: None,
            name: "fence-batch".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(req.clone()).await.unwrap();
        let claim = jobs
            .claim(&req.key, &req.target_node, "w", 60_000)
            .await
            .unwrap();
        let root = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "root".into(),
                    name: "fence-batch".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &root.key).await.unwrap();
        jobs.prepare(&claim, &root.key, None).await.unwrap();
        publish_job_target(&platform, &claim, &root.key)
            .await
            .unwrap();

        let mut item_files = Vec::new();
        for (name, bytes) in [
            ("p1.mp4", b"fenced-p1".as_slice()),
            ("p2.mp4", b"fenced-p2".as_slice()),
            ("other.mp4", b"other-healthy".as_slice()),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, bytes).unwrap();
            let man = files.import_file(&path).await.unwrap();
            item_files.push(ItemFile {
                hash: man.hash,
                size: man.size,
                media_type: "video/mp4".into(),
            });
        }
        let page = jobs
            .record_page(
                &claim,
                &root.key,
                &[],
                DiscoveryPage {
                    targets: &[
                        SourceTarget {
                            id: "01-p1".into(),
                            name: "p1.mp4".into(),
                            version: "v1".into(),
                            size: Some(item_files[0].size),
                            directory: false,
                            public_metadata: p1_meta,
                        },
                        SourceTarget {
                            id: "02-p2".into(),
                            name: "p2.mp4".into(),
                            version: "v1".into(),
                            size: Some(item_files[1].size),
                            directory: false,
                            public_metadata: p2_meta,
                        },
                        SourceTarget {
                            id: "03-other".into(),
                            name: "other.mp4".into(),
                            version: "v1".into(),
                            size: Some(item_files[2].size),
                            directory: false,
                            public_metadata: unrelated_meta,
                        },
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (k1, k2, k3) = (
            page[0].key.clone(),
            page[1].key.clone(),
            page[2].key.clone(),
        );
        for (tkey, file) in [
            (&k1, &item_files[0]),
            (&k2, &item_files[1]),
            (&k3, &item_files[2]),
        ] {
            let stg = format!("{}.part", id());
            jobs.pin_publication(&claim, tkey).await.unwrap();
            jobs.start_staging(&claim, tkey, &stg).await.unwrap();
            jobs.progress(&claim, tkey, &stg, file.size).await.unwrap();
            jobs.prepare(&claim, tkey, Some(file.clone()))
                .await
                .unwrap();
            jobs.sealed(&claim, tkey, &file.hash, file.size)
                .await
                .unwrap();
            publish_job_target(&platform, &claim, tkey).await.unwrap();
        }
        jobs.complete(&claim).await.unwrap();
        // Pre-seed p1's pre-edit baseline (as captured before the concurrent user edit).
        let p1_work_key = p1_parsed
            .work_external_id_scoped("trove.alpha", &AccountScope::Shared)
            .unwrap()
            .key()
            .unwrap();
        store
            .save_target_projection_body_state(&TargetProjectionBodyState {
                version: 1,
                workspace_id: workspace.into(),
                command_id: req.key.command_id.clone(),
                target_key: k1.clone(),
                work_key: p1_work_key,
                baseline: baseline_p1,
                conflicted: false,
            })
            .await
            .unwrap();

        let err = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &req, &stop),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ProjectionFailure::BodyConflict(_)));
        // Sibling p2 MUST be fenced by p1's WorkBodyConflictFence; user's edit MUST remain intact!
        assert!(!jobs.target(&req.key, &k1).await.unwrap().projected);
        assert!(!jobs.target(&req.key, &k2).await.unwrap().projected);
        assert!(
            jobs.target(&req.key, &k3).await.unwrap().projected,
            "unrelated Work W2 must still project while W is fenced"
        );
        assert_eq!(
            library
                .catalog()
                .read_work_body_text(&work_id)
                .await
                .unwrap()
                .as_deref(),
            Some(user_body.as_str())
        );
        assert_eq!(
            library.get(work_id.clone()).await.unwrap().properties[SUMMARY_PROPERTY].as_str(),
            Some(user_summary)
        );

        // Finding #6: offline integrity & recoverability checks MUST accept unresolved
        // `TargetProjectionBodyState` and `WorkBodyConflictFence` rows!
        crate::ManagementStore::check_offline(platform.connection())
            .await
            .expect("check_offline must validate body state & fence records");
        crate::ManagementStore::check_recoverable(platform.connection())
            .await
            .expect("check_recoverable must validate body state & fence records");

        // Finding #7: even if a later publication supersedes p1's receipt on the same scope,
        // a fresh consumer MUST NOT acknowledge p1 as projected or wipe its conflict!
        let p1_path2 = dir.path().join("p1-newer.mp4");
        std::fs::write(&p1_path2, b"fenced-p1-newer").unwrap();
        let p1_man2 = files.import_file(&p1_path2).await.unwrap();
        let p1_file2 = ItemFile {
            hash: p1_man2.hash,
            size: p1_man2.size,
            media_type: "video/mp4".into(),
        };
        let supersede_req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: req.publication_scope.clone(),
            target_node: req.target_node.clone(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "root".into(),
            incremental: None,
            expected_root: None,
            name: "fence-batch".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(supersede_req.clone()).await.unwrap();
        let sup_claim = jobs
            .claim(&supersede_req.key, &supersede_req.target_node, "w", 60_000)
            .await
            .unwrap();
        let sup_root = jobs
            .record_root(
                &sup_claim,
                SourceTarget {
                    id: "root".into(),
                    name: "fence-batch".into(),
                    version: "v2".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&sup_claim, &sup_root.key)
            .await
            .unwrap();
        jobs.prepare(&sup_claim, &sup_root.key, None).await.unwrap();
        publish_job_target(&platform, &sup_claim, &sup_root.key)
            .await
            .unwrap();
        let sup_p1 = &jobs
            .record_page(
                &sup_claim,
                &sup_root.key,
                &[],
                DiscoveryPage {
                    targets: &[SourceTarget {
                        id: "01-p1".into(),
                        name: "p1.mp4".into(),
                        version: "v2".into(),
                        size: Some(p1_file2.size),
                        directory: false,
                        public_metadata: Vec::new(),
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap()[0];
        let sup_stg = format!("{}.part", id());
        jobs.pin_publication(&sup_claim, &sup_p1.key).await.unwrap();
        jobs.start_staging(&sup_claim, &sup_p1.key, &sup_stg)
            .await
            .unwrap();
        jobs.progress(&sup_claim, &sup_p1.key, &sup_stg, p1_file2.size)
            .await
            .unwrap();
        jobs.prepare(&sup_claim, &sup_p1.key, Some(p1_file2.clone()))
            .await
            .unwrap();
        jobs.sealed(&sup_claim, &sup_p1.key, &p1_file2.hash, p1_file2.size)
            .await
            .unwrap();
        publish_job_target(&platform, &sup_claim, &sup_p1.key)
            .await
            .unwrap();
        jobs.complete(&sup_claim).await.unwrap();

        let sup_err = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &req, &stop),
        )
        .await
        .unwrap_err();
        assert!(matches!(sup_err, ProjectionFailure::BodyConflict(_)));
        assert!(
            !jobs.target(&req.key, &k1).await.unwrap().projected,
            "superseded receipt must NEVER acknowledge a durably conflicted target"
        );
        assert!(
            store
                .target_projection_body_state(workspace, &req.key.command_id, &k1)
                .await
                .unwrap()
                .is_some_and(|s| s.conflicted),
            "superseded receipt must NEVER clear durable body conflict state"
        );

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn zero_media_work_publication_multi_author_structured_tags_and_subsequent_media_attachment()
     {
        use trove_core::library::catalog::{
            AUTHORED_RELATION, ROLE_PROPERTY, WORK_TAG_RELATION,
            facts::{ALIASES_PROPERTY, EXT_PROPERTY, PROVIDER_TAG_KEY, ProviderTagIdentity},
        };
        use weft_ingest::jobs::{
            PublicationEffect, PublicationObject, PublicationReceipt, PublicationRef,
        };

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("zero-media.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "zero-media-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        library.catalog().initialize().await.unwrap();

        let long_body = format!(
            "Opening prose paragraph.\n{}\nSentinel: zero-media-full-body.",
            "Structured multi-author text work prose block. ".repeat(64)
        );
        assert!(long_body.len() > 2048);

        let zero_media_envelope = serde_json::to_vec(&serde_json::json!({
            "authors": [
                {
                    "external_id": { "namespace": "trove.alpha", "value": "creator:alice" },
                    "title": "Alice",
                    "role": "illustrator",
                    "aliases": ["alice_art"]
                },
                {
                    "external_id": { "namespace": "trove.alpha", "value": "creator:bob" },
                    "title": "Bob",
                    "role": "writer"
                }
            ],
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:zero-media-1" },
                "title": "Text-Only Announcement",
                "summary": "Short teaser",
                "body": long_body,
                "body_format": "markdown"
            },
            "tags": [
                {
                    "name": "cyberpunk",
                    "namespace": "genre",
                    "translated_name": "Cyberpunk Genre",
                    "aliases": ["sci-fi-noir"],
                    "ext": { "confidence": 100 }
                },
                "featured"
            ]
        }))
        .unwrap();

        let zero_source = SourceTarget {
            id: "work:zero-media-1".into(),
            name: "Text-Only Announcement".into(),
            version: "v1".into(),
            size: None,
            directory: true,
            public_metadata: zero_media_envelope.clone(),
        };

        // 1. Pre-ingest owner gate returns `Ok(None)` (valid zero-media work has no File slot)
        //    and `SUBSCRIBED_MEMBER_EXCLUSION.identity` returns `Ok(None)`.
        assert!(
            resolve_target_owner("trove.alpha", None, &zero_source)
                .unwrap()
                .is_none()
        );
        let base_req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: "scope-zero-media".into(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "alpha-feed".into(),
            expected_root: None,
            incremental: Some(IncrementalDiscovery::Initial),
            name: "Alpha".into(),
            max_file_bytes: 1024 * 1024,
        };
        assert!(
            (SUBSCRIBED_MEMBER_EXCLUSION.identity)(&base_req, &zero_source)
                .unwrap()
                .is_none()
        );

        // 2. First publish via `Publications::project_target_to_catalog` with `publication: None`
        //    (queued zero-media target without File bytes).
        let target_no_receipt = TargetSnapshot {
            key: zero_source.key(),
            source: zero_source.clone(),
            parent_item_id: None,
            name: zero_source.name.clone(),
            cursor: Vec::new(),
            enumerated: false,
            item_id: None,
            edge_id: None,
            stage_name: None,
            staged_bytes: 0,
            high_water_bytes: 0,
            intent: None,
            sealed: false,
            publication: None,
            projected: false,
            excluded: false,
            failure: None,
            checkpoint_before: None,
        };
        let mut pub_consumer = Publications::new(&store, &platform, None);
        let mut retry = None;
        assert!(
            pub_consumer
                .project_target_to_catalog(
                    &library,
                    &library.catalog(),
                    &jobs,
                    &base_req,
                    &target_no_receipt,
                    &mut retry,
                )
                .await
                .unwrap()
                .is_some()
        );
        assert!(retry.is_none() && pub_consumer.invalid.is_empty());

        let works = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "post:zero-media-1".into(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(works.entries.len(), 1);
        let work_id = works.entries[0].item.id.clone();

        // Verify multi-author roles, structured tags, work_body, and zero files/artifacts.
        let authors = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: work_id.clone(),
                        relation: AUTHORED_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(authors.entries.len(), 2);
        let mut roles: Vec<(String, String)> = authors
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.item.title.clone(),
                    entry.edge.as_ref().unwrap().properties[ROLE_PROPERTY]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                )
            })
            .collect();
        roles.sort();
        assert_eq!(
            roles,
            vec![
                ("Alice".to_owned(), "illustrator".to_owned()),
                ("Bob".to_owned(), "writer".to_owned()),
            ]
        );

        let tags = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_TAG_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(tags.entries.len(), 2);
        let structured_tag = tags
            .entries
            .iter()
            .find(|e| e.item.title == "cyberpunk")
            .expect("structured tag must exist");
        let structured_tag_item = library.get(structured_tag.item.id.clone()).await.unwrap();
        let expected_tag_key = ProviderTagIdentity {
            provider: "alpha".into(),
            namespace: "genre".into(),
            normalized_name: "cyberpunk".into(),
        }
        .key()
        .unwrap();
        assert_eq!(
            structured_tag_item.properties[PROVIDER_TAG_KEY],
            expected_tag_key
        );
        assert_eq!(
            structured_tag_item.properties[EXT_PROPERTY]["confidence"],
            100
        );
        let aliases = structured_tag_item.properties[ALIASES_PROPERTY]
            .as_array()
            .unwrap();
        assert!(aliases.iter().any(|v| v == "Cyberpunk Genre"));
        assert!(aliases.iter().any(|v| v == "sci-fi-noir"));

        let bodies = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: HAS_BODY_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(bodies.entries.len(), 1);
        let body_text = platform
            .item_body_get(&ItemBodyKey {
                space: space.clone(),
                item_id: bodies.entries[0].item.id.clone(),
            })
            .await
            .unwrap()
            .text
            .unwrap();
        assert_eq!(body_text, long_body);
        assert!(
            library
                .catalog()
                .files_for_work(&work_id)
                .await
                .unwrap()
                .is_empty()
        );

        // 3. Idempotent re-publish via metadata-only `PublicationReceipt { file: None }` produces
        //    ZERO duplicate works/authors/tags.
        let target_meta_receipt = TargetSnapshot {
            publication: Some(PublicationReceipt {
                object: PublicationObject {
                    reference: PublicationRef {
                        namespace: "trove".into(),
                        publication_scope: base_req.publication_scope.clone(),
                        target_key: zero_source.key(),
                    },
                    revision: 1,
                    item_id: work_id.clone(),
                    source_version: "v1".into(),
                    kind: ItemContentKind::Metadata,
                    file: None,
                },
                effect: PublicationEffect::Unchanged,
                item_receipt: None,
                first_published_at_ms: Some(1_780_600_000_000),
                replaced_at_ms: None,
            }),
            ..target_no_receipt.clone()
        };
        assert!(
            pub_consumer
                .project_target_to_catalog(
                    &library,
                    &library.catalog(),
                    &jobs,
                    &base_req,
                    &target_meta_receipt,
                    &mut retry,
                )
                .await
                .unwrap()
                .is_some()
        );
        assert!(retry.is_none() && pub_consumer.invalid.is_empty());

        // 4. Subsequent media attachment lands inside the EXACT SAME Work UUID!
        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &space,
        };
        let late_media_meta = serde_json::to_vec(&serde_json::json!({
            "authors": [
                {
                    "external_id": { "namespace": "trove.alpha", "value": "creator:alice" },
                    "title": "Alice",
                    "role": "illustrator"
                },
                {
                    "external_id": { "namespace": "trove.alpha", "value": "creator:bob" },
                    "title": "Bob",
                    "role": "writer"
                }
            ],
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:zero-media-1" },
                "title": "Text-Only Announcement"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:late-1" },
                "name": "attachment.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (media_job, media_file_id) = harness
            .publish(
                "trove.alpha",
                "t:late-media",
                "attachment.mp4",
                b"late-attachment-bytes",
                late_media_meta,
            )
            .await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &media_job)
            .await
            .unwrap();
        let attached_works = library
            .catalog()
            .works_for_file(&media_file_id)
            .await
            .unwrap();
        assert_eq!(attached_works.len(), 1);
        assert_eq!(
            attached_works[0].summary.id, work_id,
            "later media attachment must converge onto the exact same zero-media Work UUID"
        );
        let work_files = library.catalog().files_for_work(&work_id).await.unwrap();
        assert_eq!(work_files.len(), 1);
        assert_eq!(work_files[0].summary.id, media_file_id);

        // 5. Anti-spoofing on secondary author inside `authors` AND delegated owner `media_key`
        //    must be rejected cleanly!
        let spoofed_second_author = serde_json::to_vec(&serde_json::json!({
            "authors": [
                { "external_id": { "namespace": "trove.alpha", "value": "creator:alice" }, "title": "Alice" },
                { "external_id": { "namespace": "trove.victim", "value": "creator:spoof" }, "title": "Spoof" }
            ],
            "work": { "external_id": { "namespace": "trove.alpha", "value": "post:spoof-author" }, "title": "Spoof" }
        }))
        .unwrap();
        let spoof_source = SourceTarget {
            id: "work:spoof".into(),
            name: "Spoof".into(),
            version: "v1".into(),
            size: None,
            directory: false,
            public_metadata: spoofed_second_author,
        };
        assert!(resolve_zero_media_publication("trove.alpha", None, &spoof_source).is_err());
        assert!(resolve_target_owner("trove.alpha", None, &spoof_source).is_err());

        let delegated_with_media = DelegatedPublicationOwner {
            provider: "trove.alpha".into(),
            source_key: Some("post:zero-media-1".into()),
            media_key: Some("media:required".into()),
        };
        assert!(
            resolve_zero_media_publication(
                "trove.relay",
                Some(&delegated_with_media),
                &zero_source,
            )
            .is_err(),
            "delegated selection expecting a media_key must reject a zero-media envelope"
        );

        drop((pub_consumer, library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn local_import_persisted_local_member_survives_rename_and_trash_blocks_reimport_after_rename()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("local-member-rename.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "local-rename-ws";
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: workspace.into(),
        };
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();
        let scope = TrashScope::library_owner(workspace).unwrap();

        let src_path = dir.path().join("before-rename.mp4");
        std::fs::write(&src_path, b"local-rename-stable-bytes").unwrap();
        let manifest = files.import_file(&src_path).await.unwrap();
        let item_file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        };

        // 1. Missing persisted LocalTargetMetadata fails closed for all local providers.
        let unpersisted_source = SourceTarget {
            id: "local:v1:deadbeef:6f6c642e6d7034".into(),
            name: "old.mp4".into(),
            version: "v1".into(),
            size: Some(item_file.size),
            directory: false,
            public_metadata: Vec::new(),
        };
        assert!(resolve_target_owner("weft.local-import", None, &unpersisted_source).is_err());
        assert!(
            resolve_target_publication(
                "weft.local-import",
                None,
                &unpersisted_source,
                &item_file,
                None
            )
            .is_err()
        );

        // 2. Persist a stable LocalTargetMetadata UUID before publication.
        let persisted_v1 = store
            .resolve_or_persist_local_member_metadata(
                workspace,
                "weft.local-import",
                "local-slot:dev1:ino99",
                identity::LocalPromotionEvidence {
                    original_name: Some("old.mp4".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let persisted_bytes = persisted_v1.to_bytes().unwrap();
        let expected_member_key = persisted_v1
            .local_member
            .external_id()
            .unwrap()
            .key()
            .unwrap();

        let root_scope = blake3::hash(b"rename-root-v1").to_hex().to_string();
        let root_id = format!("local:v1:{root_scope}:");
        let old_target_id = format!("local:v1:{root_scope}:{}", encode_hex(b"inbox/old.mp4"));
        let renamed_target_id = format!(
            "local:v1:{root_scope}:{}",
            encode_hex(b"archive/renamed.mp4")
        );
        let third_target_id = format!(
            "local:v1:{root_scope}:{}",
            encode_hex(b"moved/third-name.mp4")
        );

        let publish_local =
            |target_id: String, name: String, meta_bytes: Vec<u8>, pub_scope: String| {
                let platform = platform.clone();
                let jobs = &jobs;
                let space = space.clone();
                let item_file = item_file.clone();
                let root_id = root_id.clone();
                async move {
                    let req = SubmitJob {
                        key: JobKey {
                            namespace: "trove".into(),
                            command_id: id(),
                        },
                        publication_scope: pub_scope,
                        target_node: platform.identity().await.unwrap(),
                        plugin_id: "weft.local-import".into(),
                        artifact: "v1".into(),
                        space,
                        parent_item_id: None,
                        source: root_id.clone(),
                        incremental: Some(IncrementalDiscovery::Initial),
                        expected_root: None,
                        name: "local-root".into(),
                        max_file_bytes: 1024 * 1024,
                    };
                    jobs.submit(req.clone()).await.unwrap();
                    let claim = jobs
                        .claim(&req.key, &req.target_node, "w", 60_000)
                        .await
                        .unwrap()
                        .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
                    let root = jobs
                        .record_root(
                            &claim,
                            SourceTarget {
                                id: root_id,
                                name: "local-root".into(),
                                version: "v1".into(),
                                size: None,
                                directory: true,
                                public_metadata: Vec::new(),
                            },
                        )
                        .await
                        .unwrap();
                    jobs.pin_publication(&claim, &root.key).await.unwrap();
                    jobs.prepare(&claim, &root.key, None).await.unwrap();
                    publish_job_target(&platform, &claim, &root.key)
                        .await
                        .unwrap();
                    let target = &jobs
                        .record_page(
                            &claim,
                            &root.key,
                            &[],
                            DiscoveryPage {
                                targets: &[SourceTarget {
                                    id: target_id,
                                    name,
                                    version: "v1".into(),
                                    size: Some(item_file.size),
                                    directory: false,
                                    public_metadata: meta_bytes,
                                }],
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap()[0];
                    if jobs.exclude_if_needed(&claim, target).await.unwrap() {
                        jobs.complete(&claim).await.unwrap();
                        return (req, None);
                    }
                    let stage = format!("{}.part", id());
                    jobs.pin_publication(&claim, &target.key).await.unwrap();
                    jobs.start_staging(&claim, &target.key, &stage)
                        .await
                        .unwrap();
                    jobs.progress(&claim, &target.key, &stage, item_file.size)
                        .await
                        .unwrap();
                    jobs.prepare(&claim, &target.key, Some(item_file.clone()))
                        .await
                        .unwrap();
                    jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
                        .await
                        .unwrap();
                    let receipt = publish_job_target(&platform, &claim, &target.key)
                        .await
                        .unwrap();
                    jobs.complete(&claim).await.unwrap();
                    (req, Some(receipt))
                }
            };

        // 3. Initial import under `inbox/old.mp4`.
        let (req1, receipt1) = publish_local(
            old_target_id,
            "old.mp4".into(),
            persisted_bytes.clone(),
            "local-rename-scope-1".into(),
        )
        .await;
        let file1_id = receipt1.unwrap().object.item_id;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req1)
            .await
            .unwrap();
        let art1_entry = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: file1_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries
            .pop()
            .unwrap();
        let art1_id = art1_entry.item.id.clone();
        let binding1_id = art1_entry.edge.unwrap().id;
        let work1_id = library.catalog().works_for_file(&file1_id).await.unwrap()[0]
            .summary
            .id
            .clone();
        assert_eq!(
            library.get(art1_id.clone()).await.unwrap().properties
                [trove_core::library::catalog::EXTERNAL_ID_PROPERTY],
            expected_member_key
        );

        // 4. Rename & re-import resolving the SAME persisted local slot -> exact same UUID,
        //    Artifact, Work, and deletion suppression key!
        let persisted_v2 = store
            .resolve_or_persist_local_member_metadata(
                workspace,
                "weft.local-import",
                "local-slot:dev1:ino99",
                identity::LocalPromotionEvidence {
                    original_name: Some("renamed.mp4".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            persisted_v2.local_member.member_uuid,
            persisted_v1.local_member.member_uuid
        );
        let (req2, receipt2) = publish_local(
            renamed_target_id,
            "renamed.mp4".into(),
            persisted_v2.to_bytes().unwrap(),
            "local-rename-scope-2".into(),
        )
        .await;
        let _file2_id = receipt2.unwrap().object.item_id;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req2)
            .await
            .unwrap();
        let looked_up = library
            .catalog()
            .lookup(
                Some(trove_core::library::catalog::ARTIFACT_TYPE.into()),
                persisted_v2.local_member.external_id().unwrap(),
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(
            looked_up.entries.len(),
            1,
            "renaming and re-importing a local file must converge onto a single Artifact"
        );
        assert_eq!(
            looked_up.entries[0].item.id, art1_id,
            "renamed local file with persisted LocalMemberIdentity must resolve the exact same Artifact"
        );
        assert_eq!(
            library.get(art1_id.clone()).await.unwrap().summary.title,
            "renamed.mp4"
        );
        let work_parents = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: art1_id.clone(),
                        relation: trove_core::library::catalog::WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(work_parents.entries.len(), 1);
        assert_eq!(work_parents.entries[0].item.id, work1_id);
        let locs = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: art1_id.clone(),
                        relation: LOCATED_AT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert!(
            locs.entries
                .iter()
                .any(|entry| entry.item.title == "renamed.mp4"),
            "renamed path must be recorded as a SourceLocation on the exact same Artifact"
        );

        // 5. Trash the local member -> re-importing EVEN AFTER ANOTHER RENAME is blocked cleanly!
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work1_id,
                        artifact_id: art1_id,
                        binding_id: binding1_id,
                        file_id: file1_id,
                        file: Some(PublicationFile {
                            hash: item_file.hash.clone(),
                            size: item_file.size,
                            media_type: item_file.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "renamed.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_330_000_000_i64),
            )
            .await
            .unwrap();

        let (_req3, receipt3) = publish_local(
            third_target_id,
            "third-name.mp4".into(),
            persisted_v2.to_bytes().unwrap(),
            "local-rename-scope-3".into(),
        )
        .await;
        assert!(
            receipt3.is_none(),
            "trashing a local member must block re-import even after rename, got {receipt3:?}"
        );

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn live_local_import_persists_slot_identity_preserves_companions_and_excludes_after_trash()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("live-local-slot-identity.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "live-local-slot-ws";
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: workspace.into(),
        };
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();
        let scope = TrashScope::library_owner(workspace).unwrap();

        // Malformed local metadata payloads fail closed (including JSON array sequence form and duplicate keys).
        for bad in [
            br#"["subtitle"]"#.as_slice(),
            br#"["metadata"]"#.as_slice(),
            br#"{}"#.as_slice(),
            br#"{"companion":"subtitle","companion":"metadata"}"#.as_slice(),
            br#"{"companion":"bogus"}"#.as_slice(),
            br#"{"companion":"subtitle","extra":true}"#.as_slice(),
            br#"{"work":{"external_id":{"namespace":"trove.local","value":"w"},"title":"x"}}"#
                .as_slice(),
            br#"{"companion":"subtitle"} trailing"#.as_slice(),
        ] {
            let err = parse_local_public_metadata(bad).err().unwrap_or_else(|| {
                panic!(
                    "unexpectedly accepted malformed local payload: {}",
                    String::from_utf8_lossy(bad)
                )
            });
            assert!(is_terminal_projection_error(&err));
        }
        assert!(!is_terminal_projection_error(&Error::from(
            sea_orm::DbErr::Custom("transient db busy".into()),
        )));

        // Unauthorized media namespace must route through Unparsed (never reserving a slot).
        let spoof_req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: "spoof-ns-scope".into(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "alpha:root".into(),
            incremental: Some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: "alpha".into(),
            max_file_bytes: 1024 * 1024,
        };
        let spoof_media = SourceTarget {
            id: "alpha:item:1".into(),
            name: "spoof.mp4".into(),
            version: "v1".into(),
            size: Some(12),
            directory: false,
            public_metadata: br#"{"work":{"external_id":{"namespace":"trove.alpha","value":"w1"},"title":"Spoof"},"media":{"external_id":{"namespace":"trove.beta","value":"m1"},"name":"spoof.mp4","kind":"video"}}"#.to_vec(),
        };
        let spoof_key = (SUBSCRIBED_MEMBER_EXCLUSION.identity)(&spoof_req, &spoof_media)
            .unwrap()
            .unwrap();
        assert!(matches!(
            crate::recently_deleted::ownership::parse_target_identity(&spoof_key),
            crate::recently_deleted::ownership::ParsedTargetIdentity::Unparsed { .. }
        ));

        let src_path = dir.path().join("clip.srt");
        std::fs::write(&src_path, b"1\n00:00:00,000 --> 00:00:01,000\nhello\n").unwrap();
        let manifest = files.import_file(&src_path).await.unwrap();
        let item_file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/x-subrip".into(),
        };

        let root_scope = blake3::hash(b"live-local-root-v1").to_hex().to_string();
        let root_id = format!("local:v1:{root_scope}:");
        let target_id = format!("local:v1:{root_scope}:{}", encode_hex(b"clip.srt"));
        let companion_meta = br#"{"companion":"subtitle"}"#.to_vec();

        let publish_discovered =
            |pub_scope: String, meta_bytes: Vec<u8>, incremental: Option<IncrementalDiscovery>| {
                let platform = platform.clone();
                let jobs = &jobs;
                let space = space.clone();
                let item_file = item_file.clone();
                let root_id = root_id.clone();
                let target_id = target_id.clone();
                async move {
                    let req = SubmitJob {
                        key: JobKey {
                            namespace: "trove".into(),
                            command_id: id(),
                        },
                        publication_scope: pub_scope,
                        target_node: platform.identity().await.unwrap(),
                        plugin_id: "weft.local-import".into(),
                        artifact: "v1".into(),
                        space,
                        parent_item_id: None,
                        source: root_id.clone(),
                        incremental,
                        expected_root: None,
                        name: "films".into(),
                        max_file_bytes: 1024 * 1024,
                    };
                    jobs.submit(req.clone()).await.unwrap();
                    let claim = jobs
                        .claim(&req.key, &req.target_node, "w", 60_000)
                        .await
                        .unwrap()
                        .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
                    let root = jobs
                        .record_root(
                            &claim,
                            SourceTarget {
                                id: root_id,
                                name: "films".into(),
                                version: "v1".into(),
                                size: None,
                                directory: true,
                                public_metadata: Vec::new(),
                            },
                        )
                        .await
                        .unwrap();
                    jobs.pin_publication(&claim, &root.key).await.unwrap();
                    jobs.prepare(&claim, &root.key, None).await.unwrap();
                    publish_job_target(&platform, &claim, &root.key)
                        .await
                        .unwrap();
                    let target = &jobs
                        .record_page(
                            &claim,
                            &root.key,
                            &[],
                            DiscoveryPage {
                                targets: &[SourceTarget {
                                    id: target_id,
                                    name: "clip.srt".into(),
                                    version: "v1".into(),
                                    size: Some(item_file.size),
                                    directory: false,
                                    public_metadata: meta_bytes,
                                }],
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap()[0];
                    if jobs.exclude_if_needed(&claim, target).await.unwrap() {
                        jobs.complete(&claim).await.unwrap();
                        return (req, None);
                    }
                    let stage = format!("{}.part", id());
                    jobs.pin_publication(&claim, &target.key).await.unwrap();
                    jobs.start_staging(&claim, &target.key, &stage)
                        .await
                        .unwrap();
                    jobs.progress(&claim, &target.key, &stage, item_file.size)
                        .await
                        .unwrap();
                    jobs.prepare(&claim, &target.key, Some(item_file.clone()))
                        .await
                        .unwrap();
                    jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
                        .await
                        .unwrap();
                    let receipt = publish_job_target(&platform, &claim, &target.key)
                        .await
                        .unwrap();
                    jobs.complete(&claim).await.unwrap();
                    (req, Some(receipt))
                }
            };

        // 1. Ordinary non-incremental local directory import (`incremental: None`) atomically
        //    binds `local-member:<uuid>`, reserves publication ownership inside
        //    `publish_in_transaction`, and marks its managed source alias BEFORE projection runs.
        let (req1, receipt1) =
            publish_discovered("live-local-scope".into(), companion_meta.clone(), None).await;
        let file1_id = receipt1.unwrap().object.item_id;

        // 1b. Before `Publications::drain` runs, a second racing job trying to overwrite the
        //     same publication slot with a different explicit `LocalTargetMetadata` fails closed.
        let competing = LocalTargetMetadata::new(
            identity::LocalMemberIdentity::new_v7(Default::default()).unwrap(),
        )
        .unwrap()
        .to_bytes()
        .unwrap();
        let competing_req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: "live-local-scope".into(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "weft.local-import".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: root_id.clone(),
            incremental: Some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: "films".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(competing_req.clone()).await.unwrap();
        let competing_claim = jobs
            .claim(&competing_req.key, &competing_req.target_node, "w2", 60_000)
            .await
            .unwrap()
            .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
        let competing_root = jobs
            .record_root(
                &competing_claim,
                SourceTarget {
                    id: root_id.clone(),
                    name: "films".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&competing_claim, &competing_root.key)
            .await
            .unwrap();
        jobs.prepare(&competing_claim, &competing_root.key, None)
            .await
            .unwrap();
        publish_job_target(&platform, &competing_claim, &competing_root.key)
            .await
            .unwrap();
        let competing_target = &jobs
            .record_page(
                &competing_claim,
                &competing_root.key,
                &[],
                DiscoveryPage {
                    targets: &[SourceTarget {
                        id: target_id.clone(),
                        name: "clip.srt".into(),
                        version: "v2".into(),
                        size: Some(item_file.size),
                        directory: false,
                        public_metadata: competing,
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap()[0];
        assert!(matches!(
            jobs.exclude_if_needed(&competing_claim, competing_target)
                .await,
            Err(JobError::Conflict)
        ));
        let stage = format!("{}.part", id());
        jobs.pin_publication(&competing_claim, &competing_target.key)
            .await
            .unwrap();
        jobs.start_staging(&competing_claim, &competing_target.key, &stage)
            .await
            .unwrap();
        jobs.progress(
            &competing_claim,
            &competing_target.key,
            &stage,
            item_file.size,
        )
        .await
        .unwrap();
        jobs.prepare(
            &competing_claim,
            &competing_target.key,
            Some(item_file.clone()),
        )
        .await
        .unwrap();
        jobs.sealed(
            &competing_claim,
            &competing_target.key,
            &item_file.hash,
            item_file.size,
        )
        .await
        .unwrap();
        assert!(matches!(
            publish_job_target(&platform, &competing_claim, &competing_target.key).await,
            Err(JobError::Conflict)
        ));

        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req1)
            .await
            .unwrap();
        let art1_entry = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: file1_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries
            .pop()
            .unwrap();
        let art1_id = art1_entry.item.id.clone();
        let binding1_id = art1_entry.edge.unwrap().id;
        let work1_id = library.catalog().works_for_file(&file1_id).await.unwrap()[0]
            .summary
            .id
            .clone();
        let art1 = library.get(art1_id.clone()).await.unwrap();
        assert_eq!(
            art1.properties[trove_core::library::catalog::facts::MEDIA_ROLE],
            "subtitle"
        );
        let member_key = art1.properties[trove_core::library::catalog::EXTERNAL_ID_PROPERTY]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(matches!(
            identity::parse_member_key_class(&member_key),
            Some(identity::MemberIdentityClass::Local { .. })
        ));

        // 2. Re-importing the exact same slot under the same scope passes incremental ownership
        //    checks and reuses the exact same persisted `local-member:<uuid>` and Artifact.
        let (req2, receipt2) = publish_discovered(
            "live-local-scope".into(),
            Vec::new(),
            Some(IncrementalDiscovery::Initial),
        )
        .await;
        assert!(receipt2.is_some());
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req2)
            .await
            .unwrap();
        let art2 = library.get(art1_id.clone()).await.unwrap();
        assert_eq!(
            art2.properties[trove_core::library::catalog::EXTERNAL_ID_PROPERTY],
            member_key
        );

        // 3. Trashing the discovered local member blocks incremental re-import through `LocalSlot`.
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work1_id,
                        artifact_id: art1_id,
                        binding_id: binding1_id,
                        file_id: file1_id.clone(),
                        file: Some(PublicationFile {
                            hash: item_file.hash.clone(),
                            size: item_file.size,
                            media_type: item_file.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "clip.srt".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_330_100_000_i64),
            )
            .await
            .unwrap();
        // Trashing a live local import must also hide its managed source alias marked with `LocalSlot`.
        let visible_parents = platform
            .item_parents(&space, &file1_id, "", 16)
            .await
            .unwrap();
        assert!(
            visible_parents.entries.is_empty(),
            "trashing live discovered local import left visible parent/source alias edges: {:?}",
            visible_parents.entries
        );
        let (_req3, receipt3) = publish_discovered(
            "live-local-scope-after-trash".into(),
            companion_meta,
            Some(IncrementalDiscovery::Initial),
        )
        .await;
        assert!(
            receipt3.is_none(),
            "trashing a discovered local member must block incremental re-import, got {receipt3:?}"
        );

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn local_observation_allows_4kib_sanitized_clues_and_rejects_tampered_hash_or_unknown_keys()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("local-observation-unit.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "local-obs-unit-ws";
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        let sidecar_bytes = b"<movie><title>Sample Movie</title></movie>";
        let sidecar_path = dir.path().join("clip.nfo");
        std::fs::write(&sidecar_path, sidecar_bytes).unwrap();
        let manifest = files.import_file(&sidecar_path).await.unwrap();
        let sidecar_file = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "application/xml".into(),
        };

        // 1. Valid payload up to 4 KiB (larger than the old 1024-byte cap).
        let long_desc = "a".repeat(1600);
        let valid_payload = serde_json::to_vec(&serde_json::json!({
            "companion": "metadata",
            "local_observation": {
                "schema_version": 1,
                "sidecar_format": "nfo",
                "sidecar_blake3": manifest.hash,
                "media_revision": "rev-1",
                "source_urls": ["https://archive.example/works/42"],
                "download_client": "example-downloader",
                "downloaded_ms": 1_765_000_000_000_i64,
                "title": "Sample Movie",
                "description": long_desc,
                "authors": ["Creator One"]
            }
        }))
        .unwrap();
        assert!(valid_payload.len() > 1024 && valid_payload.len() <= MAX_LOCAL_COMPANION_BYTES);
        let parsed = parse_local_public_metadata(&valid_payload).unwrap();
        let LocalPublicMetadataInput::Discovered {
            companion: Some(LocalCompanionRole::Metadata),
            observation: Some(obs),
        } = parsed
        else {
            panic!("expected discovered companion + local_observation");
        };
        verify_local_observation_companion_hash(&obs, &manifest.hash).unwrap();

        // 2. Tampered sidecar_blake3 must fail closed.
        let tampered_hash = "0".repeat(64);
        assert_ne!(tampered_hash, manifest.hash);
        let tampered_payload = serde_json::to_vec(&serde_json::json!({
            "companion": "metadata",
            "local_observation": {
                "schema_version": 1,
                "sidecar_format": "nfo",
                "sidecar_blake3": tampered_hash
            }
        }))
        .unwrap();
        let tampered_source = SourceTarget {
            id: "local:v1:abc:clip.nfo".into(),
            name: "clip.nfo".into(),
            version: "v1".into(),
            size: Some(manifest.size),
            directory: false,
            public_metadata: tampered_payload,
        };
        let err = resolve_target_publication_live(
            &store,
            workspace,
            "weft.local-import",
            None,
            &tampered_source,
            &sidecar_file,
            None,
        )
        .await
        .err()
        .expect("tampered sidecar_blake3 must be rejected");
        assert!(is_terminal_projection_error(&err));

        // 3. Unknown top-level keys, unknown nested keys, >4 KiB, and signed URLs fail closed.
        let oversized = serde_json::to_vec(&serde_json::json!({
            "local_observation": {
                "schema_version": 1,
                "description": "x".repeat(4200)
            }
        }))
        .unwrap();
        assert!(oversized.len() > MAX_LOCAL_COMPANION_BYTES);
        for bad in [
            oversized,
            serde_json::to_vec(&serde_json::json!({
                "local_observation": {
                    "schema_version": 1,
                    "sidecar_format": "nfo"
                },
                "unexpected_top_key": true
            }))
            .unwrap(),
            serde_json::to_vec(&serde_json::json!({
                "local_observation": {
                    "schema_version": 1,
                    "sidecar_format": "nfo",
                    "raw_xattr": "forbidden"
                }
            }))
            .unwrap(),
            serde_json::to_vec(&serde_json::json!({
                "local_observation": {
                    "schema_version": 1,
                    "source_urls": ["https://cdn.example/video.mp4?token=secret&expires=9999999"]
                }
            }))
            .unwrap(),
        ] {
            let err = parse_local_public_metadata(&bad)
                .expect_err("invalid local_observation must fail closed");
            assert!(is_terminal_projection_error(&err));
        }

        // 4. Valid live resolution attaches LocalPromotionEvidence and work ext clues.
        let valid_source = SourceTarget {
            id: "local:v1:abc:valid-clip.nfo".into(),
            name: "clip.nfo".into(),
            version: "v1".into(),
            size: Some(manifest.size),
            directory: false,
            public_metadata: valid_payload,
        };
        let (provider, metadata) = resolve_target_publication_live(
            &store,
            workspace,
            "weft.local-import",
            None,
            &valid_source,
            &sidecar_file,
            None,
        )
        .await
        .unwrap();
        assert_eq!(provider, "weft.local-import");
        let file_id = library
            .apply(
                id(),
                None,
                vec![trove_core::library::ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: trove_core::library::ItemContentKind::File,
                    types: Vec::new(),
                    title: "clip.nfo".into(),
                    properties: Default::default(),
                    file: Some(sidecar_file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["f"]
            .clone();
        library
            .catalog()
            .project_metadata(
                provider,
                PublishedFile {
                    item_id: &file_id,
                    file: Some(&sidecar_file),
                    ..PublishedFile::default()
                },
                &metadata,
            )
            .await
            .unwrap();
        let works = library.catalog().works_for_file(&file_id).await.unwrap();
        assert_eq!(works.len(), 1);
        let work = &works[0];
        assert_eq!(
            work.properties[facts::SOURCE_URL],
            "https://archive.example/works/42"
        );
        assert_eq!(work.properties[facts::SOURCE_HOST], "archive.example");
        assert_eq!(
            work.properties[facts::EXT_PROPERTY]["local_observation"]["sidecar_blake3"],
            manifest.hash
        );
        assert_eq!(
            work.properties[facts::EXT_PROPERTY]["local_observation"]["download_client"],
            "example-downloader"
        );
        assert_eq!(
            work.properties[facts::EXT_PROPERTY]["local_observation"]["sidecar_verified"],
            true
        );

        // 5. Non-companion media item carrying an unverified `sidecar_blake3` MUST NOT
        //    persist `sidecar_blake3` into `trove:ext.local_observation` (P1-3).
        let unverified_media_payload = serde_json::to_vec(&serde_json::json!({
            "local_observation": {
                "schema_version": 1,
                "sidecar_format": "nfo",
                "sidecar_blake3": manifest.hash,
                "source_urls": ["https://provider-a.example/works/555"]
            }
        }))
        .unwrap();
        let media_source = SourceTarget {
            id: "local:v1:abc:media-only.mp4".into(),
            name: "media-only.mp4".into(),
            version: "v1".into(),
            size: Some(128),
            directory: false,
            public_metadata: unverified_media_payload,
        };
        let media_file = ItemFile {
            hash: blake3::hash(b"media-bytes").to_hex().to_string(),
            size: 128,
            media_type: "video/mp4".into(),
        };
        let (_, media_meta) = resolve_target_publication_live(
            &store,
            workspace,
            "weft.local-import",
            None,
            &media_source,
            &media_file,
            None,
        )
        .await
        .unwrap();
        let media_file_id = library
            .apply(
                id(),
                None,
                vec![trove_core::library::ItemMutation::Create {
                    temp_id: "fm".into(),
                    kind: trove_core::library::ItemContentKind::File,
                    types: Vec::new(),
                    title: "media-only.mp4".into(),
                    properties: Default::default(),
                    file: Some(media_file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["fm"]
            .clone();
        library
            .catalog()
            .project_metadata(
                "weft.local-import",
                PublishedFile {
                    item_id: &media_file_id,
                    file: Some(&media_file),
                    ..PublishedFile::default()
                },
                &media_meta,
            )
            .await
            .unwrap();
        let media_works = library
            .catalog()
            .works_for_file(&media_file_id)
            .await
            .unwrap();
        assert_eq!(media_works.len(), 1);
        let media_obs = &media_works[0].properties[facts::EXT_PROPERTY]["local_observation"];
        assert!(
            media_obs.get("sidecar_blake3").is_none(),
            "unverified non-companion media must NOT persist sidecar_blake3: {media_obs:?}"
        );
        assert_eq!(
            media_obs["source_urls"],
            serde_json::json!(["https://provider-a.example/works/555"])
        );

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    fn work_media_metadata(provider: &str, work_id: &str, media_id: &str, name: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": provider, "value": work_id },
                "title": format!("Title {work_id}")
            },
            "media": {
                "external_id": { "namespace": provider, "value": media_id },
                "name": name,
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn catalog_init_coalesces_observe_handoff_into_drain_with_retry_without_duplicate_init() {
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("init-handoff.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "ws-observe-handoff";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();

        // Publish a real 2-target job WITHOUT pre-initializing the Catalog.
        let path1 = dir.path().join("h1.mp4");
        let path2 = dir.path().join("h2.mp4");
        std::fs::write(&path1, b"handoff-video-one").unwrap();
        std::fs::write(&path2, b"handoff-video-two").unwrap();
        let m1 = files.import_file(&path1).await.unwrap();
        let m2 = files.import_file(&path2).await.unwrap();
        let f1 = ItemFile {
            hash: m1.hash,
            size: m1.size,
            media_type: "video/mp4".into(),
        };
        let f2 = ItemFile {
            hash: m2.hash,
            size: m2.size,
            media_type: "video/mp4".into(),
        };
        let meta1 = work_media_metadata("trove.alpha", "work:h1", "media:h1", "h1.mp4");
        let meta2 = work_media_metadata("trove.alpha", "work:h2", "media:h2", "h2.mp4");

        let request = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: format!("scope-{}", id()),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "root:handoff".into(),
            incremental: None,
            expected_root: None,
            name: "handoff-root".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "worker", 60_000)
            .await
            .unwrap();
        let root = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "root:handoff".into(),
                    name: "handoff-root".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &root.key).await.unwrap();
        jobs.prepare(&claim, &root.key, None).await.unwrap();
        publish_job_target(&platform, &claim, &root.key)
            .await
            .unwrap();
        let children = jobs
            .record_page(
                &claim,
                &root.key,
                &[],
                DiscoveryPage {
                    targets: &[
                        SourceTarget {
                            id: "item:h1".into(),
                            name: "h1.mp4".into(),
                            version: "v1".into(),
                            size: Some(f1.size),
                            directory: false,
                            public_metadata: meta1,
                        },
                        SourceTarget {
                            id: "item:h2".into(),
                            name: "h2.mp4".into(),
                            version: "v1".into(),
                            size: Some(f2.size),
                            directory: false,
                            public_metadata: meta2,
                        },
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut published_file_ids = Vec::new();
        for (target, file) in children.iter().zip([&f1, &f2]) {
            let stage = format!("{}.part", id());
            jobs.pin_publication(&claim, &target.key).await.unwrap();
            jobs.start_staging(&claim, &target.key, &stage)
                .await
                .unwrap();
            jobs.progress(&claim, &target.key, &stage, file.size)
                .await
                .unwrap();
            jobs.prepare(&claim, &target.key, Some(file.clone()))
                .await
                .unwrap();
            jobs.sealed(&claim, &target.key, &file.hash, file.size)
                .await
                .unwrap();
            let receipt = publish_job_target(&platform, &claim, &target.key)
                .await
                .unwrap();
            published_file_ids.push(receipt.object.item_id);
        }
        jobs.complete(&claim).await.unwrap();

        // Pause the single-flight init deterministically so `observe` drops its `drain`
        // future mid-flight when `complete` resolves, and settlement coalesces onto it.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let entered_tx = Arc::new(std::sync::Mutex::new(Some(entered_tx)));
        let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
        store
            .catalog_init
            .set_flight_hook(Some(Arc::new(move |_ws| {
                let entered_tx = Arc::clone(&entered_tx);
                let release_rx = Arc::clone(&release_rx);
                Box::pin(async move {
                    if let Some(tx) = entered_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let rx = release_rx.lock().await.take();
                    if let Some(rx) = rx {
                        let _ = rx.await;
                    }
                })
            })));

        let (record, transfer) = jobs.query_with_transfer(&request.key).await.unwrap();
        let progress_state =
            crate::runtime::progress::ProgressState::new(&request.key, &store.node_id);
        progress_state.restore(&record, &transfer);
        let progress_stream = progress_state.consumer();
        let (complete_tx, complete_rx) = tokio::sync::oneshot::channel::<()>();

        let mut publications = Publications::new(&store, &platform, None);
        let obs_lib = Library::local(owner.clone(), workspace);
        let obs_jobs = JobStore::new(&platform);
        let obs_req = request.clone();
        let observe_task = tokio::spawn(async move {
            publications
                .observe(
                    progress_stream,
                    async move {
                        let _ = complete_rx.await;
                    },
                    &obs_lib,
                    &obs_jobs,
                    &obs_req,
                )
                .await;
            publications
        });

        // Wait until `observe` has started the single-flight Catalog init.
        entered_rx.await.unwrap();
        assert_eq!(store.catalog_init.in_flight_count(), 1);

        // Resolve `complete`: `observe` drops `self.drain` without cancelling single-flight.
        complete_tx.send(()).unwrap();
        let mut publications = observe_task.await.unwrap();
        assert!(
            !publications.initialized,
            "observe dropped drain before init completed"
        );
        assert_eq!(store.catalog_init.in_flight_count(), 1);

        // Immediately run settlement `drain_with_retry` and prove it coalesces onto the
        // exact same in-flight init instead of launching a second scan.
        let waiter_notify = store.catalog_init.waiter_attached_notify();
        let attached = waiter_notify.notified();
        tokio::pin!(attached);

        let settle_lib = Library::local(owner.clone(), workspace);
        let settle_jobs = JobStore::new(&platform);
        let settle_req = request.clone();
        let shutdown = CancellationToken::new();
        let settle_task = tokio::spawn(async move {
            publications
                .drain_with_retry(&settle_lib, &settle_jobs, &settle_req, &shutdown)
                .await
                .unwrap();
            publications
        });

        attached.await;
        assert_eq!(
            store
                .catalog_init
                .metrics
                .coalesced_waits
                .load(Ordering::SeqCst),
            1
        );

        // Release the single-flight init and confirm full projection without misses/duplicates.
        release_tx.send(()).unwrap();
        let publications = settle_task.await.unwrap();
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            1,
            "observe + drain_with_retry must execute Catalog::initialize_verified exactly ONCE"
        );
        assert_eq!(publications.confirmed_projected(), 2);
        assert!(
            jobs.pending_projections(&request.key, "", 16)
                .await
                .unwrap()
                .is_empty()
        );
        for (work_ext, file_id) in [
            ("work:h1", &published_file_ids[0]),
            ("work:h2", &published_file_ids[1]),
        ] {
            let found = library
                .catalog()
                .lookup(
                    Some(WORK_TYPE.into()),
                    ExternalId {
                        namespace: "trove.alpha".into(),
                        value: work_ext.into(),
                    },
                    String::new(),
                    4,
                )
                .await
                .unwrap();
            assert_eq!(found.entries.len(), 1);
            let works = library.catalog().works_for_file(file_id).await.unwrap();
            assert_eq!(works.len(), 1);
            assert_eq!(works[0].summary.id, found.entries[0].item.id);
        }

        // Subsequent job in the same workspace reuses the cached/summary-advanced init
        // with ZERO additional full catalog initializations.
        store.catalog_init.set_flight_hook(None);
        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &space,
        };
        let (job2, file3) = harness
            .publish(
                "trove.alpha",
                "item:h3",
                "h3.mp4",
                b"handoff-video-three",
                work_media_metadata("trove.alpha", "work:h3", "media:h3", "h3.mp4"),
            )
            .await;
        let mut consumer = Publications::new(&store, &platform, None);
        let stopped = CancellationToken::new();
        stopped.cancel();
        assert!(matches!(
            consumer
                .drain_after_execution(&library, &jobs, &job2, &stopped)
                .await,
            Err(ProjectionFailure::Retry(Error::Closed))
        ));
        consumer.drain(&library, &jobs, &job2).await.unwrap();

        // Hold the only SQLite connection until the final drain is in flight.
        // Cancellation now races the empty-page read, not entry to the drain.
        {
            let tx = store.begin().await.unwrap();
            let epoch = CancellationToken::new();
            let mut drain =
                Box::pin(consumer.drain_after_execution(&library, &jobs, &job2, &epoch));
            assert!(futures::poll!(&mut drain).is_pending());
            epoch.cancel();
            tx.rollback().await.unwrap();
            drain.await.unwrap();
        }
        let mut missing = job2.clone();
        missing.key.command_id = id();
        assert!(matches!(
            consumer
                .drain_after_execution(&library, &jobs, &missing, &stopped)
                .await,
            Err(ProjectionFailure::Retry(Error::Job(JobError::NotFound)))
        ));
        drop(consumer);
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            1,
            "second job must reuse verified catalog init via summary advance"
        );
        assert!(
            store
                .catalog_init
                .metrics
                .summary_advances
                .load(Ordering::SeqCst)
                >= 1
        );
        assert_eq!(
            library
                .catalog()
                .works_for_file(&file3)
                .await
                .unwrap()
                .len(),
            1
        );

        store.shutdown_catalog_inits().await;
        assert_eq!(store.catalog_init.active_task_count(), 0);
        assert_eq!(store.catalog_init.in_flight_count(), 0);

        drop((publications, library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn catalog_init_invalidates_on_definition_change_and_rejects_incompatible_schema_before_write()
     {
        use std::sync::atomic::Ordering;
        use trove_core::library::{
            ItemFilter, ItemMutation, ItemReadVersion, ItemRef, catalog::FILE_TYPE,
        };
        use weft_core::items::{
            ItemPropertyDefinition, ItemPropertyMutation, ItemPropertyValue, ItemSchemaCardinality,
            ItemSchemaValueType, PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
            schema::SchemaSet,
        };

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("init-def-change.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);

        let workspace = "ws-def-change";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &space,
        };

        // 1. Initial job initializes and caches the workspace.
        let (job1, _) = harness
            .publish(
                "trove.alpha",
                "t1",
                "v1.mp4",
                b"def-change-1",
                work_media_metadata("trove.alpha", "work:d1", "media:d1", "v1.mp4"),
            )
            .await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &job1)
            .await
            .unwrap();
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            1
        );
        assert!(store.catalog_init.cached_version(workspace).is_some());

        // 2. Non-definition write (job 2) advances via summary without re-initializing.
        let (job2, _) = harness
            .publish(
                "trove.alpha",
                "t2",
                "v2.mp4",
                b"def-change-2",
                work_media_metadata("trove.alpha", "work:d2", "media:d2", "v2.mp4"),
            )
            .await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &job2)
            .await
            .unwrap();
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            1
        );

        // 3. Compatible definition change sets `definitions_changed = true` -> invalidates
        //    cache and re-verifies on job 3.
        let mut compat = SchemaSet::new("fixture:compat-prop:v1");
        compat.property(
            "fixture:compat_prop",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            false,
        );
        library
            .apply(
                "fixture:compat-prop:v1".into(),
                None,
                compat.mutations().unwrap(),
            )
            .await
            .unwrap();
        let (job3, _) = harness
            .publish(
                "trove.alpha",
                "t3",
                "v3.mp4",
                b"def-change-3",
                work_media_metadata("trove.alpha", "work:d3", "media:d3", "v3.mp4"),
            )
            .await;
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &job3)
            .await
            .unwrap();
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            2
        );

        // 4. Injecting retired relation `trove:file` invalidates cached init and rejects
        //    with FailedPrecondition BEFORE any projection write occurs.
        let mut retired = SchemaSet::new("fixture:retired-rel:v1");
        retired.relation(
            trove_core::library::catalog::WORK_FILE_RELATION,
            &[WORK_TYPE],
            &[FILE_TYPE],
            ItemSchemaCardinality::Many,
        );
        library
            .apply(
                "fixture:retired-rel:v1".into(),
                None,
                retired.mutations().unwrap(),
            )
            .await
            .unwrap();
        let (job4, _) = harness
            .publish(
                "trove.alpha",
                "t4",
                "v4.mp4",
                b"def-change-4",
                work_media_metadata("trove.alpha", "work:d4", "media:d4", "v4.mp4"),
            )
            .await;
        let version_before = ItemReadVersion::from(&library.state().await.unwrap());
        let err = Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &job4)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ProjectionFailure::Retry(Error::Catalog(ref connect))
                    if connect.code == connectrpc::ErrorCode::FailedPrecondition
            ),
            "retired relation must fail closed with FailedPrecondition: {err:?}"
        );
        assert_eq!(
            ItemReadVersion::from(&library.state().await.unwrap()),
            version_before,
            "incompatible schema must reject before any Catalog write"
        );
        assert!(
            !jobs
                .pending_projections(&job4.key, "", 8)
                .await
                .unwrap()
                .is_empty(),
            "rejected job target must stay unprojected"
        );
        assert!(
            store.catalog_init.cached_version(workspace).is_none(),
            "failed verification must clear cached version"
        );

        // 5. Tampering with an existing Catalog v4 property definition in a cached
        //    workspace also invalidates cache and rejects with FailedPrecondition.
        let tampered_ws = "ws-tampered-schema";
        let tampered_lib = Library::local(owner.clone(), tampered_ws);
        let tampered_space = tampered_lib.space();
        let tampered_harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &tampered_space,
        };
        let (tjob1, _) = tampered_harness
            .publish(
                "trove.alpha",
                "tt1",
                "tv1.mp4",
                b"tamper-1",
                work_media_metadata("trove.alpha", "work:t1", "media:t1", "tv1.mp4"),
            )
            .await;
        Publications::new(&store, &platform, None)
            .drain(&tampered_lib, &jobs, &tjob1)
            .await
            .unwrap();
        assert!(store.catalog_init.cached_version(tampered_ws).is_some());

        let prop_pages = tampered_lib
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![PROPERTY_SCHEMA_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                128,
            )
            .await
            .unwrap();
        let mut source_provider_item = None;
        for entry in prop_pages.entries {
            let item = tampered_lib.get(entry.item.id).await.unwrap();
            if item.properties[SCHEMA_DEFINITION_PROPERTY]["name"] == facts::SOURCE_PROVIDER {
                source_provider_item = Some(item.summary.id);
                break;
            }
        }
        let prop_id = source_provider_item.expect("source_provider schema item exists");
        let tampered_def = serde_json::to_value(ItemPropertyDefinition {
            name: facts::SOURCE_PROVIDER.into(),
            value_type: ItemSchemaValueType::String,
            cardinality: ItemSchemaCardinality::One,
            ref_types: Vec::new(),
            value_index: false,
        })
        .unwrap();
        tampered_lib
            .apply(
                "fixture:tamper-source-provider".into(),
                None,
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id(prop_id),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SCHEMA_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(tampered_def),
                    }],
                }],
            )
            .await
            .unwrap();

        let (tjob2, _) = tampered_harness
            .publish(
                "trove.alpha",
                "tt2",
                "tv2.mp4",
                b"tamper-2",
                work_media_metadata("trove.alpha", "work:t2", "media:t2", "tv2.mp4"),
            )
            .await;
        let tampered_before = ItemReadVersion::from(&tampered_lib.state().await.unwrap());
        let tampered_err = Publications::new(&store, &platform, None)
            .drain(&tampered_lib, &jobs, &tjob2)
            .await
            .unwrap_err();
        assert!(
            matches!(
                tampered_err,
                ProjectionFailure::Retry(Error::Catalog(ref connect))
                    if connect.code == connectrpc::ErrorCode::FailedPrecondition
            ),
            "tampered schema must fail closed with FailedPrecondition: {tampered_err:?}"
        );
        assert_eq!(
            ItemReadVersion::from(&tampered_lib.state().await.unwrap()),
            tampered_before
        );
        assert!(store.catalog_init.cached_version(tampered_ws).is_none());

        store.shutdown_catalog_inits().await;
        drop((library, tampered_lib, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn catalog_init_coalesces_concurrent_callers_in_same_workspace_and_isolates_distinct_workspaces()
     {
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("init-coalesce.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);

        let shared_ws = "ws-coalesce-shared";
        let other_ws = "ws-coalesce-other";
        let shared_lib = Library::local(owner.clone(), shared_ws);
        let other_lib = Library::local(owner.clone(), other_ws);
        let shared_space = shared_lib.space();

        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &shared_space,
        };
        let mut published_jobs = Vec::new();
        for idx in 0..3 {
            let (job, file_id) = harness
                .publish(
                    "trove.alpha",
                    &format!("ct-{idx}"),
                    &format!("c{idx}.mp4"),
                    format!("coalesce-bytes-{idx}").as_bytes(),
                    work_media_metadata(
                        "trove.alpha",
                        &format!("work:c{idx}"),
                        &format!("media:c{idx}"),
                        &format!("c{idx}.mp4"),
                    ),
                )
                .await;
            published_jobs.push((job, file_id));
        }

        // Pause only `shared_ws` in flight so `other_ws` can run independently while
        // all 6 concurrent `shared_ws` callers coalesce deterministically.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let entered_tx = Arc::new(std::sync::Mutex::new(Some(entered_tx)));
        let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
        store.catalog_init.set_flight_hook(Some(Arc::new(move |ws| {
            let entered_tx = Arc::clone(&entered_tx);
            let release_rx = Arc::clone(&release_rx);
            Box::pin(async move {
                if ws != shared_ws {
                    return;
                }
                if let Some(tx) = entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let rx = release_rx.lock().await.take();
                if let Some(rx) = rx {
                    let _ = rx.await;
                }
            })
        })));

        let mut handles = Vec::new();
        let proj_lock = Arc::new(tokio::sync::Mutex::new(()));
        for (job, _) in &published_jobs {
            let s = store.clone();
            let p = platform.clone();
            let l = Library::local(owner.clone(), shared_ws);
            let j = JobStore::new(&platform);
            let req = job.clone();
            let lock = Arc::clone(&proj_lock);
            handles.push(tokio::spawn(async move {
                Publications::new(&s, &p, None)
                    .with_projection_lock(lock)
                    .drain(&l, &j, &req)
                    .await
                    .map_err(|e| format!("{e:?}"))
            }));
        }
        for initiator in ["discovery_watch", "paid_sync", "ensure_subscription"] {
            let s = store.clone();
            let p = platform.clone();
            let l = Library::local(owner.clone(), shared_ws);
            handles.push(tokio::spawn(async move {
                s.ensure_catalog_initialized_with_platform(&l, Some(p.as_ref()), initiator)
                    .await
                    .map_err(|e| format!("{e:?}"))
            }));
        }

        entered_rx.await.unwrap();
        let waiter_notify = store.catalog_init.waiter_attached_notify();
        loop {
            let notified = waiter_notify.notified();
            tokio::pin!(notified);
            if store
                .catalog_init
                .metrics
                .coalesced_waits
                .load(Ordering::SeqCst)
                == 5
            {
                break;
            }
            notified.await;
        }

        // Distinct workspace initializes cleanly without blocking on `shared_ws`.
        store
            .ensure_catalog_initialized_with_platform(&other_lib, Some(platform.as_ref()), "other")
            .await
            .unwrap();
        assert!(store.catalog_init.cached_version(other_ws).is_some());

        // Release `shared_ws` and verify all 6 callers succeed with only 1 full init for `shared_ws`.
        release_tx.send(()).unwrap();
        for handle in handles {
            handle.await.unwrap().unwrap();
        }
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            2,
            "6 concurrent shared_ws callers + 1 other_ws caller must run exactly 2 full inits"
        );
        assert_eq!(
            store
                .catalog_init
                .metrics
                .coalesced_waits
                .load(Ordering::SeqCst),
            5
        );
        for (job, file_id) in &published_jobs {
            assert!(
                jobs.pending_projections(&job.key, "", 8)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                shared_lib
                    .catalog()
                    .works_for_file(file_id)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }

        store.shutdown_catalog_inits().await;
        drop((shared_lib, other_lib, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn catalog_init_never_caches_failed_fenced_or_cancelled_attempts_and_recovers() {
        use trove_core::library::catalog::FILE_TYPE;
        use weft_core::items::{ItemMutation, ItemRef, ItemSchemaCardinality, schema::SchemaSet};
        use weft_storage::WriterFence;

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("init-failure.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);

        // 1. Fenced Active stale epoch: Publications::drain must map FailedPrecondition to
        //    Error::Fenced, NEVER cache the failure, and recover once fence matches epoch.
        let fence_ws = "ws-fenced-init";
        let fence_lib = Library::local(owner.clone(), fence_ws);
        let fence_space = fence_lib.space();
        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &fence_space,
        };
        let (fenced_job, fenced_file) = harness
            .publish(
                "trove.alpha",
                "ft-1",
                "f1.mp4",
                b"fenced-video",
                work_media_metadata("trove.alpha", "work:f1", "media:f1", "f1.mp4"),
            )
            .await;

        let epoch1 = platform.promote_writer_epoch(None, "host-a").await.unwrap();
        let peer_platform = weft_storage::Store::open(&url).await.unwrap();
        let epoch2 = peer_platform
            .promote_writer_epoch(Some(epoch1), "host-b")
            .await
            .unwrap();
        peer_platform.close().await.unwrap();

        let stale_fence = WriterFence::Active {
            epoch: epoch1,
            holder_id: "host-a".into(),
        };
        platform.set_writer_fence(stale_fence.clone());
        store.set_writer_fence(stale_fence.clone());
        owner
            .storage(move |s| {
                Box::pin(async move {
                    s.set_writer_fence(stale_fence);
                    Ok(())
                })
            })
            .await
            .unwrap();

        let fenced_err = Publications::new(&store, &platform, None)
            .drain(&fence_lib, &jobs, &fenced_job)
            .await
            .unwrap_err();
        assert!(
            matches!(fenced_err, ProjectionFailure::Retry(Error::Fenced)),
            "stale active writer epoch must map FailedPrecondition to Error::Fenced: {fenced_err:?}"
        );
        assert!(store.catalog_init.cached_version(fence_ws).is_none());
        assert_eq!(store.catalog_init.in_flight_count(), 0);

        // Update fence to active epoch2 -> subsequent drain initializes and projects cleanly.
        let live_fence = WriterFence::Active {
            epoch: epoch2,
            holder_id: "host-b".into(),
        };
        platform.set_writer_fence(live_fence.clone());
        store.set_writer_fence(live_fence.clone());
        owner
            .storage(move |s| {
                Box::pin(async move {
                    s.set_writer_fence(live_fence);
                    Ok(())
                })
            })
            .await
            .unwrap();

        Publications::new(&store, &platform, None)
            .drain(&fence_lib, &jobs, &fenced_job)
            .await
            .unwrap();
        assert!(store.catalog_init.cached_version(fence_ws).is_some());
        assert_eq!(
            fence_lib
                .catalog()
                .works_for_file(&fenced_file)
                .await
                .unwrap()
                .len(),
            1
        );

        // 2. Incompatible schema failure is never cached; after cleanup, init succeeds.
        let repair_ws = "ws-repair-init";
        let repair_lib = Library::local(owner.clone(), repair_ws);
        let mut retired = SchemaSet::new("fixture:retired-before-init:v1");
        retired.relation(
            trove_core::library::catalog::WORK_FILE_RELATION,
            &[WORK_TYPE],
            &[FILE_TYPE],
            ItemSchemaCardinality::Many,
        );
        let applied = repair_lib
            .apply(
                "fixture:retired-before-init:v1".into(),
                None,
                retired.mutations().unwrap(),
            )
            .await
            .unwrap();
        let retired_item_id = applied.created_items.values().next().unwrap().clone();
        let err = store
            .ensure_catalog_initialized(&repair_lib, "repair_test")
            .await
            .unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::FailedPrecondition);
        assert!(store.catalog_init.cached_version(repair_ws).is_none());

        repair_lib
            .apply(
                "fixture:delete-retired-rel:v1".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(retired_item_id),
                }],
            )
            .await
            .unwrap();
        store
            .ensure_catalog_initialized(&repair_lib, "repair_test")
            .await
            .unwrap();
        assert!(store.catalog_init.cached_version(repair_ws).is_some());

        // 3. In-flight cancellation via reset_catalog_inits (demote/handoff) never caches
        //    and lets the next generation initialize cleanly.
        let cancel_ws = "ws-cancel-init";
        let cancel_lib = Library::local(owner.clone(), cancel_ws);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (_never_release_tx, never_release_rx) = tokio::sync::oneshot::channel::<()>();
        let entered_tx = Arc::new(std::sync::Mutex::new(Some(entered_tx)));
        let never_release_rx = Arc::new(tokio::sync::Mutex::new(Some(never_release_rx)));
        store
            .catalog_init
            .set_flight_hook(Some(Arc::new(move |_ws| {
                let entered_tx = Arc::clone(&entered_tx);
                let never_release_rx = Arc::clone(&never_release_rx);
                Box::pin(async move {
                    if let Some(tx) = entered_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let rx = never_release_rx.lock().await.take();
                    if let Some(rx) = rx {
                        let _ = rx.await;
                    }
                })
            })));

        let s = store.clone();
        let l = Library::local(owner.clone(), cancel_ws);
        let waiter =
            tokio::spawn(async move { s.ensure_catalog_initialized(&l, "cancel_test").await });
        entered_rx.await.unwrap();

        store.reset_catalog_inits().await;
        let canceled = waiter.await.unwrap().unwrap_err();
        assert_eq!(canceled.code, connectrpc::ErrorCode::Canceled);
        assert!(store.catalog_init.cached_version(cancel_ws).is_none());
        assert_eq!(store.catalog_init.active_task_count(), 0);
        assert_eq!(store.catalog_init.in_flight_count(), 0);

        store.catalog_init.set_flight_hook(None);
        store
            .ensure_catalog_initialized(&cancel_lib, "cancel_recover")
            .await
            .unwrap();
        assert!(store.catalog_init.cached_version(cancel_ws).is_some());

        store.shutdown_catalog_inits().await;
        drop((fence_lib, repair_lib, cancel_lib, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn catalog_init_shutdown_drains_in_flight_tasks_cleanly_with_zero_leaks() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("init-shutdown.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);

        // Hold both in-flight tasks indefinitely so only coordinator shutdown can cancel them.
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        store.catalog_init.set_flight_hook(Some(Arc::new(move |ws| {
            let entered_tx = entered_tx.clone();
            Box::pin(async move {
                let _ = entered_tx.send(ws);
                futures::future::pending::<()>().await;
            })
        })));

        // Task A: active waiter kept alive through shutdown.
        let store_a = store.clone();
        let lib_a = Library::local(owner.clone(), "ws-shutdown-a");
        let waiter_a =
            tokio::spawn(
                async move { store_a.ensure_catalog_initialized(&lib_a, "waiter_a").await },
            );

        // Task B: waiter dropped immediately after flight starts (orphaned observe flight).
        let store_b = store.clone();
        let lib_b = Library::local(owner.clone(), "ws-shutdown-b");
        let (drop_b_tx, drop_b_rx) = tokio::sync::oneshot::channel::<()>();
        let waiter_b = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = drop_b_rx => {}
                _ = store_b.ensure_catalog_initialized(&lib_b, "waiter_b") => {}
            }
        });

        let mut entered = BTreeSet::new();
        while entered.len() < 2 {
            entered.insert(entered_rx.recv().await.unwrap());
        }
        assert_eq!(store.catalog_init.active_task_count(), 2);
        assert_eq!(store.catalog_init.in_flight_count(), 2);

        // Drop waiter B while its single-flight task stays active.
        drop_b_tx.send(()).unwrap();
        waiter_b.await.unwrap();
        assert_eq!(store.catalog_init.active_task_count(), 2);

        // Shutdown must cancel and drain BOTH tasks (active waiter + orphaned flight) cleanly.
        store.shutdown_catalog_inits().await;
        let err_a = waiter_a.await.unwrap().unwrap_err();
        assert_eq!(err_a.code, connectrpc::ErrorCode::Canceled);
        assert_eq!(store.catalog_init.active_task_count(), 0);
        assert_eq!(store.catalog_init.in_flight_count(), 0);
        assert!(store.catalog_init.cached_version("ws-shutdown-a").is_none());
        assert!(store.catalog_init.cached_version("ws-shutdown-b").is_none());

        // Post-shutdown calls fail immediately without spawning any tasks.
        let lib_post = Library::local(owner.clone(), "ws-shutdown-a");
        let post_err = store
            .ensure_catalog_initialized(&lib_post, "post_shutdown")
            .await
            .unwrap_err();
        assert_eq!(post_err.code, connectrpc::ErrorCode::Canceled);
        assert_eq!(store.catalog_init.active_task_count(), 0);

        drop((lib_post, store));
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn catalog_init_joiner_rechecks_freshness_and_rejects_post_flight_incompatible_schema() {
        use std::sync::atomic::Ordering;
        use trove_core::library::{
            ItemReadVersion,
            catalog::{FILE_TYPE, Record, WORK_FILE_RELATION, WORK_TYPE},
        };
        use weft_core::items::{ItemSchemaCardinality, schema::SchemaSet};

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("init-p1-2.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);

        // Case 1: Incompatible definition committed AFTER Flight A verified `v1`
        // but BEFORE Caller B joined Flight A -> Caller B MUST re-verify and fail
        // closed with `FailedPrecondition`.
        let ws_incompat = "ws-p1-2-incompat";
        let (post_entered_tx, post_entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (post_release_tx, post_release_rx) = tokio::sync::oneshot::channel::<()>();
        let post_entered_tx = Arc::new(std::sync::Mutex::new(Some(post_entered_tx)));
        let post_release_rx = Arc::new(tokio::sync::Mutex::new(Some(post_release_rx)));
        store
            .catalog_init
            .set_post_init_hook(Some(Arc::new(move |ws| {
                let post_entered_tx = Arc::clone(&post_entered_tx);
                let post_release_rx = Arc::clone(&post_release_rx);
                Box::pin(async move {
                    if ws != ws_incompat {
                        return;
                    }
                    if let Some(tx) = post_entered_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let rx = post_release_rx.lock().await.take();
                    if let Some(rx) = rx {
                        let _ = rx.await;
                    }
                })
            })));

        let s_a = store.clone();
        let p_a = platform.clone();
        let l_a = Library::local(owner.clone(), ws_incompat);
        let caller_a = tokio::spawn(async move {
            s_a.ensure_catalog_initialized_with_platform(&l_a, Some(p_a.as_ref()), "caller_a")
                .await
        });

        // Wait until Flight A has completed `initialize_verified()` at `v1` and is paused
        // before releasing its in-flight slot.
        post_entered_rx.await.unwrap();
        assert_eq!(store.catalog_init.in_flight_count(), 1);

        // Commit an incompatible retired relation (`trove:file`) at `v2 > v1`.
        let writer_lib = Library::local(owner.clone(), ws_incompat);
        let mut retired = SchemaSet::new("fixture:p1-2-retired:v1");
        retired.relation(
            WORK_FILE_RELATION,
            &[WORK_TYPE],
            &[FILE_TYPE],
            ItemSchemaCardinality::Many,
        );
        writer_lib
            .apply(
                "fixture:p1-2-retired:v1".into(),
                None,
                retired.mutations().unwrap(),
            )
            .await
            .unwrap();

        // Clear post-init hook so Caller B's re-verification flight does not pause.
        store.catalog_init.set_post_init_hook(None);

        let waiter_notify = store.catalog_init.waiter_attached_notify();
        let attached = waiter_notify.notified();
        tokio::pin!(attached);

        let s_b = store.clone();
        let p_b = platform.clone();
        let l_b = Library::local(owner.clone(), ws_incompat);
        let caller_b = tokio::spawn(async move {
            s_b.ensure_catalog_initialized_with_platform(&l_b, Some(p_b.as_ref()), "caller_b")
                .await
        });

        // Prove Caller B joined Flight A while capturing `caller_latest = v2`.
        attached.await;
        assert_eq!(
            store
                .catalog_init
                .metrics
                .coalesced_waits
                .load(Ordering::SeqCst),
            1
        );

        // Release Flight A -> Caller A succeeds for `v1`, while Caller B MUST detect
        // `definitions_changed` between `v1` and `v2`, re-verify, and reject with FailedPrecondition.
        post_release_tx.send(()).unwrap();
        caller_a.await.unwrap().unwrap();
        let err_b = caller_b.await.unwrap().unwrap_err();
        assert_eq!(err_b.code, connectrpc::ErrorCode::FailedPrecondition);
        assert!(store.catalog_init.cached_version(ws_incompat).is_none());
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            2
        );

        // Case 2: Non-definition write committed after Flight A verified `v1` but before
        // Caller B joined -> Caller B proves freshness via summary advance without running
        // a second full Catalog init.
        let ws_compat = "ws-p1-2-compat";
        let (post_entered_tx, post_entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (post_release_tx, post_release_rx) = tokio::sync::oneshot::channel::<()>();
        let post_entered_tx = Arc::new(std::sync::Mutex::new(Some(post_entered_tx)));
        let post_release_rx = Arc::new(tokio::sync::Mutex::new(Some(post_release_rx)));
        store
            .catalog_init
            .set_post_init_hook(Some(Arc::new(move |ws| {
                let post_entered_tx = Arc::clone(&post_entered_tx);
                let post_release_rx = Arc::clone(&post_release_rx);
                Box::pin(async move {
                    if ws != ws_compat {
                        return;
                    }
                    if let Some(tx) = post_entered_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let rx = post_release_rx.lock().await.take();
                    if let Some(rx) = rx {
                        let _ = rx.await;
                    }
                })
            })));

        let s_c1 = store.clone();
        let p_c1 = platform.clone();
        let l_c1 = Library::local(owner.clone(), ws_compat);
        let caller_c1 = tokio::spawn(async move {
            s_c1.ensure_catalog_initialized_with_platform(&l_c1, Some(p_c1.as_ref()), "caller_c1")
                .await
        });
        post_entered_rx.await.unwrap();

        let compat_writer = Library::local(owner.clone(), ws_compat);
        compat_writer
            .catalog()
            .create(
                "p1-2-non-def-work".into(),
                Record {
                    type_id: WORK_TYPE.into(),
                    title: "Non-definition write".into(),
                    external_id: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap();
        let after_non_def = ItemReadVersion::from(&compat_writer.state().await.unwrap());
        store.catalog_init.set_post_init_hook(None);

        let attached2 = waiter_notify.notified();
        tokio::pin!(attached2);
        let s_c2 = store.clone();
        let p_c2 = platform.clone();
        let l_c2 = Library::local(owner.clone(), ws_compat);
        let caller_c2 = tokio::spawn(async move {
            s_c2.ensure_catalog_initialized_with_platform(&l_c2, Some(p_c2.as_ref()), "caller_c2")
                .await
        });
        attached2.await;

        post_release_tx.send(()).unwrap();
        caller_c1.await.unwrap().unwrap();
        caller_c2.await.unwrap().unwrap();
        assert_eq!(
            store
                .catalog_init
                .metrics
                .full_init_executions
                .load(Ordering::SeqCst),
            3,
            "non-definition write between flight snapshot and joiner must prove freshness via summary without re-initializing"
        );
        assert_eq!(
            store.catalog_init.cached_version(ws_compat),
            Some(after_non_def)
        );

        store.shutdown_catalog_inits().await;
        drop((writer_lib, compat_writer, store));
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn management_close_aborts_blocked_projection_repair_loop_in_catalog_init_with_zero_leaks()
     {
        use crate::{
            Management,
            api::{Mutation, Record, Source, Submit, record},
            store::ManagementStore,
        };
        use sea_orm::{EntityTrait, Set};
        use std::sync::atomic::Ordering;
        use weft_host_logging::Logging;
        use weft_ingest::{Config as IngestConfig, IngestRuntime};

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("close-repair.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(dir.path().join("cas")).unwrap(),
        ));
        let host = Arc::new(weft_plugin_host::Host::new());
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                dir.path().join("staging"),
                IngestConfig {
                    provider_capacity: host.capacity(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 4 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(dir.path().join("logs"), "info").unwrap());
        let management = Management::new(
            store.clone(),
            platform.clone(),
            ingest.clone(),
            host,
            None,
            logging,
        );

        let workspace = "ws-close-repair";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let jobs = ingest.jobs();
        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs,
            space: &space,
        };
        let (job, _) = harness
            .publish(
                "trove.alpha",
                "repair-target-1",
                "r1.mp4",
                b"repair-bytes",
                work_media_metadata("trove.alpha", "work:r1", "media:r1", "r1.mp4"),
            )
            .await;

        // Persist a Source + frozen ManagementStore binding so the background
        // `run_projection_repairs` active loop picks up `job` and enters `drain_with_retry`.
        let source_id = id();
        let node_id = platform.identity().await.unwrap();
        store
            .mutate(Mutation {
                command_id: id(),
                expected_revision: 0,
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: source_id.clone(),
                            workspace_id: workspace.into(),
                            provider: job.plugin_id.clone(),
                            remote_id: job.source.clone(),
                            label: "Repair Close Source".into(),
                            entry_name: job.name.clone(),
                            execution_node_id: node_id,
                            enabled: true,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let binding = crate::store::Binding {
            source_id: source_id.clone(),
            source_revision: 1,
            executor: "test-exec".into(),
            start_on_submit: false,
            recovery_start: None,
            view: None,
            view_frozen: true,
            placement: None,
            capture_writeback: None,
            capture_replay: None,
            replaced_by_command_id: None,
            replaces_command_id: None,
            browser_capture: false,
            request: job.clone(),
        };
        let submit_for_digest = Submit {
            command_id: job.key.command_id.clone(),
            source_id: source_id.clone(),
            artifact: job.artifact.clone(),
            max_file_bytes: job.max_file_bytes,
            start: Some(false),
            ..Default::default()
        };
        let submit_digest = blake3::hash(&serde_json::to_vec(&submit_for_digest).unwrap())
            .to_hex()
            .to_string();
        {
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            let mut row = crate::store::entities::binding::ActiveModel {
                command_id: Set(job.key.command_id.clone()),
                digest: Set(submit_digest),
                source_id: Set(source_id),
                ..Default::default()
            };
            crate::store::binding_projection::set(&mut row, &binding).unwrap();
            crate::store::entities::binding::Entity::insert(row)
                .exec_without_returning(&tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }

        // Stall the catalog init flight indefinitely unless cancelled by shutdown.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let entered_tx = Arc::new(std::sync::Mutex::new(Some(entered_tx)));
        management
            .store
            .catalog_init
            .set_flight_hook(Some(Arc::new(move |ws| {
                let entered_tx = Arc::clone(&entered_tx);
                Box::pin(async move {
                    if ws != workspace {
                        return;
                    }
                    if let Some(tx) = entered_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    futures::future::pending::<()>().await;
                })
            })));

        // Start active loops on a separate idle scheduler workspace so only the
        // background `run_projection_repairs` loop (holding an `OwnerGenerationGuard`)
        // can enter `ws-close-repair` via `drain_with_retry`.
        management.start_scheduler("ws-scheduler-idle");
        crate::runtime::enqueue_projection_repair_after(
            &management.projection_repair_queue,
            &management.projection_repair_wake,
            job.key.command_id.clone(),
            Duration::ZERO,
        );

        // Wait deterministically until the repair loop's `drain_with_retry` is blocked inside
        // the stalled catalog init flight while holding an `OwnerGenerationGuard`.
        entered_rx.await.unwrap();
        assert!(management.store.catalog_init.in_flight_count() >= 1);
        assert_eq!(
            management
                .active_projection_repair_loops
                .load(Ordering::SeqCst),
            1
        );

        // Real `Management::close()` must cancel the catalog init coordinator and unblock
        // `drain_with_retry` BEFORE joining active loops / generation drain, completing
        // cleanly with 0 leaked tasks.
        tokio::time::timeout(Duration::from_secs(10), management.close())
            .await
            .expect("Management::close() must not deadlock on a blocked catalog init flight")
            .unwrap();
        assert_eq!(management.store.catalog_init.active_task_count(), 0);
        assert_eq!(management.store.catalog_init.in_flight_count(), 0);
        assert_eq!(
            management
                .active_projection_repair_loops
                .load(Ordering::SeqCst),
            0
        );

        drop((library, management, store, ingest));
        Arc::try_unwrap(files).ok().unwrap().close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
