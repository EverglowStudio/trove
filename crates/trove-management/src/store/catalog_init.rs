//! Workspace-scoped, version-verified single-flight coordinator for `Catalog::initialize`.
//!
//! Eliminates duplicate schema definition scans across `Publications::observe` ->
//! `drain_with_retry` handoffs and across concurrent jobs/services in the same
//! workspace, while failing closed on any schema change, epoch drift, compaction
//! gap, fence, or incompatible definition.

use super::ManagementStore;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Instant,
};
use tokio::sync::watch;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use trove_core::library::{
    ItemReadVersion, Library,
    catalog::{CatalogInitStats, DefinitionsUnchangedOutcome},
};
use weft_core::ConnectError;

const MAX_SUMMARY_PAGES: usize = 32;
const MAX_STALE_VERSION_RETRIES: usize = 1;
const MAX_COALESCE_RECHECKS: usize = 3;

#[cfg(test)]
pub(crate) type CatalogInitFlightHook =
    Arc<dyn Fn(String) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

#[cfg(test)]
#[derive(Default)]
pub(crate) struct CatalogInitTestMetrics {
    pub(crate) full_init_executions: std::sync::atomic::AtomicUsize,
    pub(crate) cache_hits: std::sync::atomic::AtomicUsize,
    pub(crate) summary_advances: std::sync::atomic::AtomicUsize,
    pub(crate) coalesced_waits: std::sync::atomic::AtomicUsize,
    pub(crate) failed_inits: std::sync::atomic::AtomicUsize,
}

#[derive(Clone, Debug)]
struct SharedConnectError {
    code: connectrpc::ErrorCode,
    message: Option<String>,
}

impl SharedConnectError {
    fn from_connect(error: &ConnectError) -> Self {
        Self {
            code: error.code,
            message: error.message.clone(),
        }
    }

    fn into_connect(self) -> ConnectError {
        match self.message {
            Some(message) => ConnectError::new(self.code, message),
            None => ConnectError::new(self.code, self.code.as_str()),
        }
    }
}

#[derive(Clone, Debug)]
struct FlightSuccess {
    verified_at: ItemReadVersion,
    stats: CatalogInitStats,
}

#[derive(Clone, Debug)]
enum FlightOutcome {
    Ok(FlightSuccess),
    Err(SharedConnectError),
}

struct InFlightEntry {
    flight_id: u64,
    rx: watch::Receiver<Option<FlightOutcome>>,
}

struct CoordinatorState {
    closed: bool,
    generation: u64,
    next_flight_id: u64,
    epoch_cancel: CancellationToken,
    tasks: TaskTracker,
    /// Task trackers retired by `begin_reset` / `begin_shutdown` awaiting drain.
    draining_tasks: Vec<TaskTracker>,
    verified: BTreeMap<String, ItemReadVersion>,
    in_flight: BTreeMap<String, InFlightEntry>,
}

impl Default for CoordinatorState {
    fn default() -> Self {
        Self {
            closed: false,
            generation: 0,
            next_flight_id: 1,
            epoch_cancel: CancellationToken::new(),
            tasks: TaskTracker::new(),
            draining_tasks: Vec::new(),
            verified: BTreeMap::new(),
            in_flight: BTreeMap::new(),
        }
    }
}

enum StepAction {
    CheckFreshness {
        generation: u64,
        cached: ItemReadVersion,
        latest: ItemReadVersion,
    },
    JoinFlight {
        generation: u64,
        rx: watch::Receiver<Option<FlightOutcome>>,
        min_required: ItemReadVersion,
    },
    StartedFlight {
        rx: watch::Receiver<Option<FlightOutcome>>,
    },
    RunInline {
        generation: u64,
    },
    AlreadyVerified,
}

enum SummaryAdvanceOutcome {
    Hit,
    Advanced {
        verified_at: ItemReadVersion,
        summary_pages: u32,
    },
    Stale {
        latest: ItemReadVersion,
        summary_pages: u32,
    },
}

struct FlightCleanupGuard {
    coordinator: Arc<CatalogInitCoordinator>,
    workspace_id: String,
    flight_id: u64,
    disarmed: bool,
}

impl Drop for FlightCleanupGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let mut state = self
            .coordinator
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state
            .in_flight
            .get(&self.workspace_id)
            .is_some_and(|entry| entry.flight_id == self.flight_id)
        {
            state.in_flight.remove(&self.workspace_id);
        }
    }
}

struct WaiterDropGuard<'a> {
    workspace_id: &'a str,
    initiator: &'static str,
    started: Instant,
    disarmed: bool,
}

impl Drop for WaiterDropGuard<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            tracing::debug!(
                target: "trove_management::catalog_init",
                workspace_id = %self.workspace_id,
                initiator = self.initiator,
                cancel_point = "waiter_dropped",
                elapsed_ms = self.started.elapsed().as_millis() as u64,
                "catalog initialization waiter dropped while single-flight task continues"
            );
        }
    }
}

#[derive(Default)]
pub(crate) struct CatalogInitCoordinator {
    platform: OnceLock<Weak<weft_storage::Store>>,
    state: Mutex<CoordinatorState>,
    drain_lock: tokio::sync::Mutex<()>,
    #[cfg(test)]
    pub(crate) metrics: CatalogInitTestMetrics,
    #[cfg(test)]
    flight_hook: Mutex<Option<CatalogInitFlightHook>>,
    #[cfg(test)]
    post_init_hook: Mutex<Option<CatalogInitFlightHook>>,
    #[cfg(test)]
    waiter_attached: Arc<tokio::sync::Notify>,
}

fn is_version_at_or_after(verified_at: &ItemReadVersion, required: &ItemReadVersion) -> bool {
    if required.epoch.is_empty() && required.change_head == 0 {
        return !verified_at.epoch.is_empty();
    }
    !verified_at.epoch.is_empty()
        && verified_at.epoch == required.epoch
        && verified_at.change_head >= required.change_head
}

impl CatalogInitCoordinator {
    pub(crate) fn with_platform(platform: &Arc<weft_storage::Store>) -> Arc<Self> {
        let coordinator = Arc::new(Self::default());
        coordinator.attach_platform(platform);
        coordinator
    }

    pub(crate) fn attach_platform(&self, platform: &Arc<weft_storage::Store>) {
        let _ = self.platform.set(Arc::downgrade(platform));
    }

    /// Synchronously cancel all active single-flight tasks for the current
    /// generation and clear cached versions so blocked callers wake before
    /// loop/generation joins. Follow up with [`Self::reset_and_drain`].
    pub(crate) fn begin_reset(&self) {
        let old_cancel = {
            let mut state = self.state.lock().expect("catalog init state");
            if state.closed {
                return;
            }
            state.generation = state.generation.saturating_add(1);
            state.verified.clear();
            state.in_flight.clear();
            let old_cancel = std::mem::replace(&mut state.epoch_cancel, CancellationToken::new());
            let old_tasks = std::mem::replace(&mut state.tasks, TaskTracker::new());
            old_tasks.close();
            state.draining_tasks.push(old_tasks);
            old_cancel
        };
        old_cancel.cancel();
    }

    /// Cancel all in-flight single-flight tasks for the current generation, clear
    /// cached versions, and await full task drain while keeping the coordinator
    /// open for future active generations (used on demote, handoff, and activation).
    pub(crate) async fn reset_and_drain(&self) {
        let _drain = self.drain_lock.lock().await;
        let (old_cancel, to_drain) = {
            let mut state = self.state.lock().expect("catalog init state");
            if state.closed {
                (None, std::mem::take(&mut state.draining_tasks))
            } else {
                state.generation = state.generation.saturating_add(1);
                state.verified.clear();
                state.in_flight.clear();
                let old_cancel =
                    std::mem::replace(&mut state.epoch_cancel, CancellationToken::new());
                let old_tasks = std::mem::replace(&mut state.tasks, TaskTracker::new());
                old_tasks.close();
                let mut to_drain = std::mem::take(&mut state.draining_tasks);
                to_drain.push(old_tasks);
                (Some(old_cancel), to_drain)
            }
        };
        if let Some(cancel) = old_cancel {
            cancel.cancel();
        }
        for tracker in to_drain {
            tracker.close();
            tracker.wait().await;
        }
    }

    /// Synchronously mark the coordinator closed and cancel active single-flight
    /// tasks so active loops and generation guards unblock immediately during
    /// shutdown. Follow up with [`Self::shutdown_and_drain`].
    pub(crate) fn begin_shutdown(&self) {
        let old_cancel = {
            let mut state = self.state.lock().expect("catalog init state");
            state.closed = true;
            state.generation = state.generation.saturating_add(1);
            state.verified.clear();
            state.in_flight.clear();
            let old_cancel = state.epoch_cancel.clone();
            let old_tasks = std::mem::replace(&mut state.tasks, TaskTracker::new());
            old_tasks.close();
            state.draining_tasks.push(old_tasks);
            old_cancel
        };
        old_cancel.cancel();
    }

    /// Permanently close the coordinator, cancel any in-flight initialization
    /// tasks, clear all cached versions, and await full drain with zero leaks.
    pub(crate) async fn shutdown_and_drain(&self) {
        let _drain = self.drain_lock.lock().await;
        let (old_cancel, to_drain) = {
            let mut state = self.state.lock().expect("catalog init state");
            state.closed = true;
            state.generation = state.generation.saturating_add(1);
            state.verified.clear();
            state.in_flight.clear();
            let old_cancel = state.epoch_cancel.clone();
            let old_tasks = std::mem::replace(&mut state.tasks, TaskTracker::new());
            old_tasks.close();
            let mut to_drain = std::mem::take(&mut state.draining_tasks);
            to_drain.push(old_tasks);
            (old_cancel, to_drain)
        };
        old_cancel.cancel();
        for tracker in to_drain {
            tracker.close();
            tracker.wait().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn set_flight_hook(&self, hook: Option<CatalogInitFlightHook>) {
        *self.flight_hook.lock().expect("catalog init flight hook") = hook;
    }

    #[cfg(test)]
    pub(crate) fn set_post_init_hook(&self, hook: Option<CatalogInitFlightHook>) {
        *self
            .post_init_hook
            .lock()
            .expect("catalog init post-init hook") = hook;
    }

    #[cfg(test)]
    pub(crate) fn waiter_attached_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.waiter_attached)
    }

    #[cfg(test)]
    pub(crate) fn active_task_count(&self) -> usize {
        let state = self.state.lock().expect("catalog init state");
        state.tasks.len()
            + state
                .draining_tasks
                .iter()
                .map(TaskTracker::len)
                .sum::<usize>()
    }

    #[cfg(test)]
    pub(crate) fn in_flight_count(&self) -> usize {
        self.state
            .lock()
            .expect("catalog init state")
            .in_flight
            .len()
    }

    #[cfg(test)]
    pub(crate) fn cached_version(&self, workspace_id: &str) -> Option<ItemReadVersion> {
        self.state
            .lock()
            .expect("catalog init state")
            .verified
            .get(workspace_id)
            .cloned()
    }

    fn try_advance_cached_version(
        &self,
        workspace_id: &str,
        generation: u64,
        verified_at: &ItemReadVersion,
    ) {
        let mut state = self.state.lock().expect("catalog init state");
        if !state.closed
            && state.generation == generation
            && !state.in_flight.contains_key(workspace_id)
            && let Some(current) = state.verified.get_mut(workspace_id)
            && current.epoch == verified_at.epoch
            && verified_at.change_head > current.change_head
        {
            *current = verified_at.clone();
        }
    }

    pub(crate) async fn ensure_initialized(
        self: &Arc<Self>,
        store: &ManagementStore,
        library: &Library,
        platform: Option<&weft_storage::Store>,
        initiator: &'static str,
    ) -> std::result::Result<(), ConnectError> {
        let started = Instant::now();
        let workspace_id = library.space().workspace_id;

        if matches!(store.writer_fence(), weft_storage::WriterFence::ReadOnly) {
            self.record_failure(
                &workspace_id,
                initiator,
                0,
                &CatalogInitStats::default(),
                started,
            );
            return Err(ConnectError::failed_precondition(
                "storage writer is fenced read-only",
            ));
        }

        if self.state.lock().expect("catalog init state").closed {
            self.record_failure(
                &workspace_id,
                initiator,
                0,
                &CatalogInitStats::default(),
                started,
            );
            return Err(ConnectError::canceled(
                "catalog initialization coordinator is closed",
            ));
        }

        let attached_platform = self.platform.get().and_then(Weak::upgrade);
        let effective_platform = platform
            .or(store.platform.as_deref())
            .or(attached_platform.as_deref());

        let mut attempts = 0usize;
        let mut total_summary_pages = 0u32;
        loop {
            attempts += 1;

            // Capture the caller's live version BEFORE checking cache or joining
            // any existing flight so every joiner proves freshness through its own
            // observed version (never accepting an obsolete snapshot).
            let caller_latest = match library.state().await {
                Ok(state) => ItemReadVersion::from(&state),
                Err(error) => {
                    self.record_failure(
                        &workspace_id,
                        initiator,
                        total_summary_pages,
                        &CatalogInitStats::default(),
                        started,
                    );
                    return Err(error);
                }
            };

            let action = {
                let mut state = self.state.lock().expect("catalog init state");
                if state.closed {
                    self.record_failure(
                        &workspace_id,
                        initiator,
                        total_summary_pages,
                        &CatalogInitStats::default(),
                        started,
                    );
                    return Err(ConnectError::canceled(
                        "catalog initialization coordinator is closed",
                    ));
                }
                if let Some(entry) = state.in_flight.get(&workspace_id) {
                    let rx = entry.rx.clone();
                    let generation = state.generation;
                    #[cfg(test)]
                    {
                        self.metrics
                            .coalesced_waits
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        self.waiter_attached.notify_waiters();
                    }
                    StepAction::JoinFlight {
                        generation,
                        rx,
                        min_required: caller_latest,
                    }
                } else if let Some(cached) = state.verified.get(&workspace_id).cloned() {
                    if is_version_at_or_after(&cached, &caller_latest) {
                        StepAction::AlreadyVerified
                    } else {
                        StepAction::CheckFreshness {
                            generation: state.generation,
                            cached,
                            latest: caller_latest,
                        }
                    }
                } else {
                    self.start_or_inline(&mut state, store, &workspace_id, initiator)
                }
            };

            match action {
                StepAction::AlreadyVerified => {
                    #[cfg(test)]
                    self.metrics
                        .cache_hits
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tracing::debug!(
                        target: "trove_management::catalog_init",
                        workspace_id = %workspace_id,
                        initiator,
                        outcome = "cache_hit",
                        summary_pages = total_summary_pages,
                        definition_pages = 0u32,
                        definition_scan_retries = 0u32,
                        reverified = false,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "catalog initialization reused cached verified version"
                    );
                    return Ok(());
                }
                StepAction::CheckFreshness {
                    generation,
                    cached,
                    latest,
                } => {
                    match try_advance_via_summary(library, effective_platform, &cached, latest)
                        .await
                    {
                        Ok(SummaryAdvanceOutcome::Hit) => {
                            #[cfg(test)]
                            self.metrics
                                .cache_hits
                                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            tracing::debug!(
                                target: "trove_management::catalog_init",
                                workspace_id = %workspace_id,
                                initiator,
                                outcome = "cache_hit",
                                summary_pages = total_summary_pages,
                                definition_pages = 0u32,
                                definition_scan_retries = 0u32,
                                reverified = false,
                                elapsed_ms = started.elapsed().as_millis() as u64,
                                "catalog initialization reused cached verified version"
                            );
                            return Ok(());
                        }
                        Ok(SummaryAdvanceOutcome::Advanced {
                            verified_at,
                            summary_pages,
                        }) => {
                            total_summary_pages = total_summary_pages.saturating_add(summary_pages);
                            self.try_advance_cached_version(
                                &workspace_id,
                                generation,
                                &verified_at,
                            );
                            #[cfg(test)]
                            self.metrics
                                .summary_advances
                                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            tracing::debug!(
                                target: "trove_management::catalog_init",
                                workspace_id = %workspace_id,
                                initiator,
                                outcome = "summary_advanced",
                                summary_pages = total_summary_pages,
                                definition_pages = 0u32,
                                definition_scan_retries = 0u32,
                                reverified = false,
                                elapsed_ms = started.elapsed().as_millis() as u64,
                                "catalog initialization advanced cached version via change summary"
                            );
                            return Ok(());
                        }
                        Ok(SummaryAdvanceOutcome::Stale {
                            latest,
                            summary_pages,
                        }) => {
                            total_summary_pages = total_summary_pages.saturating_add(summary_pages);
                            let next_action = {
                                let mut state = self.state.lock().expect("catalog init state");
                                if state.closed {
                                    self.record_failure(
                                        &workspace_id,
                                        initiator,
                                        total_summary_pages,
                                        &CatalogInitStats::default(),
                                        started,
                                    );
                                    return Err(ConnectError::canceled(
                                        "catalog initialization coordinator is closed",
                                    ));
                                }
                                if state.generation == generation
                                    && let Some(current) = state.verified.get(&workspace_id)
                                    && is_version_at_or_after(current, &latest)
                                {
                                    StepAction::AlreadyVerified
                                } else if let Some(entry) = state.in_flight.get(&workspace_id) {
                                    let rx = entry.rx.clone();
                                    let flight_gen = state.generation;
                                    #[cfg(test)]
                                    {
                                        self.metrics
                                            .coalesced_waits
                                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                        self.waiter_attached.notify_waiters();
                                    }
                                    StepAction::JoinFlight {
                                        generation: flight_gen,
                                        rx,
                                        min_required: latest,
                                    }
                                } else {
                                    state.verified.remove(&workspace_id);
                                    self.start_or_inline(
                                        &mut state,
                                        store,
                                        &workspace_id,
                                        initiator,
                                    )
                                }
                            };
                            match next_action {
                                StepAction::AlreadyVerified => {
                                    #[cfg(test)]
                                    self.metrics
                                        .cache_hits
                                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                    tracing::debug!(
                                        target: "trove_management::catalog_init",
                                        workspace_id = %workspace_id,
                                        initiator,
                                        outcome = "cache_hit",
                                        summary_pages = total_summary_pages,
                                        definition_pages = 0u32,
                                        definition_scan_retries = 0u32,
                                        reverified = false,
                                        elapsed_ms = started.elapsed().as_millis() as u64,
                                        "catalog initialization observed concurrent verified advance"
                                    );
                                    return Ok(());
                                }
                                StepAction::JoinFlight {
                                    generation: flight_gen,
                                    rx,
                                    min_required,
                                } => {
                                    if self
                                        .finish_joined_flight(
                                            library,
                                            effective_platform,
                                            &workspace_id,
                                            flight_gen,
                                            rx,
                                            min_required,
                                            attempts,
                                            &mut total_summary_pages,
                                            initiator,
                                            started,
                                        )
                                        .await?
                                    {
                                        return Ok(());
                                    }
                                    continue;
                                }
                                StepAction::StartedFlight { rx } => {
                                    return self
                                        .finish_started_flight(
                                            rx,
                                            &workspace_id,
                                            total_summary_pages,
                                            initiator,
                                            started,
                                        )
                                        .await;
                                }
                                StepAction::RunInline { generation } => {
                                    return self
                                        .run_inline(
                                            library,
                                            &workspace_id,
                                            generation,
                                            initiator,
                                            total_summary_pages,
                                            started,
                                        )
                                        .await;
                                }
                                StepAction::CheckFreshness { .. } => unreachable!(),
                            }
                        }
                        Err(error) => {
                            self.record_failure(
                                &workspace_id,
                                initiator,
                                total_summary_pages,
                                &CatalogInitStats::default(),
                                started,
                            );
                            return Err(error);
                        }
                    }
                }
                StepAction::JoinFlight {
                    generation: flight_gen,
                    rx,
                    min_required,
                } => {
                    if self
                        .finish_joined_flight(
                            library,
                            effective_platform,
                            &workspace_id,
                            flight_gen,
                            rx,
                            min_required,
                            attempts,
                            &mut total_summary_pages,
                            initiator,
                            started,
                        )
                        .await?
                    {
                        return Ok(());
                    }
                    continue;
                }
                StepAction::StartedFlight { rx } => {
                    return self
                        .finish_started_flight(
                            rx,
                            &workspace_id,
                            total_summary_pages,
                            initiator,
                            started,
                        )
                        .await;
                }
                StepAction::RunInline { generation } => {
                    return self
                        .run_inline(
                            library,
                            &workspace_id,
                            generation,
                            initiator,
                            total_summary_pages,
                            started,
                        )
                        .await;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_joined_flight(
        &self,
        library: &Library,
        effective_platform: Option<&weft_storage::Store>,
        workspace_id: &str,
        generation: u64,
        rx: watch::Receiver<Option<FlightOutcome>>,
        min_required: ItemReadVersion,
        attempts: usize,
        total_summary_pages: &mut u32,
        initiator: &'static str,
        started: Instant,
    ) -> std::result::Result<bool, ConnectError> {
        let success = match wait_for_flight(rx, workspace_id, initiator, started).await {
            Ok(success) => success,
            Err(error) => {
                self.record_failure(
                    workspace_id,
                    initiator,
                    *total_summary_pages,
                    &CatalogInitStats::default(),
                    started,
                );
                return Err(error);
            }
        };

        if is_version_at_or_after(&success.verified_at, &min_required) {
            tracing::debug!(
                target: "trove_management::catalog_init",
                workspace_id = %workspace_id,
                initiator,
                outcome = "coalesced",
                summary_pages = total_summary_pages.saturating_add(success.stats.summary_pages),
                definition_pages = success.stats.definition_pages,
                definition_scan_retries = success.stats.definition_scan_retries,
                reverified = success.stats.reverified,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "catalog initialization coalesced onto single-flight task"
            );
            return Ok(true);
        }

        // The joined flight verified an older snapshot than `min_required`.
        // Verify freshness via bounded change summaries; fail closed if any
        // definitions changed, history is unavailable, or recheck cap is hit.
        match try_advance_via_summary(
            library,
            effective_platform,
            &success.verified_at,
            min_required,
        )
        .await
        {
            Ok(SummaryAdvanceOutcome::Hit) => {
                tracing::debug!(
                    target: "trove_management::catalog_init",
                    workspace_id = %workspace_id,
                    initiator,
                    outcome = "coalesced",
                    summary_pages = total_summary_pages.saturating_add(success.stats.summary_pages),
                    definition_pages = success.stats.definition_pages,
                    definition_scan_retries = success.stats.definition_scan_retries,
                    reverified = success.stats.reverified,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "catalog initialization coalesced onto single-flight task"
                );
                Ok(true)
            }
            Ok(SummaryAdvanceOutcome::Advanced {
                verified_at,
                summary_pages,
            }) => {
                *total_summary_pages = total_summary_pages.saturating_add(summary_pages);
                self.try_advance_cached_version(workspace_id, generation, &verified_at);
                tracing::debug!(
                    target: "trove_management::catalog_init",
                    workspace_id = %workspace_id,
                    initiator,
                    outcome = "coalesced",
                    summary_pages = total_summary_pages.saturating_add(success.stats.summary_pages),
                    definition_pages = success.stats.definition_pages,
                    definition_scan_retries = success.stats.definition_scan_retries,
                    reverified = success.stats.reverified,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "catalog initialization coalesced and proved freshness via change summary"
                );
                Ok(true)
            }
            Ok(SummaryAdvanceOutcome::Stale {
                latest,
                summary_pages,
            }) => {
                *total_summary_pages = total_summary_pages.saturating_add(summary_pages);
                {
                    let mut state = self.state.lock().expect("catalog init state");
                    if !state.closed
                        && state.generation == generation
                        && !state.in_flight.contains_key(workspace_id)
                        && state
                            .verified
                            .get(workspace_id)
                            .is_some_and(|cached| !is_version_at_or_after(cached, &latest))
                    {
                        state.verified.remove(workspace_id);
                    }
                }
                if attempts >= MAX_COALESCE_RECHECKS {
                    self.record_failure(
                        workspace_id,
                        initiator,
                        *total_summary_pages,
                        &success.stats,
                        started,
                    );
                    return Err(ConnectError::aborted(
                        "catalog initialization could not verify freshness through current workspace version",
                    ));
                }
                Ok(false)
            }
            Err(error) => {
                self.record_failure(
                    workspace_id,
                    initiator,
                    *total_summary_pages,
                    &success.stats,
                    started,
                );
                Err(error)
            }
        }
    }

    async fn finish_started_flight(
        &self,
        rx: watch::Receiver<Option<FlightOutcome>>,
        workspace_id: &str,
        summary_pages: u32,
        initiator: &'static str,
        started: Instant,
    ) -> std::result::Result<(), ConnectError> {
        match wait_for_flight(rx, workspace_id, initiator, started).await {
            Ok(success) => {
                tracing::debug!(
                    target: "trove_management::catalog_init",
                    workspace_id = %workspace_id,
                    initiator,
                    outcome = "initialized",
                    summary_pages = summary_pages.saturating_add(success.stats.summary_pages),
                    definition_pages = success.stats.definition_pages,
                    definition_scan_retries = success.stats.definition_scan_retries,
                    reverified = success.stats.reverified,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "catalog initialization verified and cached workspace schema"
                );
                Ok(())
            }
            Err(error) => {
                self.record_failure(
                    workspace_id,
                    initiator,
                    summary_pages,
                    &CatalogInitStats::default(),
                    started,
                );
                Err(error)
            }
        }
    }

    fn start_or_inline(
        self: &Arc<Self>,
        state: &mut CoordinatorState,
        store: &ManagementStore,
        workspace_id: &str,
        initiator: &'static str,
    ) -> StepAction {
        match store.library(workspace_id) {
            Ok(owned_library) => {
                let rx =
                    self.spawn_flight(state, workspace_id.to_owned(), owned_library, initiator);
                StepAction::StartedFlight { rx }
            }
            Err(_) => StepAction::RunInline {
                generation: state.generation,
            },
        }
    }

    fn spawn_flight(
        self: &Arc<Self>,
        state: &mut CoordinatorState,
        workspace_id: String,
        library: Library,
        initiator: &'static str,
    ) -> watch::Receiver<Option<FlightOutcome>> {
        let generation = state.generation;
        let flight_id = state.next_flight_id;
        state.next_flight_id = state.next_flight_id.saturating_add(1);
        let cancel = state.epoch_cancel.clone();
        let (tx, rx) = watch::channel(None);
        state.in_flight.insert(
            workspace_id.clone(),
            InFlightEntry {
                flight_id,
                rx: rx.clone(),
            },
        );
        let coordinator = Arc::clone(self);
        let task_workspace = workspace_id;
        state.tasks.spawn(async move {
            let mut cleanup = FlightCleanupGuard {
                coordinator: Arc::clone(&coordinator),
                workspace_id: task_workspace.clone(),
                flight_id,
                disarmed: false,
            };
            #[cfg(test)]
            let hook = coordinator
                .flight_hook
                .lock()
                .expect("catalog init flight hook")
                .clone();
            #[cfg(test)]
            let post_hook = coordinator
                .post_init_hook
                .lock()
                .expect("catalog init post-init hook")
                .clone();
            let started = Instant::now();
            let outcome = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    tracing::debug!(
                        target: "trove_management::catalog_init",
                        workspace_id = %task_workspace,
                        initiator,
                        outcome = "failed",
                        cancel_point = "coordinator_shutdown",
                        summary_pages = 0u32,
                        definition_pages = 0u32,
                        definition_scan_retries = 0u32,
                        reverified = false,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "catalog single-flight initialization cancelled"
                    );
                    FlightOutcome::Err(SharedConnectError {
                        code: connectrpc::ErrorCode::Canceled,
                        message: Some("catalog initialization cancelled by host lifecycle".into()),
                    })
                }
                result = async {
                    #[cfg(test)]
                    if let Some(hook) = hook {
                        hook(task_workspace.clone()).await;
                    }
                    #[cfg(test)]
                    coordinator
                        .metrics
                        .full_init_executions
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let verified = library.catalog().initialize_verified().await;
                    #[cfg(test)]
                    if let Some(post_hook) = post_hook {
                        post_hook(task_workspace.clone()).await;
                    }
                    verified
                } => match result {
                    Ok(verified) => FlightOutcome::Ok(FlightSuccess {
                        verified_at: verified.verified_at,
                        stats: verified.stats,
                    }),
                    Err(error) => FlightOutcome::Err(SharedConnectError::from_connect(&error)),
                },
            };

            {
                let mut state = coordinator.state.lock().expect("catalog init state");
                if state
                    .in_flight
                    .get(&task_workspace)
                    .is_some_and(|entry| entry.flight_id == flight_id)
                {
                    state.in_flight.remove(&task_workspace);
                }
                if !state.closed && state.generation == generation && !cancel.is_cancelled() {
                    match &outcome {
                        FlightOutcome::Ok(success) => {
                            state
                                .verified
                                .insert(task_workspace.clone(), success.verified_at.clone());
                        }
                        FlightOutcome::Err(_) => {
                            state.verified.remove(&task_workspace);
                        }
                    }
                }
            }
            cleanup.disarmed = true;
            let _ = tx.send(Some(outcome));
        });
        rx
    }

    async fn run_inline(
        &self,
        library: &Library,
        workspace_id: &str,
        generation: u64,
        initiator: &'static str,
        summary_pages: u32,
        started: Instant,
    ) -> std::result::Result<(), ConnectError> {
        #[cfg(test)]
        self.metrics
            .full_init_executions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match library.catalog().initialize_verified().await {
            Ok(verified) => {
                let mut state = self.state.lock().expect("catalog init state");
                if !state.closed
                    && state.generation == generation
                    && !state.in_flight.contains_key(workspace_id)
                {
                    state
                        .verified
                        .insert(workspace_id.to_owned(), verified.verified_at);
                }
                tracing::debug!(
                    target: "trove_management::catalog_init",
                    workspace_id = %workspace_id,
                    initiator,
                    outcome = "initialized",
                    summary_pages = summary_pages.saturating_add(verified.stats.summary_pages),
                    definition_pages = verified.stats.definition_pages,
                    definition_scan_retries = verified.stats.definition_scan_retries,
                    reverified = verified.stats.reverified,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "catalog initialization verified and cached workspace schema inline"
                );
                Ok(())
            }
            Err(error) => {
                self.record_failure(
                    workspace_id,
                    initiator,
                    summary_pages,
                    &CatalogInitStats::default(),
                    started,
                );
                Err(error)
            }
        }
    }

    fn record_failure(
        &self,
        workspace_id: &str,
        initiator: &'static str,
        summary_pages: u32,
        stats: &CatalogInitStats,
        started: Instant,
    ) {
        #[cfg(test)]
        self.metrics
            .failed_inits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tracing::debug!(
            target: "trove_management::catalog_init",
            workspace_id = %workspace_id,
            initiator,
            outcome = "failed",
            summary_pages,
            definition_pages = stats.definition_pages,
            definition_scan_retries = stats.definition_scan_retries,
            reverified = stats.reverified,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "catalog initialization failed"
        );
    }
}

async fn wait_for_flight(
    mut rx: watch::Receiver<Option<FlightOutcome>>,
    workspace_id: &str,
    initiator: &'static str,
    started: Instant,
) -> std::result::Result<FlightSuccess, ConnectError> {
    let mut drop_guard = WaiterDropGuard {
        workspace_id,
        initiator,
        started,
        disarmed: false,
    };
    loop {
        if let Some(outcome) = rx.borrow_and_update().clone() {
            drop_guard.disarmed = true;
            return match outcome {
                FlightOutcome::Ok(success) => Ok(success),
                FlightOutcome::Err(error) => Err(error.into_connect()),
            };
        }
        if rx.changed().await.is_err() {
            drop_guard.disarmed = true;
            return Err(ConnectError::internal(
                "catalog initialization task terminated before reporting outcome",
            ));
        }
    }
}

async fn try_advance_via_summary(
    library: &Library,
    platform: Option<&weft_storage::Store>,
    cached: &ItemReadVersion,
    mut latest: ItemReadVersion,
) -> std::result::Result<SummaryAdvanceOutcome, ConnectError> {
    if cached == &latest && !latest.epoch.is_empty() {
        return Ok(SummaryAdvanceOutcome::Hit);
    }
    if cached.epoch.is_empty()
        || cached.epoch != latest.epoch
        || latest.change_head < cached.change_head
    {
        return Ok(SummaryAdvanceOutcome::Stale {
            latest,
            summary_pages: 0,
        });
    }

    let Some(store) = platform else {
        let mut stale_retries = 0usize;
        let mut total_pages = 0u32;
        loop {
            match library
                .catalog()
                .definitions_unchanged_since(cached, &latest, MAX_SUMMARY_PAGES)
                .await?
            {
                DefinitionsUnchangedOutcome::Unchanged { pages } => {
                    return Ok(SummaryAdvanceOutcome::Advanced {
                        verified_at: latest,
                        summary_pages: total_pages.saturating_add(pages),
                    });
                }
                DefinitionsUnchangedOutcome::StaleVersion { pages }
                    if stale_retries < MAX_STALE_VERSION_RETRIES =>
                {
                    total_pages = total_pages.saturating_add(pages);
                    stale_retries += 1;
                    latest = ItemReadVersion::from(&library.state().await?);
                    if latest.epoch != cached.epoch || latest.change_head < cached.change_head {
                        return Ok(SummaryAdvanceOutcome::Stale {
                            latest,
                            summary_pages: total_pages,
                        });
                    }
                }
                DefinitionsUnchangedOutcome::DefinitionsChanged { pages }
                | DefinitionsUnchangedOutcome::StaleVersion { pages }
                | DefinitionsUnchangedOutcome::Unavailable { pages } => {
                    return Ok(SummaryAdvanceOutcome::Stale {
                        latest,
                        summary_pages: total_pages.saturating_add(pages),
                    });
                }
            }
        }
    };

    let space = library.space();
    let mut cursor = cached.clone();
    let mut total_pages = 0usize;
    let mut stale_retries = 0usize;
    while cursor != latest {
        if total_pages >= MAX_SUMMARY_PAGES {
            return Ok(SummaryAdvanceOutcome::Stale {
                latest,
                summary_pages: total_pages as u32,
            });
        }
        total_pages += 1;
        match store
            .item_change_summary_window_through_filtered(
                &space,
                &cursor,
                &latest,
                latest.change_head,
                |_| false,
            )
            .await
        {
            Ok(Some(page)) => {
                if page.summary.definitions_changed
                    || page.through.epoch != latest.epoch
                    || page.through.change_head <= cursor.change_head
                    || page.through.change_head > latest.change_head
                {
                    return Ok(SummaryAdvanceOutcome::Stale {
                        latest,
                        summary_pages: total_pages as u32,
                    });
                }
                cursor = page.through;
            }
            Ok(None) => {
                return Ok(SummaryAdvanceOutcome::Stale {
                    latest,
                    summary_pages: total_pages as u32,
                });
            }
            Err(weft_storage::items::ItemError::StaleVersion)
                if stale_retries < MAX_STALE_VERSION_RETRIES =>
            {
                stale_retries += 1;
                latest = ItemReadVersion::from(&library.state().await?);
                if latest.epoch != cached.epoch || latest.change_head < cursor.change_head {
                    return Ok(SummaryAdvanceOutcome::Stale {
                        latest,
                        summary_pages: total_pages as u32,
                    });
                }
            }
            Err(_) => {
                return Ok(SummaryAdvanceOutcome::Stale {
                    latest,
                    summary_pages: total_pages as u32,
                });
            }
        }
    }
    Ok(SummaryAdvanceOutcome::Advanced {
        verified_at: latest,
        summary_pages: total_pages as u32,
    })
}

impl ManagementStore {
    /// Ensure Catalog v4 schema is initialized and verified for `library`'s workspace,
    /// coalescing concurrent callers onto one shared single-flight task and reusing
    /// proven-compatible cached versions across non-definition writes.
    pub(crate) async fn ensure_catalog_initialized(
        &self,
        library: &Library,
        initiator: &'static str,
    ) -> std::result::Result<(), ConnectError> {
        Box::pin(
            self.catalog_init
                .ensure_initialized(self, library, None, initiator),
        )
        .await
    }

    pub(crate) async fn ensure_catalog_initialized_with_platform(
        &self,
        library: &Library,
        platform: Option<&weft_storage::Store>,
        initiator: &'static str,
    ) -> std::result::Result<(), ConnectError> {
        Box::pin(
            self.catalog_init
                .ensure_initialized(self, library, platform, initiator),
        )
        .await
    }

    pub(crate) fn begin_reset_catalog_inits(&self) {
        self.catalog_init.begin_reset();
    }

    pub(crate) async fn reset_catalog_inits(&self) {
        self.catalog_init.reset_and_drain().await;
    }

    pub(crate) fn begin_shutdown_catalog_inits(&self) {
        self.catalog_init.begin_shutdown();
    }

    pub(crate) async fn shutdown_catalog_inits(&self) {
        self.catalog_init.shutdown_and_drain().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::{
        items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet},
        service::Owner,
    };

    #[tokio::test]
    async fn finish_joined_flight_fails_closed_when_coalesce_recheck_budget_is_exhausted() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("recheck-exhaust.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let workspace = "ws-recheck-exhaust";
        let library = Library::local(owner.clone(), workspace);

        let initial = library.catalog().initialize_verified().await.unwrap();
        let stale_verified = initial.verified_at.clone();

        // Commit a definition change after `stale_verified` so summary freshness fails closed.
        let mut custom = SchemaSet::new("fixture:recheck-exhaust:v1");
        custom.property(
            "fixture:recheck_prop",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            false,
        );
        library
            .apply(
                "fixture:recheck-exhaust:v1".into(),
                None,
                custom.mutations().unwrap(),
            )
            .await
            .unwrap();
        let newer = ItemReadVersion::from(&library.state().await.unwrap());
        assert!(newer.change_head > stale_verified.change_head);

        let coordinator = CatalogInitCoordinator::with_platform(&platform);
        let (_tx, rx) = watch::channel(Some(FlightOutcome::Ok(FlightSuccess {
            verified_at: stale_verified,
            stats: CatalogInitStats::default(),
        })));
        let mut summary_pages = 0u32;

        // When `attempts == MAX_COALESCE_RECHECKS` and freshness is NOT proven through
        // `newer`, `finish_joined_flight` MUST fail closed with `Aborted`, never `Ok(true)`.
        let err = coordinator
            .finish_joined_flight(
                &library,
                Some(platform.as_ref()),
                workspace,
                0,
                rx,
                newer,
                MAX_COALESCE_RECHECKS,
                &mut summary_pages,
                "recheck_test",
                Instant::now(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::Aborted);
        assert!(summary_pages >= 1);

        drop((library, coordinator));
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
