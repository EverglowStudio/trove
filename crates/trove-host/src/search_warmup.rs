//! Automatic `trove:work_body` selection policy, non-blocking background search
//! index warmup, and readiness inspection backed by `trove-core`'s
//! `Catalog::{search_readiness, step_search_warmup, warm_search}` APIs.
use crate::{Completion, Error, Result};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;
use trove_core::library::{Library, catalog::WORK_BODY_TYPE};
use weft_core::{
    ConnectError, ErrorCode,
    items::{BodySelectionPolicy, ItemSpaceKey},
    service::Owner,
};
use weft_storage::sea_orm::{
    ConnectionTrait, DbBackend,
    sea_query::{Alias, Expr, ExprTrait, Order, Query},
};

pub use trove_core::library::catalog::search::{SearchReadiness, SearchWarmupStep};

const SYNC_PENDING_RECHECK: Duration = Duration::from_millis(500);
const WAL_BACKPRESSURE_RECHECK: Duration = Duration::from_secs(2);
const DERIVED_QUIET_WINDOW: Duration = Duration::from_secs(3);
const DERIVED_MAX_DEFERRAL: Duration = Duration::from_secs(15);
const ERROR_BACKOFF: Duration = Duration::from_secs(2);
const MAX_STEP_RESTARTS: usize = 3;
/// Pause background search indexing and checkpoint SQLite WAL when it reaches
/// the same 256 MiB high-water mark watched by derived view pacing.
const WAL_WARMUP_HIGH_WATER_BYTES: u64 = 256 * 1024 * 1024;
/// Stricter 64 MiB WAL ceiling while a pinned derived-view read snapshot is
/// actively held open (which prevents SQLite WAL truncation until release).
const WAL_PINNED_HIGH_WATER_BYTES: u64 = 64 * 1024 * 1024;
const PRAGMA_WAL_JOURNAL_SIZE_LIMIT: &str = "PRAGMA journal_size_limit = 67108864";
const PRAGMA_WAL_TRUNCATE_BUSY_TIMEOUT: &str = "PRAGMA busy_timeout = 250";
const DEFAULT_SQLITE_BUSY_TIMEOUT_MS: i64 = 5000;

/// Tracks active derived-view compilation so background search warmup yields
/// single-writer SQLite `Owner` priority until derived view compilation goes quiet.
#[derive(Default)]
pub(crate) struct DerivedActivity {
    active: AtomicUsize,
    last_activity: Mutex<Option<Instant>>,
}

pub(crate) struct DerivedActivityGuard<'a> {
    activity: &'a DerivedActivity,
}

pub(crate) struct OwnedDerivedActivityGuard {
    activity: Arc<DerivedActivity>,
}

impl DerivedActivity {
    pub(crate) fn begin(&self) -> DerivedActivityGuard<'_> {
        self.active.fetch_add(1, Ordering::AcqRel);
        if let Ok(mut last) = self.last_activity.lock() {
            *last = Some(Instant::now());
        }
        DerivedActivityGuard { activity: self }
    }

    pub(crate) fn begin_owned(self: &Arc<Self>) -> OwnedDerivedActivityGuard {
        self.active.fetch_add(1, Ordering::AcqRel);
        if let Ok(mut last) = self.last_activity.lock() {
            *last = Some(Instant::now());
        }
        OwnedDerivedActivityGuard {
            activity: Arc::clone(self),
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire) > 0
    }

    pub(crate) fn is_busy(&self, quiet_window: Duration) -> bool {
        if self.active.load(Ordering::Acquire) > 0 {
            return true;
        }
        self.last_activity
            .lock()
            .ok()
            .and_then(|last| *last)
            .is_some_and(|at| at.elapsed() < quiet_window)
    }

    /// Decide whether search warmup should defer (`None`), run one bounded
    /// anti-starvation step (`Some(Some(1))`), or run unbounded catch-up
    /// (`Some(None)`).
    fn warmup_step_budget(
        &self,
        quiet_window: Duration,
        max_deferral: Duration,
        deferred_since: &mut Option<Instant>,
    ) -> Option<Option<usize>> {
        if !self.is_busy(quiet_window) {
            *deferred_since = None;
            return Some(None);
        }
        let started = *deferred_since.get_or_insert_with(Instant::now);
        if started.elapsed() >= max_deferral {
            *deferred_since = None;
            return Some(Some(1));
        }
        None
    }
}

impl Drop for DerivedActivityGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut last) = self.activity.last_activity.lock() {
            *last = Some(Instant::now());
        }
        self.activity.active.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Drop for OwnedDerivedActivityGuard {
    fn drop(&mut self) {
        if let Ok(mut last) = self.activity.last_activity.lock() {
            *last = Some(Instant::now());
        }
        self.activity.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Automatic body selection policy for Trove libraries: replicate every alive
/// `trove:work_body` document and unselect deleted/stale tombstones.
pub fn work_body_selection_policy() -> BodySelectionPolicy {
    BodySelectionPolicy::for_types([WORK_BODY_TYPE])
}

/// Snapshot of the resident host's background search warmup worker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchWarmupSnapshot {
    pub running: bool,
    pub warmed_workspaces: BTreeSet<String>,
    pub cycles_completed: u64,
    pub last_error: Option<String>,
}

/// Discover all `"trove"` workspaces present in `weft_item_space` with non-zero journal head.
pub async fn discover_trove_workspaces(owner: &Owner) -> Result<Vec<String>> {
    owner
        .storage(|store| {
            Box::pin(async move {
                let query = Query::select()
                    .column(Alias::new("workspace_id"))
                    .from(Alias::new("weft_item_space"))
                    .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
                    .and_where(Expr::col(Alias::new("head")).gt(0i64))
                    .order_by(Alias::new("workspace_id"), Order::Asc)
                    .to_owned();
                let rows = store
                    .connection()
                    .query_all(&query)
                    .await
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                let mut workspaces = Vec::with_capacity(rows.len());
                for row in rows {
                    let workspace: String = row.try_get("", "workspace_id").map_err(|error| {
                        Owner::storage_error(weft_storage::StoreError::from(error))
                    })?;
                    workspaces.push(workspace);
                }
                Ok(workspaces)
            })
        })
        .await
        .map_err(Error::from)
}

/// Inspect graph watermark, `trove:work_body` sync readiness/cursor, and local
/// search index watermark for one Trove workspace without creating tables or
/// triggering rebuild work.
pub async fn search_readiness(owner: &Arc<Owner>, workspace_id: &str) -> Result<SearchReadiness> {
    Library::local(owner.clone(), workspace_id)
        .catalog()
        .search_readiness()
        .await
        .map_err(Error::from)
}

/// Catch up the local derived search index (including newly-ready `trove:work_body`
/// documents) for one Trove workspace using bounded yielding steps and return
/// its resulting `SearchReadiness`. Returns immediately if already caught up.
pub async fn catch_up_workspace(owner: &Arc<Owner>, workspace_id: &str) -> Result<SearchReadiness> {
    let library = Library::local(owner.clone(), workspace_id);
    let catalog = library.catalog();
    let readiness = catalog.search_readiness().await?;
    if readiness.index_caught_up {
        return Ok(readiness);
    }
    let _ = catalog.warm_search().await?;
    catalog.search_readiness().await.map_err(Error::from)
}

/// Non-blocking resident background worker that keeps `trove_search_*` warm for all
/// active Trove workspaces (including incrementally indexing newly-ready
/// `trove:work_body` documents) so cold foreground searches never block.
pub(crate) struct SearchWarmupWorker {
    stop: CancellationToken,
    wake: Arc<Notify>,
    extra_workspaces: Arc<Mutex<BTreeSet<String>>>,
    status: watch::Receiver<SearchWarmupSnapshot>,
    done: Completion,
}

impl SearchWarmupWorker {
    pub(crate) fn start(
        owner: Arc<Owner>,
        dispatch: tracing::Dispatch,
        initial_workspaces: Vec<String>,
        derived_activity: Arc<DerivedActivity>,
        wal_path: Option<PathBuf>,
    ) -> Self {
        let stop = CancellationToken::new();
        let wake = Arc::new(Notify::new());
        let extra_workspaces = Arc::new(Mutex::new(
            initial_workspaces.into_iter().collect::<BTreeSet<_>>(),
        ));
        let (status_tx, status_rx) = watch::channel(SearchWarmupSnapshot {
            running: true,
            ..Default::default()
        });

        let worker_stop = stop.clone();
        let worker_wake = wake.clone();
        let worker_extra = extra_workspaces.clone();
        let task = tokio::spawn(
            async move {
                run_warmup_loop(
                    owner,
                    worker_stop,
                    worker_wake,
                    worker_extra,
                    derived_activity,
                    wal_path,
                    status_tx,
                )
                .await;
                Ok(())
            }
            .with_subscriber(dispatch),
        );
        let done = weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
        Self {
            stop,
            wake,
            extra_workspaces,
            status: status_rx,
            done,
        }
    }

    pub(crate) fn add_workspace(&self, workspace_id: String) {
        if let Ok(mut set) = self.extra_workspaces.lock() {
            set.insert(workspace_id);
        }
        self.wake.notify_one();
    }

    pub(crate) fn status(&self) -> watch::Receiver<SearchWarmupSnapshot> {
        self.status.clone()
    }

    pub(crate) fn begin_close(&self) {
        self.stop.cancel();
        self.wake.notify_waiters();
    }

    pub(crate) async fn close(&self) -> Result<()> {
        self.begin_close();
        self.done.clone().await
    }
}

fn read_wal_bytes(wal_path: Option<&Path>) -> u64 {
    wal_path
        .and_then(|path| std::fs::metadata(path).ok())
        .map_or(0, |meta| meta.len())
}

async fn checkpoint_sqlite_wal(owner: &Arc<Owner>, wal_path: &Path, high_water_bytes: u64) {
    let wal_path = wal_path.to_path_buf();
    let _ = owner
        .storage(move |store| {
            Box::pin(async move {
                if store.connection().get_database_backend() == DbBackend::Sqlite {
                    use weft_storage::sea_orm::sqlx;
                    let Ok(mut conn) = store
                        .connection()
                        .get_sqlite_connection_pool()
                        .acquire()
                        .await
                    else {
                        return Ok(());
                    };
                    let _ = sqlx::query(PRAGMA_WAL_JOURNAL_SIZE_LIMIT)
                        .execute(&mut *conn)
                        .await;
                    let _ = sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
                        .execute(&mut *conn)
                        .await;
                    let current_wal = std::fs::metadata(&wal_path)
                        .map(|meta| meta.len())
                        .unwrap_or(0);
                    if high_water_bytes > 0 && current_wal >= high_water_bytes {
                        let previous_timeout =
                            sqlx::query_scalar::<_, i64>("PRAGMA busy_timeout")
                                .fetch_optional(&mut *conn)
                                .await
                                .ok()
                                .flatten()
                                .unwrap_or(DEFAULT_SQLITE_BUSY_TIMEOUT_MS);
                        if sqlx::query(PRAGMA_WAL_TRUNCATE_BUSY_TIMEOUT)
                            .execute(&mut *conn)
                            .await
                            .is_ok()
                        {
                            let _ = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
                                .execute(&mut *conn)
                                .await;
                            let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                                "PRAGMA busy_timeout = {previous_timeout}"
                            )))
                            .execute(&mut *conn)
                            .await;
                        }
                    }
                }
                Ok(())
            })
        })
        .await;
}

/// Guard against unbounded SQLite WAL growth during background search indexing.
///
/// Returns `true` when search warmup may execute a step, or `false` when WAL is
/// above the guardrail (e.g. pinned by a live derived-view read snapshot) and
/// search warmup must defer until readers release and WAL truncates.
async fn wal_allows_warmup_step(
    owner: &Arc<Owner>,
    wal_path: Option<&Path>,
    derived_activity: &DerivedActivity,
    high_water_bytes: u64,
    pinned_high_water_bytes: u64,
) -> bool {
    let Some(path) = wal_path else {
        return true;
    };
    let wal_bytes = read_wal_bytes(Some(path));
    if derived_activity.is_active() && wal_bytes >= pinned_high_water_bytes {
        return false;
    }
    if wal_bytes < high_water_bytes {
        return true;
    }
    if !derived_activity.is_busy(DERIVED_QUIET_WINDOW) {
        checkpoint_sqlite_wal(owner, path, high_water_bytes).await;
    }
    read_wal_bytes(Some(path)) < high_water_bytes
}

enum StepOutcome {
    CaughtUp,
    Deferred,
    WalBackpressure,
    Closed,
    Error(ConnectError),
}

async fn step_workspace_until_caught_up(
    owner: &Arc<Owner>,
    workspace_id: &str,
    derived_activity: &DerivedActivity,
    wal_path: Option<&Path>,
    max_steps: Option<usize>,
    stop: &CancellationToken,
    owner_lifetime: &weft_core::CancellationToken,
) -> StepOutcome {
    if max_steps.is_none() && derived_activity.is_busy(DERIVED_QUIET_WINDOW) {
        return StepOutcome::Deferred;
    }
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: workspace_id.to_owned(),
    };
    let library = Library::local(owner.clone(), workspace_id);
    let catalog = library.catalog();

    let readiness = tokio::select! {
        biased;
        _ = stop.cancelled() => return StepOutcome::Closed,
        _ = owner_lifetime.cancelled() => return StepOutcome::Closed,
        res = catalog.search_readiness() => res,
    };
    let readiness = match readiness {
        Ok(readiness) => readiness,
        Err(error) => {
            return if is_closed_connect_error(&error) {
                StepOutcome::Closed
            } else {
                StepOutcome::Error(error)
            };
        }
    };

    // Yield SQLite writer priority while graph or body replication still has pending batches.
    if readiness.graph_pending > 0 || readiness.body_sync.pending_bodies > 0 {
        return StepOutcome::Deferred;
    }
    if readiness.graph_version.epoch.is_empty() || readiness.index_caught_up {
        return StepOutcome::CaughtUp;
    }

    let mut restarts = 0usize;
    let mut steps_taken = 0usize;
    let mut previous_incarnation: Option<String> = None;
    loop {
        if stop.is_cancelled() || owner_lifetime.is_cancelled() {
            return StepOutcome::Closed;
        }
        if max_steps.is_none() && derived_activity.is_busy(DERIVED_QUIET_WINDOW) {
            return StepOutcome::Deferred;
        }
        if !wal_allows_warmup_step(
            owner,
            wal_path,
            derived_activity,
            WAL_WARMUP_HIGH_WATER_BYTES,
            WAL_PINNED_HIGH_WATER_BYTES,
        )
        .await
        {
            return StepOutcome::WalBackpressure;
        }
        let state = tokio::select! {
            biased;
            _ = stop.cancelled() => return StepOutcome::Closed,
            _ = owner_lifetime.cancelled() => return StepOutcome::Closed,
            res = owner.item_state(space.clone()) => res,
        };
        match state {
            Ok(state) if state.pending > 0 => return StepOutcome::Deferred,
            Ok(_) => {}
            Err(error) => {
                return if is_closed_connect_error(&error) {
                    StepOutcome::Closed
                } else {
                    StepOutcome::Error(error)
                };
            }
        }

        let step = tokio::select! {
            biased;
            _ = stop.cancelled() => return StepOutcome::Closed,
            _ = owner_lifetime.cancelled() => return StepOutcome::Closed,
            res = catalog.step_search_warmup() => res,
        };
        match step {
            Ok(step) if step.ready => return StepOutcome::CaughtUp,
            Ok(step) => {
                steps_taken += 1;
                if max_steps.is_some_and(|limit| steps_taken >= limit) {
                    return StepOutcome::Deferred;
                }
                if previous_incarnation
                    .as_deref()
                    .is_some_and(|id| id != step.incarnation)
                {
                    restarts += 1;
                    if restarts >= MAX_STEP_RESTARTS {
                        return StepOutcome::Deferred;
                    }
                }
                previous_incarnation = Some(step.incarnation);
                tokio::task::yield_now().await;
            }
            Err(error) => {
                return if is_closed_connect_error(&error) {
                    StepOutcome::Closed
                } else {
                    StepOutcome::Error(error)
                };
            }
        }
    }
}

async fn run_warmup_loop(
    owner: Arc<Owner>,
    stop: CancellationToken,
    wake: Arc<Notify>,
    extra_workspaces: Arc<Mutex<BTreeSet<String>>>,
    derived_activity: Arc<DerivedActivity>,
    wal_path: Option<PathBuf>,
    status_tx: watch::Sender<SearchWarmupSnapshot>,
) {
    let mut changes = owner.changes();
    let owner_lifetime = owner.lifetime();
    let mut derived_deferred_since: Option<Instant> = None;
    loop {
        if stop.is_cancelled() || owner_lifetime.is_cancelled() {
            break;
        }
        let _ = changes.borrow_and_update();
        let Some(max_steps) = derived_activity.warmup_step_budget(
            DERIVED_QUIET_WINDOW,
            DERIVED_MAX_DEFERRAL,
            &mut derived_deferred_since,
        ) else {
            if !wait_next(
                &stop,
                &owner_lifetime,
                &wake,
                &mut changes,
                Some(SYNC_PENDING_RECHECK),
            )
            .await
            {
                break;
            }
            continue;
        };

        let mut workspaces = match tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = owner_lifetime.cancelled() => break,
            res = discover_trove_workspaces(&owner) => res,
        } {
            Ok(list) => list.into_iter().collect::<BTreeSet<_>>(),
            Err(error) => {
                if stop.is_cancelled() || owner_lifetime.is_cancelled() || is_closed_error(&error) {
                    break;
                }
                tracing::debug!(
                    target: "trove::search",
                    operation = "warmup_discover",
                    error = %error,
                    "background search warmup workspace discovery deferred"
                );
                status_tx.send_modify(|snap| {
                    snap.last_error = Some(error.to_string());
                });
                if !wait_next(
                    &stop,
                    &owner_lifetime,
                    &wake,
                    &mut changes,
                    Some(ERROR_BACKOFF),
                )
                .await
                {
                    break;
                }
                continue;
            }
        };
        if let Ok(extra) = extra_workspaces.lock() {
            workspaces.extend(extra.iter().cloned());
        }

        let mut deferred_for_sync = false;
        let mut deferred_for_wal = false;
        let mut had_error = false;
        let mut closed = false;
        let mut warmed_this_pass = BTreeSet::new();

        for workspace_id in workspaces {
            if stop.is_cancelled() || owner_lifetime.is_cancelled() {
                closed = true;
                break;
            }
            match step_workspace_until_caught_up(
                &owner,
                &workspace_id,
                &derived_activity,
                wal_path.as_deref(),
                max_steps,
                &stop,
                &owner_lifetime,
            )
            .await
            {
                StepOutcome::CaughtUp => {
                    warmed_this_pass.insert(workspace_id);
                }
                StepOutcome::Deferred => {
                    deferred_for_sync = true;
                }
                StepOutcome::WalBackpressure => {
                    deferred_for_wal = true;
                    break;
                }
                StepOutcome::Closed => {
                    closed = true;
                    break;
                }
                StepOutcome::Error(error) => {
                    had_error = true;
                    tracing::debug!(
                        target: "trove::search",
                        operation = "warmup_step",
                        workspace = %workspace_id,
                        error = %error,
                        "background search warmup step deferred"
                    );
                    status_tx.send_modify(|snap| {
                        snap.last_error = Some(error.to_string());
                    });
                }
            }
        }

        if closed || stop.is_cancelled() || owner_lifetime.is_cancelled() {
            break;
        }
        status_tx.send_modify(|snap| {
            snap.warmed_workspaces.extend(warmed_this_pass);
            if !deferred_for_sync && !deferred_for_wal && !had_error {
                snap.cycles_completed = snap.cycles_completed.saturating_add(1);
                snap.last_error = None;
            }
        });

        if deferred_for_wal {
            // Do not wake on `changes` or `wake`: new DB writes cannot shrink a
            // pinned WAL and would otherwise spin `wal_checkpoint(TRUNCATE)` on
            // every commit.
            if !wait_backoff(&stop, &owner_lifetime, WAL_BACKPRESSURE_RECHECK).await {
                break;
            }
            continue;
        }
        let timeout = if had_error {
            Some(ERROR_BACKOFF)
        } else if deferred_for_sync {
            Some(SYNC_PENDING_RECHECK)
        } else {
            None
        };
        if !wait_next(&stop, &owner_lifetime, &wake, &mut changes, timeout).await {
            break;
        }
    }
    status_tx.send_modify(|snap| {
        snap.running = false;
    });
}

async fn wait_backoff(
    stop: &CancellationToken,
    owner_lifetime: &weft_core::CancellationToken,
    duration: Duration,
) -> bool {
    tokio::select! {
        biased;
        _ = stop.cancelled() => false,
        _ = owner_lifetime.cancelled() => false,
        _ = tokio::time::sleep(duration) => true,
    }
}

async fn wait_next(
    stop: &CancellationToken,
    owner_lifetime: &weft_core::CancellationToken,
    wake: &Notify,
    changes: &mut watch::Receiver<std::result::Result<(), ConnectError>>,
    timeout: Option<Duration>,
) -> bool {
    let sleep = async {
        match timeout {
            Some(duration) => tokio::time::sleep(duration).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        biased;
        _ = stop.cancelled() => false,
        _ = owner_lifetime.cancelled() => false,
        _ = wake.notified() => true,
        changed = changes.changed() => changed.is_ok(),
        _ = sleep => true,
    }
}

fn is_closed_connect_error(connect: &ConnectError) -> bool {
    matches!(
        connect.code,
        ErrorCode::FailedPrecondition | ErrorCode::Unavailable | ErrorCode::Canceled
    )
}

fn is_closed_error(error: &Error) -> bool {
    matches!(error, Error::Core(connect) if is_closed_connect_error(connect))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_activity_tracks_active_guards_and_quiet_window() {
        let activity = DerivedActivity::default();
        assert!(!activity.is_busy(Duration::from_secs(3)));
        {
            let _guard = activity.begin();
            assert!(activity.is_busy(Duration::ZERO));
            assert!(activity.is_busy(Duration::from_secs(3)));
        }
        assert!(activity.is_busy(Duration::from_secs(3)));
        assert!(!activity.is_busy(Duration::ZERO));
    }

    #[test]
    fn warmup_step_budget_grants_bounded_progress_after_max_deferral() {
        let activity = DerivedActivity::default();
        let mut deferred_since = None;
        assert_eq!(
            activity.warmup_step_budget(
                Duration::from_secs(3),
                Duration::from_secs(15),
                &mut deferred_since,
            ),
            Some(None)
        );
        let _guard = activity.begin();
        assert_eq!(
            activity.warmup_step_budget(
                Duration::from_secs(3),
                Duration::from_secs(15),
                &mut deferred_since,
            ),
            None
        );
        assert!(deferred_since.is_some());
        deferred_since = Some(Instant::now() - Duration::from_secs(16));
        assert_eq!(
            activity.warmup_step_budget(
                Duration::from_secs(3),
                Duration::from_secs(15),
                &mut deferred_since,
            ),
            Some(Some(1))
        );
        assert!(deferred_since.is_none());
    }

    #[tokio::test]
    async fn wal_guard_defers_while_derived_active_and_truncates_when_idle() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("library.sqlite");
        let wal_path = dir.path().join("library.sqlite-wal");
        let db_url = format!("sqlite:{}", db_path.display());
        let owner = Owner::open(&db_url).await.unwrap();
        let activity = Arc::new(DerivedActivity::default());

        // Grow a real SQLite WAL file beyond a small test threshold.
        owner
            .storage(|store| {
                Box::pin(async move {
                    let conn = store.connection();
                    conn.execute_unprepared("PRAGMA wal_autocheckpoint = 0")
                        .await
                        .unwrap();
                    conn.execute_unprepared("CREATE TABLE wal_test (payload BLOB)")
                        .await
                        .unwrap();
                    let blob = "a".repeat(32 * 1024);
                    for _ in 0..20 {
                        conn.execute_unprepared(&format!(
                            "INSERT INTO wal_test VALUES ('{blob}')"
                        ))
                        .await
                        .unwrap();
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
        assert!(read_wal_bytes(Some(&wal_path)) > 256 * 1024);

        // 1. While a pinned derived-view activity guard is held, search warmup
        //    MUST defer instead of piling more writes onto an un-checkpointable WAL.
        let pinned_guard = activity.begin_owned();
        assert!(activity.is_active());
        assert!(
            !wal_allows_warmup_step(
                &owner,
                Some(&wal_path),
                &activity,
                128 * 1024,
                64 * 1024,
            )
            .await
        );
        drop(pinned_guard);
        assert!(!activity.is_active());

        // 2. Once derived activity is idle (past quiet window), WAL guard checkpoints
        //    and truncates the oversized WAL so search warmup can resume safely.
        {
            *activity.last_activity.lock().unwrap() = None;
        }
        assert!(
            wal_allows_warmup_step(
                &owner,
                Some(&wal_path),
                &activity,
                128 * 1024,
                64 * 1024,
            )
            .await
        );
        assert!(read_wal_bytes(Some(&wal_path)) < 128 * 1024);

        owner.close().await.unwrap();
    }
}
