//! Bounded refresh coalescing, sync-priority deferral, view-priority yielding,
//! and memory/WAL/retiring-generation backpressure for derived views.
use std::{
    collections::BTreeMap,
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use weft_core::service::Owner;
use weft_mount_catalog::{CatalogStore, DerivedGeneration, DerivedPhase, MAX_DERIVED_GENERATIONS};
use weft_storage::{
    items::ItemSpaceKey,
    sea_orm::{
        ConnectionTrait, DbBackend,
        sea_query::{Alias, Expr, Query},
    },
};

/// Default coalescing window during rapid ingestion bursts.
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(500);
/// Default commit-head delta that flushes a coalescing window early.
pub const DEFAULT_MAX_COALESCED_HEADS: u64 = 32;
/// Bounded debounce window while remote sync still has `pending > 0` batches.
pub const DEFAULT_SYNC_DEBOUNCE_WINDOW: Duration = Duration::from_millis(750);
/// Bounded yield window so heavy background views defer while foreground views are dirty/compiling.
pub const DEFAULT_FOREGROUND_YIELD_WINDOW: Duration = Duration::from_millis(500);
/// Retiring/total generation watermark where adaptive backpressure begins (75% of 64).
pub const DEFAULT_RETIRING_HIGH_WATER: usize = (MAX_DERIVED_GENERATIONS as usize * 3) / 4;
/// Critical generation watermark protecting against `MAX_DERIVED_GENERATIONS` exhaustion.
pub const DEFAULT_RETIRING_CRITICAL_WATER: usize = MAX_DERIVED_GENERATIONS as usize - 4;
/// Upper bound for a single backpressure wait while retiring generations or WAL drain.
pub const DEFAULT_BACKPRESSURE_WINDOW: Duration = Duration::from_secs(3);
/// SQLite WAL active-size watermark where passive checkpointing & elevated backpressure start.
pub const DEFAULT_WAL_HIGH_WATER_BYTES: u64 = 256 * 1024 * 1024;
/// Critical SQLite WAL watermark (`< 512 MiB` steady-state guardrail).
pub const DEFAULT_WAL_CRITICAL_WATER_BYTES: u64 = 512 * 1024 * 1024;
/// Maximum realized-entry guardrail across all mounted views (8M entries).
pub const MAX_SAFE_REALIZED_ENTRIES: u64 = 8_000_000;

const MAX_BOUNDARY_SLOTS: usize = 64;
const MAX_BACKPRESSURE_CYCLES: usize = 3;

/// Scheduling priority tier for derived view refresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ViewRefreshPriority {
    /// Lightweight / interactive views (`rated`, `date-type`, `native`):
    /// scheduled strictly ahead of heavy views.
    Foreground,
    /// Heavy full-catalog views (`imported-file`, `_objects`):
    /// yield while sync is catching up or any foreground view is dirty/compiling.
    Background,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RefreshPolicy {
    pub coalesce_window: Duration,
    pub max_coalesced_heads: u64,
    pub sync_debounce_window: Duration,
    pub foreground_yield_window: Duration,
    pub retiring_high_water: usize,
    pub retiring_critical_water: usize,
    pub backpressure_window: Duration,
    pub wal_high_water_bytes: u64,
    pub wal_critical_water_bytes: u64,
    pub realized_entries_cap: u64,
}

impl Default for RefreshPolicy {
    fn default() -> Self {
        Self {
            coalesce_window: DEFAULT_COALESCE_WINDOW,
            max_coalesced_heads: DEFAULT_MAX_COALESCED_HEADS,
            sync_debounce_window: DEFAULT_SYNC_DEBOUNCE_WINDOW,
            foreground_yield_window: DEFAULT_FOREGROUND_YIELD_WINDOW,
            retiring_high_water: DEFAULT_RETIRING_HIGH_WATER,
            retiring_critical_water: DEFAULT_RETIRING_CRITICAL_WATER,
            backpressure_window: DEFAULT_BACKPRESSURE_WINDOW,
            wal_high_water_bytes: DEFAULT_WAL_HIGH_WATER_BYTES,
            wal_critical_water_bytes: DEFAULT_WAL_CRITICAL_WATER_BYTES,
            realized_entries_cap: MAX_SAFE_REALIZED_ENTRIES,
        }
    }
}

/// Live item-space watermark plus sync backlog (`pending > 0`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpaceSnapshot {
    pub change_head: u64,
    pub pending: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GenerationPressure {
    pub total: usize,
    pub current: usize,
    pub retiring: usize,
    pub preparing: usize,
    pub ready: usize,
    pub released: usize,
    pub realized_entries: u64,
    pub max_realized_entries: u64,
    pub wal_bytes: u64,
    pub dirty_foreground_views: usize,
}

impl GenerationPressure {
    pub fn from_generations(rows: &[DerivedGeneration]) -> Self {
        let mut pressure = Self {
            total: rows.len(),
            ..Self::default()
        };
        for row in rows {
            match row.phase {
                DerivedPhase::Current => pressure.current += 1,
                DerivedPhase::Retiring => pressure.retiring += 1,
                DerivedPhase::Preparing => pressure.preparing += 1,
                DerivedPhase::Ready => pressure.ready += 1,
                DerivedPhase::Released => pressure.released += 1,
            }
            if super::view_refresh_priority(&row.binding.plan) == ViewRefreshPriority::Foreground {
                let is_dirty = row.phase == DerivedPhase::Current
                    && (row.dirty.epoch != row.binding.input.version.epoch
                        || row.dirty.through != row.binding.input.version.change_head);
                if is_dirty || matches!(row.phase, DerivedPhase::Preparing | DerivedPhase::Ready) {
                    pressure.dirty_foreground_views += 1;
                }
            }
        }
        pressure
    }

    pub fn level(self, policy: &RefreshPolicy) -> PressureLevel {
        let effective_entry_cap = if self.max_realized_entries > 0 {
            self.max_realized_entries.min(policy.realized_entries_cap)
        } else {
            policy.realized_entries_cap
        };
        let entries_critical = effective_entry_cap > 0
            && self.realized_entries >= effective_entry_cap.saturating_mul(9) / 10;
        let entries_elevated = effective_entry_cap > 0
            && self.realized_entries >= effective_entry_cap.saturating_mul(3) / 4;
        let wal_critical = policy.wal_critical_water_bytes > 0
            && self.wal_bytes >= policy.wal_critical_water_bytes;
        let wal_elevated =
            policy.wal_high_water_bytes > 0 && self.wal_bytes >= policy.wal_high_water_bytes;

        if self.retiring >= policy.retiring_critical_water
            || self.total >= policy.retiring_critical_water
            || wal_critical
            || entries_critical
        {
            PressureLevel::Critical
        } else if self.retiring >= policy.retiring_high_water
            || self.total >= policy.retiring_high_water
            || wal_elevated
            || entries_elevated
        {
            PressureLevel::Elevated
        } else {
            PressureLevel::Normal
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PressureLevel {
    Normal,
    Elevated,
    Critical,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoalesceReason {
    SyncCatchup,
    ForegroundPriority,
    Burst,
    ElevatedPressure,
    CriticalPressure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PacingAction {
    ProceedNow,
    Coalesce {
        wait: Duration,
        reason: CoalesceReason,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitOutcome {
    Elapsed,
    HeadThresholdReached,
    SyncDrained,
    ForegroundIdle,
    Flushed,
    Cancelled,
}

#[derive(Clone, Copy, Debug)]
struct BoundaryState {
    last_refresh: Duration,
    last_head: u64,
    burst_count: u32,
}

#[derive(Debug)]
pub(crate) struct RefreshCoalescer {
    policy: RefreshPolicy,
    boundaries: BTreeMap<String, BoundaryState>,
    last_pressure_level: PressureLevel,
    force_flush: bool,
}

impl RefreshCoalescer {
    pub(crate) fn new(policy: RefreshPolicy) -> Self {
        Self {
            policy,
            boundaries: BTreeMap::new(),
            last_pressure_level: PressureLevel::Normal,
            force_flush: false,
        }
    }

    pub(crate) fn policy(&self) -> RefreshPolicy {
        self.policy
    }

    pub(crate) fn request_immediate_flush(&mut self) {
        self.force_flush = true;
    }

    pub(crate) fn take_pressure_transition(
        &mut self,
        level: PressureLevel,
    ) -> Option<PressureLevel> {
        if level != self.last_pressure_level {
            self.last_pressure_level = level;
            Some(level)
        } else {
            None
        }
    }

    /// Decide whether a derived boundary refresh should proceed immediately or
    /// wait in a bounded sync-catchup, view-priority, coalescing, or backpressure window.
    pub(crate) fn decide(
        &mut self,
        plan_digest: &str,
        priority: ViewRefreshPriority,
        now: Duration,
        space: Option<SpaceSnapshot>,
        pressure: GenerationPressure,
        active_foreground: usize,
    ) -> PacingAction {
        if self.force_flush {
            self.force_flush = false;
            return PacingAction::ProceedNow;
        }

        // Sync priority: while remote sync still has staged pending batches,
        // coalesce into a single post-drain target watermark rather than fighting
        // SQLite's single writer lock on every single batch.
        if space.is_some_and(|snap| snap.pending > 0) && !self.policy.sync_debounce_window.is_zero()
        {
            let wait = match priority {
                ViewRefreshPriority::Foreground => self.policy.sync_debounce_window,
                ViewRefreshPriority::Background => {
                    self.policy.sync_debounce_window.saturating_mul(2).min(
                        self.policy
                            .backpressure_window
                            .max(self.policy.sync_debounce_window),
                    )
                }
            };
            return PacingAction::Coalesce {
                wait,
                reason: CoalesceReason::SyncCatchup,
            };
        }

        // View priority: heavy background views (`_objects`, `imported-file`)
        // strictly yield while lightweight/interactive foreground views
        // (`rated`, `date-type`, `native`) are actively compiling or dirty.
        if priority == ViewRefreshPriority::Background
            && (active_foreground > 0 || pressure.dirty_foreground_views > 0)
            && !self.policy.foreground_yield_window.is_zero()
        {
            return PacingAction::Coalesce {
                wait: self.policy.foreground_yield_window,
                reason: CoalesceReason::ForegroundPriority,
            };
        }

        let level = pressure.level(&self.policy);
        let current_head = space.map(|snap| snap.change_head);
        let Some(state) = self.boundaries.get(plan_digest).copied() else {
            // Initial mount publication and new plan digests (rule hot-swap)
            // never pay a burst coalescing delay; only critical pressure applies
            // bounded backpressure.
            return match level {
                PressureLevel::Critical if !self.policy.backpressure_window.is_zero() => {
                    PacingAction::Coalesce {
                        wait: self.policy.backpressure_window,
                        reason: CoalesceReason::CriticalPressure,
                    }
                }
                _ => PacingAction::ProceedNow,
            };
        };

        let elapsed = now.saturating_sub(state.last_refresh);
        let head_delta = current_head
            .map(|head| head.saturating_sub(state.last_head))
            .unwrap_or(0);

        match level {
            PressureLevel::Critical => {
                if self.policy.backpressure_window.is_zero() {
                    PacingAction::ProceedNow
                } else {
                    PacingAction::Coalesce {
                        wait: self.policy.backpressure_window,
                        reason: CoalesceReason::CriticalPressure,
                    }
                }
            }
            PressureLevel::Elevated => {
                let window = self
                    .policy
                    .coalesce_window
                    .saturating_mul(2)
                    .max(self.policy.coalesce_window)
                    .min(self.policy.backpressure_window);
                if elapsed >= window
                    || (self.policy.max_coalesced_heads > 0
                        && head_delta >= self.policy.max_coalesced_heads)
                {
                    PacingAction::ProceedNow
                } else {
                    PacingAction::Coalesce {
                        wait: window.saturating_sub(elapsed),
                        reason: CoalesceReason::ElevatedPressure,
                    }
                }
            }
            PressureLevel::Normal => {
                if self.policy.coalesce_window.is_zero() {
                    return PacingAction::ProceedNow;
                }
                if self.policy.max_coalesced_heads > 0
                    && head_delta >= self.policy.max_coalesced_heads
                {
                    return PacingAction::ProceedNow;
                }
                // Adaptive burst scaling: consecutive back-to-back refreshes scale up
                // smoothly within `[coalesce_window, backpressure_window]`.
                let base_scale = 1u32.checked_shl(state.burst_count.min(2)).unwrap_or(4);
                let scale = match priority {
                    ViewRefreshPriority::Foreground => base_scale,
                    ViewRefreshPriority::Background => base_scale.saturating_mul(2),
                };
                let window = self.policy.coalesce_window.saturating_mul(scale).min(
                    self.policy
                        .backpressure_window
                        .max(self.policy.coalesce_window),
                );
                if elapsed >= window {
                    PacingAction::ProceedNow
                } else {
                    PacingAction::Coalesce {
                        wait: window.saturating_sub(elapsed),
                        reason: CoalesceReason::Burst,
                    }
                }
            }
        }
    }

    pub(crate) fn record_refresh(&mut self, plan_digest: &str, now: Duration, head: u64) {
        let burst_count = match self.boundaries.get(plan_digest) {
            Some(prev)
                if now.saturating_sub(prev.last_refresh)
                    <= self
                        .policy
                        .backpressure_window
                        .max(self.policy.coalesce_window.saturating_mul(4)) =>
            {
                prev.burst_count.saturating_add(1).min(4)
            }
            _ => 0,
        };
        if self.boundaries.len() >= MAX_BOUNDARY_SLOTS
            && !self.boundaries.contains_key(plan_digest)
            && let Some(oldest_key) = self
                .boundaries
                .iter()
                .min_by_key(|(_, state)| state.last_refresh)
                .map(|(key, _)| key.clone())
        {
            self.boundaries.remove(&oldest_key);
        }
        self.boundaries.insert(
            plan_digest.to_owned(),
            BoundaryState {
                last_refresh: now,
                last_head: head,
                burst_count,
            },
        );
    }
}

pub(crate) trait PacingDriver: Send + Sync {
    fn now(&self) -> Duration;

    fn space_snapshot<'a>(
        &'a self,
        space: &'a ItemSpaceKey,
    ) -> std::pin::Pin<Box<dyn Future<Output = Option<SpaceSnapshot>> + Send + 'a>>;

    fn pressure<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = GenerationPressure> + Send + 'a>>;

    fn checkpoint_wal_passive<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }

    fn wait<'a>(
        &'a self,
        duration: Duration,
        reason: CoalesceReason,
        space: &'a ItemSpaceKey,
        start_head: Option<u64>,
        head_threshold: Option<u64>,
    ) -> std::pin::Pin<Box<dyn Future<Output = WaitOutcome> + Send + 'a>>;
}

/// Target upper bound (64 MiB) on retained SQLite `-wal` file bytes after checkpoints.
const PRAGMA_WAL_JOURNAL_SIZE_LIMIT: &str = "PRAGMA journal_size_limit = 67108864";
/// Bounded busy timeout (250 ms) during `PRAGMA wal_checkpoint(TRUNCATE)` so
/// active FSKit readers are never stalled waiting on truncation.
const PRAGMA_WAL_TRUNCATE_BUSY_TIMEOUT: &str = "PRAGMA busy_timeout = 250";
/// Fallback busy timeout (ms) if reading the previous `PRAGMA busy_timeout` fails.
const DEFAULT_SQLITE_BUSY_TIMEOUT_MS: i64 = 5_000;

struct LivePacingDriver {
    started: Instant,
    owner: Arc<Owner>,
    catalog: CatalogStore,
    mount_id: String,
    wal_path: Option<PathBuf>,
    wal_high_water_bytes: u64,
    stop: CancellationToken,
    flush: Arc<Notify>,
    foreground_idle: Arc<Notify>,
}

impl LivePacingDriver {
    async fn read_space(owner: &Owner, space: &ItemSpaceKey) -> Option<SpaceSnapshot> {
        let key = space.clone();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let tx = store
                        .item_query_snapshot()
                        .await
                        .map_err(|_| weft_core::ConnectError::unavailable("item snapshot"))?;
                    let state = weft_storage::Store::item_state_in_transaction(&tx, &key)
                        .await
                        .ok();
                    let _ = tx.rollback().await;
                    Ok(state.map(|row| SpaceSnapshot {
                        change_head: row.change_head,
                        pending: row.pending,
                    }))
                })
            })
            .await
            .ok()
            .flatten()
    }

    async fn read_mount_realized_entries(owner: &Owner, mount_id: &str) -> (u64, u64) {
        use weft_storage::sea_orm::sea_query::ExprTrait;
        let mount = mount_id.to_owned();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let query = Query::select()
                        .columns([
                            Alias::new("realized_entries"),
                            Alias::new("max_realized_entries"),
                        ])
                        .from(Alias::new("weft_mount"))
                        .and_where(Expr::col(Alias::new("mount_id")).eq(&mount))
                        .to_owned();
                    let row = store.connection().query_one(&query).await.ok().flatten();
                    let counts = row
                        .and_then(|row| {
                            let realized = row.try_get::<i64>("", "realized_entries").ok()?;
                            let max = row.try_get::<i64>("", "max_realized_entries").ok()?;
                            Some((
                                u64::try_from(realized).unwrap_or(0),
                                u64::try_from(max).unwrap_or(0),
                            ))
                        })
                        .unwrap_or((0, 0));
                    Ok(counts)
                })
            })
            .await
            .unwrap_or((0, 0))
    }

    fn read_wal_bytes(&self) -> u64 {
        self.wal_path
            .as_deref()
            .and_then(|path| std::fs::metadata(path).ok())
            .map_or(0, |meta| meta.len())
    }
}

impl PacingDriver for LivePacingDriver {
    fn now(&self) -> Duration {
        self.started.elapsed()
    }

    fn space_snapshot<'a>(
        &'a self,
        space: &'a ItemSpaceKey,
    ) -> std::pin::Pin<Box<dyn Future<Output = Option<SpaceSnapshot>> + Send + 'a>> {
        Box::pin(Self::read_space(&self.owner, space))
    }

    fn pressure<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = GenerationPressure> + Send + 'a>> {
        Box::pin(async move {
            let mut pressure = match self.catalog.derived_generations(&self.mount_id).await {
                Ok(rows) => GenerationPressure::from_generations(&rows),
                Err(_) => GenerationPressure::default(),
            };
            let (realized, max_realized) =
                Self::read_mount_realized_entries(&self.owner, &self.mount_id).await;
            pressure.realized_entries = realized;
            pressure.max_realized_entries = max_realized;
            pressure.wal_bytes = self.read_wal_bytes();
            pressure
        })
    }

    fn checkpoint_wal_passive<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let wal_path = self.wal_path.clone();
            let wal_high_water_bytes = self.wal_high_water_bytes;
            let _ = self
                .owner
                .storage(move |store| {
                    Box::pin(async move {
                        if store.connection().get_database_backend() == DbBackend::Sqlite {
                            use weft_storage::sea_orm::sqlx;
                            // Hold one physical SQLite checkout across all PRAGMAs so
                            // pool connection retirement cannot split `busy_timeout`
                            // setup from `wal_checkpoint(TRUNCATE)`.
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
                            let current_wal = wal_path
                                .as_deref()
                                .and_then(|path| std::fs::metadata(path).ok())
                                .map_or(0, |meta| meta.len());
                            // `PASSIVE` checkpoints frames into the main DB but does not
                            // shrink an oversized `-wal` file until the next WAL reset.
                            // Attempt a short-timeout `TRUNCATE` on the same checkout so
                            // `-wal` actually shrinks on disk and pressure leaves Critical.
                            if wal_high_water_bytes > 0 && current_wal >= wal_high_water_bytes {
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
        })
    }

    fn wait<'a>(
        &'a self,
        duration: Duration,
        reason: CoalesceReason,
        space: &'a ItemSpaceKey,
        start_head: Option<u64>,
        head_threshold: Option<u64>,
    ) -> std::pin::Pin<Box<dyn Future<Output = WaitOutcome> + Send + 'a>> {
        Box::pin(async move {
            if self.stop.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            let flush = self.flush.notified();
            let fg_idle = async {
                if reason == CoalesceReason::ForegroundPriority {
                    self.foreground_idle.notified().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let change_watch = async {
                let mut changes = self.owner.changes();
                match reason {
                    CoalesceReason::SyncCatchup => loop {
                        if changes.changed().await.is_err() {
                            std::future::pending::<WaitOutcome>().await;
                        }
                        let _ = changes.borrow_and_update();
                        if Self::read_space(&self.owner, space)
                            .await
                            .is_some_and(|snap| snap.pending == 0)
                        {
                            return WaitOutcome::SyncDrained;
                        }
                    },
                    CoalesceReason::Burst | CoalesceReason::ElevatedPressure => {
                        let (Some(start), Some(threshold)) = (start_head, head_threshold) else {
                            return std::future::pending::<WaitOutcome>().await;
                        };
                        if threshold == 0 {
                            return std::future::pending::<WaitOutcome>().await;
                        }
                        loop {
                            if changes.changed().await.is_err() {
                                std::future::pending::<WaitOutcome>().await;
                            }
                            let _ = changes.borrow_and_update();
                            if let Some(snap) = Self::read_space(&self.owner, space).await
                                && snap.pending == 0
                                && snap.change_head.saturating_sub(start) >= threshold
                            {
                                return WaitOutcome::HeadThresholdReached;
                            }
                        }
                    }
                    CoalesceReason::ForegroundPriority | CoalesceReason::CriticalPressure => {
                        std::future::pending::<WaitOutcome>().await
                    }
                }
            };
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => WaitOutcome::Cancelled,
                _ = flush => WaitOutcome::Flushed,
                _ = fg_idle => WaitOutcome::ForegroundIdle,
                outcome = change_watch => outcome,
                _ = tokio::time::sleep(duration) => WaitOutcome::Elapsed,
            }
        })
    }
}

/// RAII guard tracking an in-flight foreground view refresh (`rated`/`date-type`/`native`).
/// Notifies deferred background views immediately when the foreground refresh completes.
pub(crate) struct ForegroundRefreshGuard {
    active: Arc<AtomicUsize>,
    idle: Arc<Notify>,
}

impl Drop for ForegroundRefreshGuard {
    fn drop(&mut self) {
        if self.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.idle.notify_waiters();
        }
    }
}

/// Shared refresh coalescing, sync/view priority, and resource backpressure controller.
pub(crate) struct RefreshPacer {
    state: Mutex<RefreshCoalescer>,
    driver: Arc<dyn PacingDriver>,
    flush: Arc<Notify>,
    active_foreground: Arc<AtomicUsize>,
    foreground_idle: Arc<Notify>,
}

impl RefreshPacer {
    pub(crate) fn live(
        owner: Arc<Owner>,
        catalog: CatalogStore,
        mount_id: String,
        wal_path: Option<PathBuf>,
        stop: CancellationToken,
        policy: RefreshPolicy,
    ) -> Self {
        let flush = Arc::new(Notify::new());
        let foreground_idle = Arc::new(Notify::new());
        let driver = Arc::new(LivePacingDriver {
            started: Instant::now(),
            owner,
            catalog,
            mount_id,
            wal_path,
            wal_high_water_bytes: policy.wal_high_water_bytes,
            stop,
            flush: flush.clone(),
            foreground_idle: foreground_idle.clone(),
        });
        Self {
            state: Mutex::new(RefreshCoalescer::new(policy)),
            driver,
            flush,
            active_foreground: Arc::new(AtomicUsize::new(0)),
            foreground_idle,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_driver(policy: RefreshPolicy, driver: Arc<dyn PacingDriver>) -> Self {
        Self {
            state: Mutex::new(RefreshCoalescer::new(policy)),
            driver,
            flush: Arc::new(Notify::new()),
            active_foreground: Arc::new(AtomicUsize::new(0)),
            foreground_idle: Arc::new(Notify::new()),
        }
    }

    /// Track an active foreground view refresh so heavy background views yield until idle.
    pub(crate) fn enter_foreground(&self) -> ForegroundRefreshGuard {
        self.active_foreground.fetch_add(1, Ordering::AcqRel);
        ForegroundRefreshGuard {
            active: self.active_foreground.clone(),
            idle: self.foreground_idle.clone(),
        }
    }

    /// Bypass any active coalescing window for an explicit rule swap or manual refresh.
    pub(crate) fn notify_immediate_flush(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.request_immediate_flush();
        }
        self.flush.notify_waiters();
    }

    /// Record a completed data refresh (`Partial` or `Full`) for burst tracking.
    pub(crate) fn record_refresh(&self, plan_digest: &str, head: u64) {
        let now = self.driver.now();
        if let Ok(mut state) = self.state.lock() {
            state.record_refresh(plan_digest, now, head);
        }
    }

    /// Apply bounded sync-catchup deferral, foreground view priority, coalescing,
    /// or WAL/retiring/realized-entry backpressure before pinning a read snapshot.
    /// Never holds a SQLite transaction while waiting.
    pub(crate) async fn wait_before_pin(
        &self,
        plan_digest: &str,
        priority: ViewRefreshPriority,
        space: &ItemSpaceKey,
    ) {
        let queued = self.driver.now();
        for cycle in 0..MAX_BACKPRESSURE_CYCLES {
            let pressure = self.driver.pressure().await;
            let snapshot = self.driver.space_snapshot(space).await;
            let now = self.driver.now();
            let active_fg = self.active_foreground.load(Ordering::Acquire);
            let (action, policy, transition) = {
                let Ok(mut state) = self.state.lock() else {
                    return;
                };
                let policy = state.policy();
                let level = pressure.level(&policy);
                let transition = state.take_pressure_transition(level);
                let action =
                    state.decide(plan_digest, priority, now, snapshot, pressure, active_fg);
                (action, policy, transition)
            };
            if policy.wal_high_water_bytes > 0 && pressure.wal_bytes >= policy.wal_high_water_bytes
            {
                self.driver.checkpoint_wal_passive().await;
            }
            if let Some(level) = transition {
                match level {
                    PressureLevel::Critical => {
                        tracing::warn!(
                            target: "trove::views",
                            category = "derived_resource_pressure_critical",
                            retiring = pressure.retiring,
                            total = pressure.total,
                            limit = MAX_DERIVED_GENERATIONS,
                            realized_entries = pressure.realized_entries,
                            max_realized_entries = pressure.max_realized_entries,
                            wal_bytes = pressure.wal_bytes,
                            wal_limit = policy.wal_critical_water_bytes,
                            "derived view resource guardrails critical; applying refresh backpressure"
                        );
                    }
                    PressureLevel::Elevated => {
                        tracing::warn!(
                            target: "trove::views",
                            category = "derived_resource_pressure_elevated",
                            retiring = pressure.retiring,
                            total = pressure.total,
                            limit = MAX_DERIVED_GENERATIONS,
                            realized_entries = pressure.realized_entries,
                            max_realized_entries = pressure.max_realized_entries,
                            wal_bytes = pressure.wal_bytes,
                            "derived view resource pressure elevated; stretching refresh coalesce window"
                        );
                    }
                    PressureLevel::Normal => {}
                }
            }
            let wait_reason = match action {
                PacingAction::ProceedNow => "proceed",
                PacingAction::Coalesce { reason, .. } => match reason {
                    CoalesceReason::CriticalPressure => "critical_pressure",
                    CoalesceReason::ElevatedPressure => "elevated_pressure",
                    CoalesceReason::SyncCatchup => "sync_catchup",
                    CoalesceReason::ForegroundPriority => "foreground_priority",
                    CoalesceReason::Burst => "burst",
                },
            };
            tracing::info!(target: "trove::views", operation = "derived_queue",
                plan_key = super::observation_key(plan_digest), cycle = cycle + 1, ?priority,
                change_head = snapshot.map(|value| value.change_head),
                pending = snapshot.map(|value| value.pending), active_foreground = active_fg,
                dirty_foreground = pressure.dirty_foreground_views, wal_bytes = pressure.wal_bytes,
                retiring = pressure.retiring, generations = pressure.total, realized_entries = pressure.realized_entries,
                queue_ms = self.driver.now().saturating_sub(queued).as_millis(),
                reason = wait_reason);
            match action {
                PacingAction::ProceedNow => return,
                PacingAction::Coalesce { wait, reason } => {
                    let threshold = match reason {
                        CoalesceReason::CriticalPressure
                        | CoalesceReason::SyncCatchup
                        | CoalesceReason::ForegroundPriority => None,
                        CoalesceReason::Burst | CoalesceReason::ElevatedPressure => {
                            (policy.max_coalesced_heads > 0).then_some(policy.max_coalesced_heads)
                        }
                    };
                    let head = snapshot.map(|snap| snap.change_head);
                    let started = self.driver.now();
                    let outcome = self.driver.wait(wait, reason, space, head, threshold).await;
                    let ended = self.driver.now();
                    tracing::info!(target: "trove::views", operation = "derived_wait",
                        plan_key = super::observation_key(plan_digest), cycle = cycle + 1, reason = wait_reason, ?outcome,
                        budget_ms = wait.as_millis(), elapsed_ms = ended.saturating_sub(started).as_millis(),
                        queue_ms = ended.saturating_sub(queued).as_millis());
                    match outcome {
                        WaitOutcome::Cancelled
                        | WaitOutcome::Flushed
                        | WaitOutcome::HeadThresholdReached => return,
                        WaitOutcome::SyncDrained | WaitOutcome::ForegroundIdle => {
                            // Re-evaluate immediately under the newly drained/idle state.
                        }
                        WaitOutcome::Elapsed => {
                            if !matches!(
                                reason,
                                CoalesceReason::CriticalPressure
                                    | CoalesceReason::SyncCatchup
                                    | CoalesceReason::ForegroundPriority
                            ) {
                                return;
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    struct ScriptedDriver {
        now: Mutex<Duration>,
        snapshots: Mutex<VecDeque<Option<SpaceSnapshot>>>,
        pressures: Mutex<VecDeque<GenerationPressure>>,
        outcomes: Mutex<VecDeque<WaitOutcome>>,
        waits: Mutex<Vec<(Duration, CoalesceReason, Option<u64>)>>,
        wal_checkpoints: AtomicUsize,
    }

    impl ScriptedDriver {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                now: Mutex::new(Duration::ZERO),
                snapshots: Mutex::new(VecDeque::new()),
                pressures: Mutex::new(VecDeque::new()),
                outcomes: Mutex::new(VecDeque::new()),
                waits: Mutex::new(Vec::new()),
                wal_checkpoints: AtomicUsize::new(0),
            })
        }

        fn set_now(&self, now: Duration) {
            *self.now.lock().unwrap() = now;
        }

        fn push_step(
            &self,
            snapshot: Option<SpaceSnapshot>,
            pressure: GenerationPressure,
            outcome: Option<WaitOutcome>,
        ) {
            self.snapshots.lock().unwrap().push_back(snapshot);
            self.pressures.lock().unwrap().push_back(pressure);
            if let Some(outcome) = outcome {
                self.outcomes.lock().unwrap().push_back(outcome);
            }
        }

        fn recorded_waits(&self) -> Vec<(Duration, CoalesceReason, Option<u64>)> {
            self.waits.lock().unwrap().clone()
        }

        fn checkpoint_count(&self) -> usize {
            self.wal_checkpoints.load(Ordering::Relaxed)
        }
    }

    impl PacingDriver for ScriptedDriver {
        fn now(&self) -> Duration {
            *self.now.lock().unwrap()
        }

        fn space_snapshot<'a>(
            &'a self,
            _space: &'a ItemSpaceKey,
        ) -> std::pin::Pin<Box<dyn Future<Output = Option<SpaceSnapshot>> + Send + 'a>> {
            let snap = self.snapshots.lock().unwrap().pop_front().unwrap_or(None);
            Box::pin(async move { snap })
        }

        fn pressure<'a>(
            &'a self,
        ) -> std::pin::Pin<Box<dyn Future<Output = GenerationPressure> + Send + 'a>> {
            let pressure = self
                .pressures
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_default();
            Box::pin(async move { pressure })
        }

        fn checkpoint_wal_passive<'a>(
            &'a self,
        ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            self.wal_checkpoints.fetch_add(1, Ordering::Relaxed);
            Box::pin(async {})
        }

        fn wait<'a>(
            &'a self,
            duration: Duration,
            reason: CoalesceReason,
            _space: &'a ItemSpaceKey,
            _start_head: Option<u64>,
            head_threshold: Option<u64>,
        ) -> std::pin::Pin<Box<dyn Future<Output = WaitOutcome> + Send + 'a>> {
            self.waits
                .lock()
                .unwrap()
                .push((duration, reason, head_threshold));
            let outcome = self
                .outcomes
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(WaitOutcome::Elapsed);
            if outcome == WaitOutcome::Elapsed {
                let mut now = self.now.lock().unwrap();
                *now += duration;
            }
            Box::pin(async move { outcome })
        }
    }

    fn space() -> ItemSpaceKey {
        ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "pacing-test".into(),
        }
    }

    fn snap(change_head: u64, pending: u32) -> Option<SpaceSnapshot> {
        Some(SpaceSnapshot {
            change_head,
            pending,
        })
    }

    #[tokio::test]
    async fn first_refresh_and_rule_swap_proceed_immediately_while_bursts_coalesce() {
        let policy = RefreshPolicy {
            coalesce_window: Duration::from_millis(500),
            max_coalesced_heads: 16,
            retiring_high_water: 48,
            retiring_critical_water: 60,
            backpressure_window: Duration::from_secs(3),
            ..RefreshPolicy::default()
        };
        let driver = ScriptedDriver::new();
        let pacer = RefreshPacer::with_driver(policy, driver.clone());
        let normal = GenerationPressure {
            total: 2,
            current: 2,
            ..Default::default()
        };

        // Initial publish/refresh for plan A proceeds immediately with zero wait.
        driver.push_step(snap(10, 0), normal, None);
        pacer
            .wait_before_pin("plan-a", ViewRefreshPriority::Foreground, &space())
            .await;
        assert!(driver.recorded_waits().is_empty());
        pacer.record_refresh("plan-a", 10);

        // Rapid burst 100ms later with small head delta coalesces for remaining 400ms.
        driver.set_now(Duration::from_millis(100));
        driver.push_step(snap(13, 0), normal, Some(WaitOutcome::Elapsed));
        pacer
            .wait_before_pin("plan-a", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(
            driver.recorded_waits(),
            vec![(Duration::from_millis(400), CoalesceReason::Burst, Some(16))]
        );
        pacer.record_refresh("plan-a", 15);

        // A new plan digest (rule hot-swap) bypasses the burst window immediately.
        driver.set_now(Duration::from_millis(550));
        driver.push_step(snap(16, 0), normal, None);
        pacer
            .wait_before_pin("plan-b", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(driver.recorded_waits().len(), 1);

        // Reaching max_coalesced_heads flushes the burst immediately without waiting.
        driver.set_now(Duration::from_millis(600));
        driver.push_step(snap(15 + 16, 0), normal, None);
        pacer
            .wait_before_pin("plan-a", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(driver.recorded_waits().len(), 1);
    }

    #[tokio::test]
    async fn sync_pending_batches_coalesce_and_background_views_yield_to_foreground_views() {
        let policy = RefreshPolicy {
            coalesce_window: Duration::from_millis(500),
            sync_debounce_window: Duration::from_millis(750),
            foreground_yield_window: Duration::from_millis(400),
            backpressure_window: Duration::from_secs(3),
            ..RefreshPolicy::default()
        };
        let driver = ScriptedDriver::new();
        let pacer = RefreshPacer::with_driver(policy, driver.clone());
        let normal = GenerationPressure {
            total: 5,
            current: 5,
            ..Default::default()
        };

        // Active sync (`pending = 4`) causes foreground view to debounce until drained (`pending = 0`).
        driver.push_step(snap(20, 4), normal, Some(WaitOutcome::SyncDrained));
        driver.push_step(snap(24, 0), normal, None);
        pacer
            .wait_before_pin("date-type", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(
            driver.recorded_waits(),
            vec![(
                Duration::from_millis(750),
                CoalesceReason::SyncCatchup,
                None
            )]
        );

        // While a foreground view is actively compiling, a background view (`_objects`) strictly yields.
        let guard = pacer.enter_foreground();
        let mut step_waits = RefreshCoalescer::new(policy);
        assert_eq!(
            step_waits.decide(
                "_objects",
                ViewRefreshPriority::Background,
                Duration::ZERO,
                snap(24, 0),
                normal,
                1,
            ),
            PacingAction::Coalesce {
                wait: Duration::from_millis(400),
                reason: CoalesceReason::ForegroundPriority,
            }
        );
        drop(guard);

        // Dirty foreground views in catalog also defer background views even without an in-flight guard.
        let dirty_fg = GenerationPressure {
            dirty_foreground_views: 2,
            ..normal
        };
        driver.push_step(snap(24, 0), dirty_fg, Some(WaitOutcome::Elapsed));
        driver.push_step(snap(24, 0), normal, None);
        pacer
            .wait_before_pin("_objects", ViewRefreshPriority::Background, &space())
            .await;
        assert_eq!(
            driver.recorded_waits()[1],
            (
                Duration::from_millis(400),
                CoalesceReason::ForegroundPriority,
                None
            )
        );
    }

    #[tokio::test]
    async fn queue_reports_actual_wait_and_release_without_plan_text() {
        use tracing::instrument::WithSubscriber;
        use weft_host_logging::{ACTIVE_FILE, Logging};

        let temp = tempfile::tempdir().unwrap();
        let log = Logging::open(temp.path(), "info").unwrap();
        let driver = ScriptedDriver::new();
        let pacer = RefreshPacer::with_driver(RefreshPolicy::default(), driver.clone());
        driver.push_step(
            snap(20, 4),
            GenerationPressure::default(),
            Some(WaitOutcome::Elapsed),
        );
        driver.push_step(snap(24, 0), GenerationPressure::default(), None);
        pacer
            .wait_before_pin("private-plan", ViewRefreshPriority::Foreground, &space())
            .with_subscriber(log.dispatch())
            .await;
        log.close().await.unwrap();
        let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
        assert!(!output.contains("private-plan"));
        let events: Vec<_> = output
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].clone())
            .collect();
        assert_eq!(events[0]["pending"], 4);
        assert_eq!(events[1]["reason"], "sync_catchup");
        assert_eq!(events[1]["elapsed_ms"], 750);
        assert_eq!(events[2]["queue_ms"], 750);
        assert_eq!(events[2]["change_head"], 24);
        assert_eq!(events[2]["reason"], "proceed");
    }

    #[tokio::test]
    async fn wal_512mib_and_8m_entry_guardrails_trigger_backpressure_and_passive_checkpoint() {
        let policy = RefreshPolicy::default();
        let driver = ScriptedDriver::new();
        let pacer = RefreshPacer::with_driver(policy, driver.clone());

        // WAL >= 512 MiB triggers Critical backpressure AND passive WAL checkpoint.
        let wal_critical = GenerationPressure {
            total: 5,
            current: 5,
            wal_bytes: DEFAULT_WAL_CRITICAL_WATER_BYTES,
            ..Default::default()
        };
        let wal_healthy = GenerationPressure {
            total: 5,
            current: 5,
            wal_bytes: 32 * 1024 * 1024,
            ..Default::default()
        };
        assert_eq!(wal_critical.level(&policy), PressureLevel::Critical);
        driver.push_step(snap(50, 0), wal_critical, Some(WaitOutcome::Elapsed));
        driver.push_step(snap(50, 0), wal_healthy, None);
        pacer
            .wait_before_pin("plan-wal", ViewRefreshPriority::Background, &space())
            .await;
        assert_eq!(driver.checkpoint_count(), 1);
        assert_eq!(
            driver.recorded_waits(),
            vec![(
                policy.backpressure_window,
                CoalesceReason::CriticalPressure,
                None
            )]
        );

        // 8M realized-entry guardrail: 75% (6M) is Elevated, 90% (7.2M) is Critical.
        let entries_elevated = GenerationPressure {
            realized_entries: 6_000_000,
            max_realized_entries: MAX_SAFE_REALIZED_ENTRIES,
            ..Default::default()
        };
        let entries_critical = GenerationPressure {
            realized_entries: 7_200_000,
            max_realized_entries: MAX_SAFE_REALIZED_ENTRIES,
            ..Default::default()
        };
        assert_eq!(entries_elevated.level(&policy), PressureLevel::Elevated);
        assert_eq!(entries_critical.level(&policy), PressureLevel::Critical);
    }

    #[tokio::test]
    async fn retiring_generation_pressure_applies_and_releases_backpressure_deterministically() {
        let policy = RefreshPolicy {
            coalesce_window: Duration::from_millis(500),
            max_coalesced_heads: 16,
            retiring_high_water: 48,
            retiring_critical_water: 60,
            backpressure_window: Duration::from_secs(3),
            ..RefreshPolicy::default()
        };
        let driver = ScriptedDriver::new();
        let pacer = RefreshPacer::with_driver(policy, driver.clone());
        pacer.record_refresh("plan-a", 10);

        // Elevated retiring pressure stretches coalesce window to 2x (1000ms).
        let elevated = GenerationPressure {
            total: 50,
            current: 2,
            retiring: 48,
            ..Default::default()
        };
        driver.set_now(Duration::from_millis(200));
        driver.push_step(snap(12, 0), elevated, Some(WaitOutcome::Elapsed));
        pacer
            .wait_before_pin("plan-a", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(
            driver.recorded_waits(),
            vec![(
                Duration::from_millis(800),
                CoalesceReason::ElevatedPressure,
                Some(16)
            )]
        );

        // Critical retiring pressure holds without head-threshold early flush until
        // pressure drops below critical watermark on the next check.
        let critical = GenerationPressure {
            total: 62,
            current: 2,
            retiring: 60,
            ..Default::default()
        };
        let drained = GenerationPressure {
            total: 4,
            current: 2,
            retiring: 2,
            ..Default::default()
        };
        driver.push_step(snap(50, 0), critical, Some(WaitOutcome::Elapsed));
        driver.push_step(snap(50, 0), drained, None);
        pacer
            .wait_before_pin("plan-a", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(
            driver.recorded_waits(),
            vec![
                (
                    Duration::from_millis(800),
                    CoalesceReason::ElevatedPressure,
                    Some(16)
                ),
                (
                    Duration::from_secs(3),
                    CoalesceReason::CriticalPressure,
                    None
                ),
            ]
        );

        // Explicit immediate flush (rule swap / manual refresh) bypasses burst wait.
        pacer.record_refresh("plan-a", 50);
        pacer.notify_immediate_flush();
        driver.push_step(snap(51, 0), critical, None);
        pacer
            .wait_before_pin("plan-a", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(driver.recorded_waits().len(), 2);
    }

    #[tokio::test]
    async fn cancellation_interrupts_backpressure_immediately() {
        let policy = RefreshPolicy::default();
        let driver = ScriptedDriver::new();
        let pacer = RefreshPacer::with_driver(policy, driver.clone());
        let critical = GenerationPressure {
            total: 63,
            current: 2,
            retiring: 61,
            ..Default::default()
        };
        driver.push_step(snap(1, 0), critical, Some(WaitOutcome::Cancelled));
        pacer
            .wait_before_pin("plan-a", ViewRefreshPriority::Foreground, &space())
            .await;
        assert_eq!(driver.recorded_waits().len(), 1);
    }

    #[tokio::test]
    async fn live_wal_checkpoint_truncates_oversized_wal_file_on_disk() {
        use weft_storage::sea_orm::Statement;
        let dir = tempfile::tempdir().unwrap();
        let host =
            crate::TroveHost::initialize(crate::mount::tests::library(&dir.path().join("library")))
                .await
                .unwrap();
        let config = crate::mount::tests::config(&host, dir.path().join("unused")).await;
        let mount = host
            .files()
            .initialize_mount(config.options())
            .await
            .unwrap();
        let owner = host.files().owner();
        let wal_path = host.files().root().join("library.sqlite-wal");
        let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();

        // Write enough frames without autocheckpoint so `-wal` exceeds 64 KiB on disk.
        let before_timeout: i64 = owner
            .storage(|store| {
                Box::pin(async move {
                    let conn = store.connection();
                    let timeout = conn
                        .query_one_raw(Statement::from_string(
                            DbBackend::Sqlite,
                            "PRAGMA busy_timeout",
                        ))
                        .await
                        .unwrap()
                        .unwrap()
                        .try_get_by_index::<i64>(0)
                        .unwrap();
                    conn.execute_unprepared("PRAGMA wal_autocheckpoint = 0")
                        .await
                        .unwrap();
                    conn.execute_unprepared("CREATE TABLE wal_pad (payload BLOB)")
                        .await
                        .unwrap();
                    let blob = "x".repeat(32_768);
                    for _ in 0..8 {
                        conn.execute_unprepared(&format!("INSERT INTO wal_pad VALUES ('{blob}')"))
                            .await
                            .unwrap();
                    }
                    Ok(timeout)
                })
            })
            .await
            .unwrap();

        let before_wal = std::fs::metadata(&wal_path).map_or(0, |meta| meta.len());
        assert!(
            before_wal >= 64 * 1024,
            "expected test -wal >= 64 KiB before checkpoint, got {before_wal}"
        );

        let driver = LivePacingDriver {
            started: Instant::now(),
            owner: owner.clone(),
            catalog,
            mount_id: "mount-wal-test".into(),
            wal_path: Some(wal_path.clone()),
            wal_high_water_bytes: 64 * 1024,
            stop: CancellationToken::new(),
            flush: Arc::new(Notify::new()),
            foreground_idle: Arc::new(Notify::new()),
        };
        driver.checkpoint_wal_passive().await;

        let after_wal = std::fs::metadata(&wal_path).map_or(0, |meta| meta.len());
        assert!(
            after_wal < 64 * 1024,
            "checkpoint must truncate oversized -wal below high water, got {after_wal}"
        );
        let after_timeout: i64 = owner
            .storage(|store| {
                Box::pin(async move {
                    Ok(store
                        .connection()
                        .query_one_raw(Statement::from_string(
                            DbBackend::Sqlite,
                            "PRAGMA busy_timeout",
                        ))
                        .await
                        .unwrap()
                        .unwrap()
                        .try_get_by_index::<i64>(0)
                        .unwrap())
                })
            })
            .await
            .unwrap();
        assert_eq!(
            after_timeout, before_timeout,
            "checkpoint must restore PRAGMA busy_timeout"
        );
        mount.close().await.unwrap();
        host.close().await.unwrap();
    }
}
