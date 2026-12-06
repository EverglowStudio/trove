//! Bounded refresh coalescing and retiring-generation backpressure for derived views.
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use weft_core::service::Owner;
use weft_mount_catalog::{CatalogStore, DerivedGeneration, DerivedPhase, MAX_DERIVED_GENERATIONS};
use weft_storage::items::ItemSpaceKey;

/// Default coalescing window during rapid ingestion bursts.
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(500);
/// Default commit-head delta that flushes a coalescing window early.
pub const DEFAULT_MAX_COALESCED_HEADS: u64 = 32;
/// Retiring/total generation watermark where adaptive backpressure begins (75% of 64).
pub const DEFAULT_RETIRING_HIGH_WATER: usize = (MAX_DERIVED_GENERATIONS as usize * 3) / 4;
/// Critical generation watermark protecting against `MAX_DERIVED_GENERATIONS` exhaustion.
pub const DEFAULT_RETIRING_CRITICAL_WATER: usize = MAX_DERIVED_GENERATIONS as usize - 4;
/// Upper bound for a single backpressure wait while retiring generations drain.
pub const DEFAULT_BACKPRESSURE_WINDOW: Duration = Duration::from_secs(3);

const MAX_BOUNDARY_SLOTS: usize = 64;
const MAX_BACKPRESSURE_CYCLES: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RefreshPolicy {
    pub coalesce_window: Duration,
    pub max_coalesced_heads: u64,
    pub retiring_high_water: usize,
    pub retiring_critical_water: usize,
    pub backpressure_window: Duration,
}

impl Default for RefreshPolicy {
    fn default() -> Self {
        Self {
            coalesce_window: DEFAULT_COALESCE_WINDOW,
            max_coalesced_heads: DEFAULT_MAX_COALESCED_HEADS,
            retiring_high_water: DEFAULT_RETIRING_HIGH_WATER,
            retiring_critical_water: DEFAULT_RETIRING_CRITICAL_WATER,
            backpressure_window: DEFAULT_BACKPRESSURE_WINDOW,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GenerationPressure {
    pub total: usize,
    pub current: usize,
    pub retiring: usize,
    pub preparing: usize,
    pub ready: usize,
    pub released: usize,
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
        }
        pressure
    }

    pub fn level(self, policy: &RefreshPolicy) -> PressureLevel {
        if self.retiring >= policy.retiring_critical_water
            || self.total >= policy.retiring_critical_water
        {
            PressureLevel::Critical
        } else if self.retiring >= policy.retiring_high_water
            || self.total >= policy.retiring_high_water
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
    /// wait in a bounded coalescing/backpressure window.
    pub(crate) fn decide(
        &mut self,
        plan_digest: &str,
        now: Duration,
        current_head: Option<u64>,
        pressure: GenerationPressure,
    ) -> PacingAction {
        if self.force_flush {
            self.force_flush = false;
            return PacingAction::ProceedNow;
        }
        let level = pressure.level(&self.policy);
        let Some(state) = self.boundaries.get(plan_digest).copied() else {
            // Initial mount publication and new plan digests (rule hot-swap)
            // never pay a burst coalescing delay; only critical retiring
            // pressure applies bounded backpressure.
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
                let scale = 1u32.checked_shl(state.burst_count.min(2)).unwrap_or(4);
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

    fn current_head<'a>(
        &'a self,
        space: &'a ItemSpaceKey,
    ) -> std::pin::Pin<Box<dyn Future<Output = Option<u64>> + Send + 'a>>;

    fn pressure<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = GenerationPressure> + Send + 'a>>;

    fn wait<'a>(
        &'a self,
        duration: Duration,
        space: &'a ItemSpaceKey,
        start_head: Option<u64>,
        head_threshold: Option<u64>,
    ) -> std::pin::Pin<Box<dyn Future<Output = WaitOutcome> + Send + 'a>>;
}

struct LivePacingDriver {
    started: Instant,
    owner: Arc<Owner>,
    catalog: CatalogStore,
    mount_id: String,
    stop: CancellationToken,
    flush: Arc<Notify>,
}

impl LivePacingDriver {
    async fn read_head(owner: &Owner, space: &ItemSpaceKey) -> Option<u64> {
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
                    Ok(state.map(|row| row.change_head))
                })
            })
            .await
            .ok()
            .flatten()
    }
}

impl PacingDriver for LivePacingDriver {
    fn now(&self) -> Duration {
        self.started.elapsed()
    }

    fn current_head<'a>(
        &'a self,
        space: &'a ItemSpaceKey,
    ) -> std::pin::Pin<Box<dyn Future<Output = Option<u64>> + Send + 'a>> {
        Box::pin(Self::read_head(&self.owner, space))
    }

    fn pressure<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = GenerationPressure> + Send + 'a>> {
        Box::pin(async move {
            match self.catalog.derived_generations(&self.mount_id).await {
                Ok(rows) => GenerationPressure::from_generations(&rows),
                Err(_) => GenerationPressure::default(),
            }
        })
    }

    fn wait<'a>(
        &'a self,
        duration: Duration,
        space: &'a ItemSpaceKey,
        start_head: Option<u64>,
        head_threshold: Option<u64>,
    ) -> std::pin::Pin<Box<dyn Future<Output = WaitOutcome> + Send + 'a>> {
        Box::pin(async move {
            if self.stop.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            let flush = self.flush.notified();
            let head_watch = async {
                let (Some(start), Some(threshold)) = (start_head, head_threshold) else {
                    std::future::pending::<()>().await;
                    return;
                };
                if threshold == 0 {
                    std::future::pending::<()>().await;
                    return;
                }
                let mut changes = self.owner.changes();
                loop {
                    if changes.changed().await.is_err() {
                        std::future::pending::<()>().await;
                        return;
                    }
                    let _ = changes.borrow_and_update();
                    if let Some(head) = Self::read_head(&self.owner, space).await
                        && head.saturating_sub(start) >= threshold
                    {
                        return;
                    }
                }
            };
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => WaitOutcome::Cancelled,
                _ = flush => WaitOutcome::Flushed,
                _ = head_watch => WaitOutcome::HeadThresholdReached,
                _ = tokio::time::sleep(duration) => WaitOutcome::Elapsed,
            }
        })
    }
}

/// Shared refresh coalescing and retiring-generation backpressure controller.
pub(crate) struct RefreshPacer {
    state: Mutex<RefreshCoalescer>,
    driver: Arc<dyn PacingDriver>,
    flush: Arc<Notify>,
}

impl RefreshPacer {
    pub(crate) fn live(
        owner: Arc<Owner>,
        catalog: CatalogStore,
        mount_id: String,
        stop: CancellationToken,
        policy: RefreshPolicy,
    ) -> Self {
        let flush = Arc::new(Notify::new());
        let driver = Arc::new(LivePacingDriver {
            started: Instant::now(),
            owner,
            catalog,
            mount_id,
            stop,
            flush: flush.clone(),
        });
        Self {
            state: Mutex::new(RefreshCoalescer::new(policy)),
            driver,
            flush,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_driver(policy: RefreshPolicy, driver: Arc<dyn PacingDriver>) -> Self {
        Self {
            state: Mutex::new(RefreshCoalescer::new(policy)),
            driver,
            flush: Arc::new(Notify::new()),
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

    /// Apply bounded coalescing or retiring-generation backpressure before
    /// pinning a read snapshot. Never holds a SQLite transaction while waiting.
    pub(crate) async fn wait_before_pin(&self, plan_digest: &str, space: &ItemSpaceKey) {
        for _ in 0..MAX_BACKPRESSURE_CYCLES {
            let pressure = self.driver.pressure().await;
            let head = self.driver.current_head(space).await;
            let now = self.driver.now();
            let (action, policy, transition) = {
                let Ok(mut state) = self.state.lock() else {
                    return;
                };
                let policy = state.policy();
                let level = pressure.level(&policy);
                let transition = state.take_pressure_transition(level);
                let action = state.decide(plan_digest, now, head, pressure);
                (action, policy, transition)
            };
            if let Some(level) = transition {
                match level {
                    PressureLevel::Critical => {
                        tracing::warn!(
                            target: "trove::views",
                            category = "derived_retiring_critical",
                            retiring = pressure.retiring,
                            total = pressure.total,
                            limit = MAX_DERIVED_GENERATIONS,
                            "derived retiring generations near capacity; applying refresh backpressure"
                        );
                    }
                    PressureLevel::Elevated => {
                        tracing::warn!(
                            target: "trove::views",
                            category = "derived_retiring_backpressure",
                            retiring = pressure.retiring,
                            total = pressure.total,
                            limit = MAX_DERIVED_GENERATIONS,
                            "derived retiring generations elevated; stretching refresh coalesce window"
                        );
                    }
                    PressureLevel::Normal => {}
                }
            }
            match action {
                PacingAction::ProceedNow => return,
                PacingAction::Coalesce { wait, reason } => {
                    let threshold = match reason {
                        CoalesceReason::CriticalPressure => None,
                        CoalesceReason::Burst | CoalesceReason::ElevatedPressure => {
                            (policy.max_coalesced_heads > 0).then_some(policy.max_coalesced_heads)
                        }
                    };
                    let outcome = self.driver.wait(wait, space, head, threshold).await;
                    match outcome {
                        WaitOutcome::Cancelled
                        | WaitOutcome::Flushed
                        | WaitOutcome::HeadThresholdReached => return,
                        WaitOutcome::Elapsed => {
                            if reason != CoalesceReason::CriticalPressure {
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
        heads: Mutex<VecDeque<Option<u64>>>,
        pressures: Mutex<VecDeque<GenerationPressure>>,
        outcomes: Mutex<VecDeque<WaitOutcome>>,
        waits: Mutex<Vec<(Duration, Option<u64>)>>,
    }

    impl ScriptedDriver {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                now: Mutex::new(Duration::ZERO),
                heads: Mutex::new(VecDeque::new()),
                pressures: Mutex::new(VecDeque::new()),
                outcomes: Mutex::new(VecDeque::new()),
                waits: Mutex::new(Vec::new()),
            })
        }

        fn set_now(&self, now: Duration) {
            *self.now.lock().unwrap() = now;
        }

        fn push_step(
            &self,
            head: Option<u64>,
            pressure: GenerationPressure,
            outcome: Option<WaitOutcome>,
        ) {
            self.heads.lock().unwrap().push_back(head);
            self.pressures.lock().unwrap().push_back(pressure);
            if let Some(outcome) = outcome {
                self.outcomes.lock().unwrap().push_back(outcome);
            }
        }

        fn recorded_waits(&self) -> Vec<(Duration, Option<u64>)> {
            self.waits.lock().unwrap().clone()
        }
    }

    impl PacingDriver for ScriptedDriver {
        fn now(&self) -> Duration {
            *self.now.lock().unwrap()
        }

        fn current_head<'a>(
            &'a self,
            _space: &'a ItemSpaceKey,
        ) -> std::pin::Pin<Box<dyn Future<Output = Option<u64>> + Send + 'a>> {
            let head = self.heads.lock().unwrap().pop_front().unwrap_or(None);
            Box::pin(async move { head })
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

        fn wait<'a>(
            &'a self,
            duration: Duration,
            _space: &'a ItemSpaceKey,
            _start_head: Option<u64>,
            head_threshold: Option<u64>,
        ) -> std::pin::Pin<Box<dyn Future<Output = WaitOutcome> + Send + 'a>> {
            self.waits.lock().unwrap().push((duration, head_threshold));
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

    #[tokio::test]
    async fn first_refresh_and_rule_swap_proceed_immediately_while_bursts_coalesce() {
        let policy = RefreshPolicy {
            coalesce_window: Duration::from_millis(500),
            max_coalesced_heads: 16,
            retiring_high_water: 48,
            retiring_critical_water: 60,
            backpressure_window: Duration::from_secs(3),
        };
        let driver = ScriptedDriver::new();
        let pacer = RefreshPacer::with_driver(policy, driver.clone());
        let normal = GenerationPressure {
            total: 2,
            current: 2,
            ..Default::default()
        };

        // Initial publish/refresh for plan A proceeds immediately with zero wait.
        driver.push_step(Some(10), normal, None);
        pacer.wait_before_pin("plan-a", &space()).await;
        assert!(driver.recorded_waits().is_empty());
        pacer.record_refresh("plan-a", 10);

        // Rapid burst 100ms later with small head delta coalesces for remaining 400ms.
        driver.set_now(Duration::from_millis(100));
        driver.push_step(Some(13), normal, Some(WaitOutcome::Elapsed));
        pacer.wait_before_pin("plan-a", &space()).await;
        assert_eq!(
            driver.recorded_waits(),
            vec![(Duration::from_millis(400), Some(16))]
        );
        pacer.record_refresh("plan-a", 15);

        // A new plan digest (rule hot-swap) bypasses the burst window immediately.
        driver.set_now(Duration::from_millis(550));
        driver.push_step(Some(16), normal, None);
        pacer.wait_before_pin("plan-b", &space()).await;
        assert_eq!(driver.recorded_waits().len(), 1);

        // Reaching max_coalesced_heads flushes the burst immediately without waiting.
        driver.set_now(Duration::from_millis(600));
        driver.push_step(Some(15 + 16), normal, None);
        pacer.wait_before_pin("plan-a", &space()).await;
        assert_eq!(driver.recorded_waits().len(), 1);
    }

    #[tokio::test]
    async fn retiring_generation_pressure_applies_and_releases_backpressure_deterministically() {
        let policy = RefreshPolicy {
            coalesce_window: Duration::from_millis(500),
            max_coalesced_heads: 16,
            retiring_high_water: 48,
            retiring_critical_water: 60,
            backpressure_window: Duration::from_secs(3),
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
        driver.push_step(Some(12), elevated, Some(WaitOutcome::Elapsed));
        pacer.wait_before_pin("plan-a", &space()).await;
        assert_eq!(
            driver.recorded_waits(),
            vec![(Duration::from_millis(800), Some(16))]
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
        driver.push_step(Some(50), critical, Some(WaitOutcome::Elapsed));
        driver.push_step(Some(50), drained, None);
        pacer.wait_before_pin("plan-a", &space()).await;
        assert_eq!(
            driver.recorded_waits(),
            vec![
                (Duration::from_millis(800), Some(16)),
                (Duration::from_secs(3), None),
            ]
        );

        // Explicit immediate flush (rule swap / manual refresh) bypasses burst wait.
        pacer.record_refresh("plan-a", 50);
        pacer.notify_immediate_flush();
        driver.push_step(Some(51), critical, None);
        pacer.wait_before_pin("plan-a", &space()).await;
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
        driver.push_step(Some(1), critical, Some(WaitOutcome::Cancelled));
        pacer.wait_before_pin("plan-a", &space()).await;
        assert_eq!(driver.recorded_waits().len(), 1);
    }
}
