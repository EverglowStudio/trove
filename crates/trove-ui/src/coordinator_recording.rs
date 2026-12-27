//! Opt-in (`flight-recording`) multi-session `RSB1` bundle export, in-situ
//! `BridgeCausalEvent` recording, authorization-generation revocation (R13),
//! distinct `session_instance_id` lifecycle tracking (R12), quiescent M2 cut
//! certification (R11), global archive budgets, A1 user timeline projection,
//! and A2 synthetic action script export for [`super::TroveUiCoordinator`].

use crate::{
    action_center::ActionCenter, connection::ConnectionSession, error::PaneId,
    inspector::InspectorSession, media_stage::MediaStageSession,
    thumbnails::ThumbnailWindowSession, view_session::ViewSession, workspace::WorkspaceSession,
};
use futures::FutureExt;
use rust_state::{
    BridgeCausalEvent, BridgeCausalOutcome, Engine, RuntimeFeature,
    recording::{
        FlightConfig, FlightError, FlightReplayable, Integrity, RecordingPolicy, RecordingProfile,
        ReplayLimits, ReplayPlayer, TapeMeta,
        bundle::{
            A1TimelineEntry, ActionScriptEntry, BundleLogEntry, BundleManifest,
            CausalDeliveryOutcome, CausalLink, ConsistencyMode, GlobalEventEntry, RsBundle,
            SessionSpan, project_a1_user_timeline, verify_causal_closure,
        },
    },
};
use std::{
    collections::{BTreeMap, VecDeque},
    mem::size_of,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

/// Maximum number of in-situ `BridgeCausalEvent` edges retained in memory.
pub const MAX_CAUSAL_EDGES: usize = 4096;
/// Maximum number of retired pane session tapes retained for R12 replay export.
pub const MAX_RETIRED_SESSIONS: usize = 64;
/// Default aggregate resident byte budget across retired archives (including decoded indexes).
pub const DEFAULT_MAX_RETIRED_BYTES: usize = 64 * 1024 * 1024;
/// Default aggregate event budget across retired archives.
pub const DEFAULT_MAX_RETIRED_EVENTS: u64 = 100_000;
/// Maximum number of concurrent `RSB1` bundle exports allowed per coordinator.
pub const MAX_CONCURRENT_EXPORTS: usize = 2;
/// Default bounded quiescence wait (ms) before cutting an `M2CausalClosed` bundle under load.
#[allow(dead_code)]
pub const DEFAULT_QUIESCENCE_TIMEOUT_MS: u64 = 1_500;

#[derive(Clone, Debug)]
pub(crate) struct SessionMeta {
    pub instance_id: u64,
    pub kind: &'static str,
    pub created_global_seq: u64,
    pub recorded: bool,
    /// True only when the engine provably had 0 emitted facts when recording began.
    pub fact_cursor_baseline_zero: bool,
}

#[derive(Clone)]
pub(crate) enum CoordinatorEngineRef {
    Connection(Arc<Engine<ConnectionSession>>),
    Workspace(Arc<Engine<WorkspaceSession>>),
    ActionCenter(Arc<Engine<ActionCenter>>),
    Thumbnails(Arc<Engine<ThumbnailWindowSession>>),
    View(Arc<Engine<ViewSession>>),
    Media(Arc<Engine<MediaStageSession>>),
    Inspector(Arc<Engine<InspectorSession>>),
}

impl CoordinatorEngineRef {
    pub fn has_zero_facts(&self) -> bool {
        match self {
            Self::Connection(e) => engine_has_zero_facts(e),
            Self::Workspace(e) => engine_has_zero_facts(e),
            Self::ActionCenter(e) => engine_has_zero_facts(e),
            Self::Thumbnails(e) => engine_has_zero_facts(e),
            Self::View(e) => engine_has_zero_facts(e),
            Self::Media(e) => engine_has_zero_facts(e),
            Self::Inspector(e) => engine_has_zero_facts(e),
        }
    }

    pub async fn enable(
        &self,
        config: &FlightConfig,
        meta: &SessionMeta,
    ) -> Result<(), FlightError> {
        match self {
            Self::Connection(e) => enable_engine_recording(e, config, meta).await,
            Self::Workspace(e) => enable_engine_recording(e, config, meta).await,
            Self::ActionCenter(e) => enable_engine_recording(e, config, meta).await,
            Self::Thumbnails(e) => enable_engine_recording(e, config, meta).await,
            Self::View(e) => enable_engine_recording(e, config, meta).await,
            Self::Media(e) => enable_engine_recording(e, config, meta).await,
            Self::Inspector(e) => enable_engine_recording(e, config, meta).await,
        }
    }

    pub async fn revoke(&self) -> Result<(), FlightError> {
        match self {
            Self::Connection(e) => e.revoke_flight_recording().await,
            Self::Workspace(e) => e.revoke_flight_recording().await,
            Self::ActionCenter(e) => e.revoke_flight_recording().await,
            Self::Thumbnails(e) => e.revoke_flight_recording().await,
            Self::View(e) => e.revoke_flight_recording().await,
            Self::Media(e) => e.revoke_flight_recording().await,
            Self::Inspector(e) => e.revoke_flight_recording().await,
        }
    }

    pub async fn export(
        &self,
        meta: &SessionMeta,
        ended_from_tape: bool,
        explicit_ended_global_seq: Option<u64>,
        tape_meta: TapeMeta,
        limits: &ReplayLimits,
    ) -> Result<Arc<DecodedSessionIndex>, FlightError> {
        match self {
            Self::Connection(e) => {
                export_session_index(
                    e,
                    meta,
                    ended_from_tape,
                    explicit_ended_global_seq,
                    tape_meta,
                    limits,
                )
                .await
            }
            Self::Workspace(e) => {
                export_session_index(
                    e,
                    meta,
                    ended_from_tape,
                    explicit_ended_global_seq,
                    tape_meta,
                    limits,
                )
                .await
            }
            Self::ActionCenter(e) => {
                export_session_index(
                    e,
                    meta,
                    ended_from_tape,
                    explicit_ended_global_seq,
                    tape_meta,
                    limits,
                )
                .await
            }
            Self::Thumbnails(e) => {
                export_session_index(
                    e,
                    meta,
                    ended_from_tape,
                    explicit_ended_global_seq,
                    tape_meta,
                    limits,
                )
                .await
            }
            Self::View(e) => {
                export_session_index(
                    e,
                    meta,
                    ended_from_tape,
                    explicit_ended_global_seq,
                    tape_meta,
                    limits,
                )
                .await
            }
            Self::Media(e) => {
                export_session_index(
                    e,
                    meta,
                    ended_from_tape,
                    explicit_ended_global_seq,
                    tape_meta,
                    limits,
                )
                .await
            }
            Self::Inspector(e) => {
                export_session_index(
                    e,
                    meta,
                    ended_from_tape,
                    explicit_ended_global_seq,
                    tape_meta,
                    limits,
                )
                .await
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct RetiringSessionMeta {
    pub meta: SessionMeta,
    pub auth_generation: u64,
    pub engine: CoordinatorEngineRef,
}

#[derive(Clone, Debug)]
pub(crate) struct RecordedCausalEdge {
    pub source_instance: u64,
    pub fact_cursor: u64,
    pub rule: String,
    pub delivery_index: u64,
    pub target_instance: Option<u64>,
    pub target_sequence: Option<u64>,
    pub outcome: CausalDeliveryOutcome,
}

#[derive(Clone, Debug)]
pub(crate) struct DecodedSessionIndex {
    pub span: SessionSpan,
    pub tape_bytes: Arc<Vec<u8>>,
    pub global_entries: Vec<GlobalEventEntry>,
    pub fact_to_event: BTreeMap<u64, u64>,
    pub seq_to_event: BTreeMap<u64, u64>,
    /// True only when `fact_cursor_baseline_zero` held and `evicted_prefix_events == 0`.
    pub exact_fact_cursors: bool,
    pub estimated_bytes: usize,
}

impl DecodedSessionIndex {
    fn compute_estimated_bytes(
        tape_len: usize,
        global_entries: &[GlobalEventEntry],
        fact_to_event_len: usize,
        seq_to_event_len: usize,
    ) -> usize {
        let entries_bytes = global_entries.len().saturating_mul(
            size_of::<GlobalEventEntry>() + 24, // typical action_name / correlation overhead
        );
        let map_bytes = fact_to_event_len
            .saturating_add(seq_to_event_len)
            .saturating_mul(size_of::<(u64, u64)>() + 16);
        tape_len
            .saturating_add(entries_bytes)
            .saturating_add(map_bytes)
            .saturating_add(size_of::<SessionSpan>())
    }
}

/// Per-Bridge FIFO delivery tracker pairing each pre-await mapped route item with its
/// immutable `target_instance`, `auth_generation`, and whether recording was enabled.
/// Dropping the tracker when the Bridge task terminates cleanly releases any pending counts.
#[derive(Clone)]
pub(crate) struct BridgeDeliveryTracker {
    state: Arc<Mutex<CoordinatorRecording>>,
    pending: Arc<Mutex<VecDeque<(u64, u64, bool)>>>,
}

impl BridgeDeliveryTracker {
    pub fn new(state: Arc<Mutex<CoordinatorRecording>>) -> Self {
        Self {
            state,
            pending: Arc::new(Mutex::new(VecDeque::new())),
        }
    }

    /// Atomically filter/map candidate immutable target instance IDs under the recording lock,
    /// increment in-flight counters before any async dispatch, and queue FIFO tracking entries.
    pub fn begin_mapped<T>(
        &self,
        candidates: &[u64],
        mut map_fn: impl FnMut(&CoordinatorRecording, u64) -> Vec<T>,
    ) -> Vec<(u64, T)> {
        if candidates.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut accepted = Vec::new();
        let (auth_gen, enabled) = {
            let mut rec = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for &target_instance in candidates {
                for item in map_fn(&rec, target_instance) {
                    rec.increment_in_flight(target_instance);
                    accepted.push(target_instance);
                    out.push((target_instance, item));
                }
            }
            (rec.auth_generation.load(Ordering::Acquire), rec.enabled)
        };
        if !accepted.is_empty() {
            let mut queue = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            for target_instance in accepted {
                queue.push_back((target_instance, auth_gen, enabled));
            }
        }
        out
    }

    /// Finish one delivery inside `on_causal_delivery`, attributing strictly to the
    /// immutable pre-await `target_instance` and dropping stale pre-revoke edges.
    pub fn finish_item(&self, source_instance: u64, event: BridgeCausalEvent) {
        let popped = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front();
        let fallback_target = event
            .target_key
            .as_deref()
            .and_then(|raw| raw.parse::<u64>().ok());
        let (target_instance, captured_auth_gen, was_enabled) = match popped {
            Some((ti, gen_id, enabled)) => (Some(ti), Some(gen_id), enabled),
            None => (fallback_target, None, false),
        };

        let mut rec = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ti) = target_instance {
            rec.decrement_in_flight(ti);
        }
        let current_auth_gen = rec.auth_generation.load(Ordering::Acquire);
        if !rec.enabled || !was_enabled || captured_auth_gen != Some(current_auth_gen) {
            return;
        }
        // Cross-check the immutable key formatted by GroupSink when present.
        let verified_target = match (target_instance, fallback_target) {
            (Some(a), Some(b)) if a != b => None,
            (Some(a), _) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        rec.push_causal_edge(RecordedCausalEdge {
            source_instance,
            fact_cursor: event.fact_cursor,
            rule: event.rule.to_owned(),
            delivery_index: event.delivery_index,
            target_instance: verified_target,
            target_sequence: event.target_sequence,
            outcome: map_causal_outcome(&event.outcome),
        });
    }
}

impl Drop for BridgeDeliveryTracker {
    fn drop(&mut self) {
        // Release in-flight accounting if a Bridge is cancelled mid-delivery.
        if Arc::strong_count(&self.pending) == 1 {
            let drained: Vec<(u64, u64, bool)> = self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drain(..)
                .collect();
            if !drained.is_empty() {
                let mut rec = self.state.lock().unwrap_or_else(|e| e.into_inner());
                for (ti, _, _) in drained {
                    rec.decrement_in_flight(ti);
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ArchiveLimits {
    pub max_retired_sessions: usize,
    pub max_retired_bytes: usize,
    pub max_retired_events: u64,
}

impl Default for ArchiveLimits {
    fn default() -> Self {
        Self {
            max_retired_sessions: MAX_RETIRED_SESSIONS,
            max_retired_bytes: DEFAULT_MAX_RETIRED_BYTES,
            max_retired_events: DEFAULT_MAX_RETIRED_EVENTS,
        }
    }
}

pub(crate) struct CoordinatorRecording {
    pub enabled: bool,
    pub auth_generation: Arc<AtomicU64>,
    pub last_lifecycle_seq: u64,
    pub last_lifecycle_task: Option<rust_runtime::SharedTask<()>>,
    pub topology_version: u64,
    pub config: FlightConfig,
    pub global_sequence: Arc<AtomicU64>,
    pub next_instance_id: Arc<AtomicU64>,
    pub in_flight_deliveries: Arc<AtomicU64>,
    pub in_flight_by_target: BTreeMap<u64, u64>,
    pub delivery_notify: Arc<tokio::sync::Notify>,
    pub connection: SessionMeta,
    pub workspace: SessionMeta,
    pub action_center: SessionMeta,
    pub thumbnails: SessionMeta,
    pub active_views: BTreeMap<PaneId, SessionMeta>,
    pub active_media: BTreeMap<PaneId, SessionMeta>,
    pub active_inspectors: BTreeMap<PaneId, SessionMeta>,
    pub retiring_sessions: BTreeMap<u64, RetiringSessionMeta>,
    pub retired_sessions: VecDeque<Arc<DecodedSessionIndex>>,
    pub retired_bytes: usize,
    pub retired_events: u64,
    pub retired_sessions_evicted: bool,
    pub archive_limits: ArchiveLimits,
    pub archive_failures: Vec<String>,
    pub causal_edges: VecDeque<RecordedCausalEdge>,
    pub causal_edges_evicted: bool,
}

impl CoordinatorRecording {
    pub fn new() -> Self {
        let global_sequence = Arc::new(AtomicU64::new(0));
        let next_instance_id = Arc::new(AtomicU64::new(1));
        let alloc = |seq: &AtomicU64| seq.fetch_add(1, Ordering::AcqRel);
        let config = FlightConfig::default().with_global_sequence(Arc::clone(&global_sequence));
        let mk_core = |id: u64, kind: &'static str| SessionMeta {
            instance_id: id,
            kind,
            created_global_seq: 0,
            recorded: false,
            fact_cursor_baseline_zero: false,
        };
        let connection = mk_core(alloc(&next_instance_id), "connection");
        let workspace = mk_core(alloc(&next_instance_id), "workspace");
        let action_center = mk_core(alloc(&next_instance_id), "action_center");
        let thumbnails = mk_core(alloc(&next_instance_id), "thumbnails");
        Self {
            enabled: false,
            auth_generation: Arc::new(AtomicU64::new(1)),
            last_lifecycle_seq: 0,
            last_lifecycle_task: None,
            topology_version: 0,
            config,
            global_sequence,
            next_instance_id,
            in_flight_deliveries: Arc::new(AtomicU64::new(0)),
            in_flight_by_target: BTreeMap::new(),
            delivery_notify: Arc::new(tokio::sync::Notify::new()),
            connection,
            workspace,
            action_center,
            thumbnails,
            active_views: BTreeMap::new(),
            active_media: BTreeMap::new(),
            active_inspectors: BTreeMap::new(),
            retiring_sessions: BTreeMap::new(),
            retired_sessions: VecDeque::new(),
            retired_bytes: 0,
            retired_events: 0,
            retired_sessions_evicted: false,
            archive_limits: ArchiveLimits::default(),
            archive_failures: Vec::new(),
            causal_edges: VecDeque::new(),
            causal_edges_evicted: false,
        }
    }

    pub fn alloc_pane(&self, kind: &'static str) -> SessionMeta {
        // `BundleTimelineIndex` treats `created_global_seq` as inclusive (`gseq >= created`),
        // so a newly spawned pane starts strictly after the last emitted global event.
        SessionMeta {
            instance_id: self.next_instance_id.fetch_add(1, Ordering::AcqRel),
            kind,
            created_global_seq: self
                .global_sequence
                .load(Ordering::Acquire)
                .saturating_add(1),
            recorded: false,
            fact_cursor_baseline_zero: false,
        }
    }

    pub fn increment_in_flight(&mut self, target_instance: u64) {
        self.in_flight_deliveries.fetch_add(1, Ordering::AcqRel);
        let slot = self.in_flight_by_target.entry(target_instance).or_insert(0);
        *slot = slot.saturating_add(1);
    }

    pub fn decrement_in_flight(&mut self, target_instance: u64) {
        let _ = self
            .in_flight_deliveries
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        if let Some(slot) = self.in_flight_by_target.get_mut(&target_instance) {
            *slot = slot.saturating_sub(1);
            if *slot == 0 {
                self.in_flight_by_target.remove(&target_instance);
            }
        }
        self.delivery_notify.notify_waiters();
    }

    pub fn push_causal_edge(&mut self, edge: RecordedCausalEdge) {
        if self.causal_edges.len() >= MAX_CAUSAL_EDGES {
            self.causal_edges.pop_front();
            self.causal_edges_evicted = true;
        }
        self.causal_edges.push_back(edge);
    }

    pub fn is_active_view(&self, instance_id: u64) -> bool {
        self.active_views
            .values()
            .any(|m| m.instance_id == instance_id)
    }

    pub fn is_active_inspector(&self, instance_id: u64) -> bool {
        self.active_inspectors
            .values()
            .any(|m| m.instance_id == instance_id)
    }

    pub fn active_media_pane_id(&self, instance_id: u64) -> Option<&str> {
        self.active_media
            .iter()
            .find(|(_, m)| m.instance_id == instance_id)
            .map(|(pid, _)| pid.as_str())
    }

    pub fn set_archive_limits(&mut self, limits: ArchiveLimits) {
        self.archive_limits = limits;
        self.trim_retired_to_limits();
    }

    fn trim_retired_to_limits(&mut self) {
        while self.retired_sessions.len() > self.archive_limits.max_retired_sessions
            || self.retired_bytes > self.archive_limits.max_retired_bytes
            || self.retired_events > self.archive_limits.max_retired_events
        {
            let Some(evicted) = self.retired_sessions.pop_front() else {
                break;
            };
            self.retired_bytes = self.retired_bytes.saturating_sub(evicted.estimated_bytes);
            self.retired_events = self.retired_events.saturating_sub(evicted.span.event_count);
            self.retired_sessions_evicted = true;
        }
    }

    pub fn push_retired(&mut self, retired: Arc<DecodedSessionIndex>) {
        let entry_bytes = retired.estimated_bytes;
        let entry_events = retired.span.event_count;
        if self.archive_limits.max_retired_sessions == 0
            || entry_bytes > self.archive_limits.max_retired_bytes
            || entry_events > self.archive_limits.max_retired_events
        {
            self.retired_sessions_evicted = true;
            return;
        }
        while self.retired_sessions.len() >= self.archive_limits.max_retired_sessions
            || self.retired_bytes.saturating_add(entry_bytes)
                > self.archive_limits.max_retired_bytes
            || self.retired_events.saturating_add(entry_events)
                > self.archive_limits.max_retired_events
        {
            let Some(evicted) = self.retired_sessions.pop_front() else {
                break;
            };
            self.retired_bytes = self.retired_bytes.saturating_sub(evicted.estimated_bytes);
            self.retired_events = self.retired_events.saturating_sub(evicted.span.event_count);
            self.retired_sessions_evicted = true;
        }
        self.retired_bytes = self.retired_bytes.saturating_add(entry_bytes);
        self.retired_events = self.retired_events.saturating_add(entry_events);
        self.retired_sessions.push_back(retired);
    }

    /// Synchronously invalidate all active exports, disable collection, and wipe
    /// retired archives, retiring entries, causal edges, and recorded flags (R13).
    pub fn revoke_sync(&mut self) -> u64 {
        let next = self.auth_generation.fetch_add(1, Ordering::AcqRel) + 1;
        self.enabled = false;
        self.causal_edges.clear();
        self.causal_edges_evicted = false;
        self.retiring_sessions.clear();
        self.retired_sessions.clear();
        self.retired_bytes = 0;
        self.retired_events = 0;
        self.retired_sessions_evicted = false;
        self.archive_failures.clear();
        self.connection.recorded = false;
        self.connection.fact_cursor_baseline_zero = false;
        self.workspace.recorded = false;
        self.workspace.fact_cursor_baseline_zero = false;
        self.action_center.recorded = false;
        self.action_center.fact_cursor_baseline_zero = false;
        self.thumbnails.recorded = false;
        self.thumbnails.fact_cursor_baseline_zero = false;
        for meta in self
            .active_views
            .values_mut()
            .chain(self.active_media.values_mut())
            .chain(self.active_inspectors.values_mut())
        {
            meta.recorded = false;
            meta.fact_cursor_baseline_zero = false;
        }
        // Wake any bounded quiescence waiters immediately so revocation fails closed.
        self.delivery_notify.notify_waiters();
        next
    }

    pub fn validate_enabled_generation(&self, expected_auth_gen: u64) -> Result<(), FlightError> {
        if self.enabled && self.auth_generation.load(Ordering::Acquire) == expected_auth_gen {
            Ok(())
        } else {
            Err(FlightError::Revoked)
        }
    }

    /// True when no Bridge deliveries are in flight and no retiring sessions are pending archive.
    pub fn is_quiescent(&self) -> bool {
        self.in_flight_deliveries.load(Ordering::Acquire) == 0 && self.retiring_sessions.is_empty()
    }

    /// Notify bounded quiescence waiters after retiring session drain completes.
    #[allow(dead_code)]
    pub fn notify_quiescence_waiters(&self) {
        self.delivery_notify.notify_waiters();
    }

    /// Wait cleanly (bounded by `max_wait`) until `in_flight_deliveries == 0` and
    /// `retiring_sessions.is_empty()`, plus a brief stability check on `global_sequence`
    /// and `topology_version`, so `M2CausalClosed` bundle cuts are deterministic under load.
    ///
    /// Fails closed immediately with `FlightError::Revoked` if recording is disabled or
    /// revoked while waiting. Returns `Ok(true)` if quiescent, `Ok(false)` on bounded timeout.
    #[allow(dead_code)]
    pub async fn wait_for_quiescence(
        state: &Arc<Mutex<Self>>,
        expected_auth_gen: u64,
        max_wait: std::time::Duration,
    ) -> Result<bool, FlightError> {
        let deadline = web_time::Instant::now() + max_wait;
        loop {
            let (notify, snapshot_stable) = {
                let rec = state.lock().unwrap_or_else(|e| e.into_inner());
                rec.validate_enabled_generation(expected_auth_gen)?;
                if rec.is_quiescent() {
                    let gseq = rec.global_sequence.load(Ordering::Acquire);
                    let topo = rec.topology_version;
                    (Arc::clone(&rec.delivery_notify), Some((gseq, topo)))
                } else {
                    (Arc::clone(&rec.delivery_notify), None)
                }
            };

            if let Some((gseq0, topo0)) = snapshot_stable {
                // Yield once so any ready Bridge callback on the same executor turn settles.
                let mut yielded = false;
                std::future::poll_fn(|cx| {
                    if yielded {
                        std::task::Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }
                })
                .await;
                let rec = state.lock().unwrap_or_else(|e| e.into_inner());
                rec.validate_enabled_generation(expected_auth_gen)?;
                if rec.is_quiescent()
                    && rec.global_sequence.load(Ordering::Acquire) == gseq0
                    && rec.topology_version == topo0
                {
                    return Ok(true);
                }
            }

            let now = web_time::Instant::now();
            if now >= deadline {
                let rec = state.lock().unwrap_or_else(|e| e.into_inner());
                rec.validate_enabled_generation(expected_auth_gen)?;
                return Ok(rec.is_quiescent());
            }

            let remaining = deadline.saturating_duration_since(now);
            let slice = remaining.min(std::time::Duration::from_millis(10));
            // Register listener before re-checking state so a wake cannot be missed.
            let notified = notify.notified();
            {
                let rec = state.lock().unwrap_or_else(|e| e.into_inner());
                rec.validate_enabled_generation(expected_auth_gen)?;
                if rec.is_quiescent() {
                    continue;
                }
            }
            let _ = weft_core::timeout(slice, notified).await;
        }
    }
}

pub(crate) fn map_causal_outcome(outcome: &BridgeCausalOutcome) -> CausalDeliveryOutcome {
    match outcome {
        BridgeCausalOutcome::Applied => CausalDeliveryOutcome::Applied,
        BridgeCausalOutcome::Rejected(adm) => CausalDeliveryOutcome::Rejected(*adm),
        BridgeCausalOutcome::TargetClosed => CausalDeliveryOutcome::TargetClosed,
        BridgeCausalOutcome::TargetFailed(_) => CausalDeliveryOutcome::TargetFailed,
        BridgeCausalOutcome::TargetMissing => CausalDeliveryOutcome::TargetMissing,
    }
}

/// Probe synchronously whether `engine`'s bounded fact log has emitted zero facts so far.
/// Returns `false` if the engine has no event log or already has at least one fact or gap.
pub(crate) fn engine_has_zero_facts<S: RuntimeFeature>(engine: &Engine<S>) -> bool {
    let Some(mut stream) = engine.facts(0) else {
        return false;
    };
    use futures::StreamExt;
    stream.next().now_or_never().is_none()
}

pub(crate) async fn enable_engine_recording<S>(
    engine: &Engine<S>,
    config: &FlightConfig,
    meta: &SessionMeta,
) -> Result<(), FlightError>
where
    S: RuntimeFeature + rust_state::recording::FlightRecordable,
{
    engine
        .enable_flight_recording(
            RecordingPolicy::Replayable,
            RecordingProfile::Flight,
            config.clone(),
            meta.instance_id,
        )
        .await
}

pub(crate) async fn export_session_index<S>(
    engine: &Engine<S>,
    meta: &SessionMeta,
    ended_from_tape: bool,
    explicit_ended_global_seq: Option<u64>,
    tape_meta: TapeMeta,
    limits: &ReplayLimits,
) -> Result<Arc<DecodedSessionIndex>, FlightError>
where
    S: RuntimeFeature + FlightReplayable + Clone,
{
    let tape = engine.export_flight_tape(None, tape_meta).await?;
    let tape_bytes = tape.to_bytes()?;
    decode_tape_index::<S>(
        meta.instance_id,
        meta.kind,
        meta.created_global_seq,
        meta.fact_cursor_baseline_zero,
        ended_from_tape,
        explicit_ended_global_seq,
        tape_bytes,
        limits,
    )
    .map(Arc::new)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_tape_index<S>(
    instance_id: u64,
    kind: &'static str,
    created_global_seq: u64,
    fact_cursor_baseline_zero: bool,
    ended_from_tape: bool,
    explicit_ended_global_seq: Option<u64>,
    tape_bytes: Vec<u8>,
    limits: &ReplayLimits,
) -> Result<DecodedSessionIndex, FlightError>
where
    S: FlightReplayable + Clone,
{
    let mut player = ReplayPlayer::<S>::from_cloneable(&tape_bytes, *limits)?;
    let summary = player.summary().clone();
    let integrity_verified = summary.integrity == Integrity::Verified;

    let mut global_entries = Vec::with_capacity(player.events().len());
    let mut seq_to_event = BTreeMap::new();
    let mut max_global_event_seq = 0u64;
    for env in player.events() {
        seq_to_event.entry(env.store_seq).or_insert(env.event_index);
        if env.global_event_seq > 0 {
            if env.global_event_seq > max_global_event_seq {
                max_global_event_seq = env.global_event_seq;
            }
            global_entries.push(GlobalEventEntry {
                global_event_seq: env.global_event_seq,
                observed_ms: env.observed_ms,
                session_instance_id: instance_id,
                event_index: env.event_index,
                origin: env.origin,
                action_name: env.action_name.clone(),
                correlation_id: env.correlation_id.as_ref().map(|c| c.as_str().to_owned()),
            });
        }
    }

    // Never rebase Bridge fact cursors to 0 after late enablement or prefix eviction.
    let exact_fact_cursors = fact_cursor_baseline_zero && summary.evicted_prefix_events == 0;
    let mut fact_to_event = BTreeMap::new();
    if exact_fact_cursors {
        let mut fact_cursor = 0u64;
        let total_steps = player.len();
        for _ in 0..total_steps {
            let frame = player.step_forward()?;
            for _ in 0..frame.facts.len() {
                fact_cursor = fact_cursor.saturating_add(1);
                fact_to_event.insert(fact_cursor, frame.event_index);
            }
        }
    }

    let ended_global_seq = explicit_ended_global_seq
        .map(|seq| seq.max(max_global_event_seq).max(created_global_seq))
        .or_else(|| ended_from_tape.then_some(max_global_event_seq.max(created_global_seq)));

    let tape_len = tape_bytes.len();
    let estimated_bytes = DecodedSessionIndex::compute_estimated_bytes(
        tape_len,
        &global_entries,
        fact_to_event.len(),
        seq_to_event.len(),
    );

    let span = SessionSpan {
        instance_id,
        kind: kind.to_owned(),
        schema: S::SCHEMA.to_owned(),
        window_start_event_index: summary.window_start_event_index,
        first_event_index: summary.first_event_index,
        last_event_index: summary.last_event_index,
        event_count: summary.total_events as u64,
        evicted_prefix_events: summary.evicted_prefix_events,
        created_global_seq,
        ended_global_seq,
        continuity: summary.continuity,
        completion: summary.completion,
        integrity_verified,
    };

    Ok(DecodedSessionIndex {
        span,
        tape_bytes: Arc::new(tape_bytes),
        global_entries,
        fact_to_event,
        seq_to_event,
        exact_fact_cursors,
        estimated_bytes,
    })
}

/// Snapshot of cut-boundary stability conditions required to certify `M2CausalClosed`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CutConditions {
    pub topology_unchanged: bool,
    pub quiescent_in_flight: bool,
    pub quiescent_global_seq: bool,
    pub no_retiring_sessions: bool,
    pub no_archive_failures: bool,
    pub all_active_recorded: bool,
    pub causal_edges_evicted: bool,
    pub retired_sessions_evicted: bool,
}

pub(crate) fn assemble_bundle(
    meta: TapeMeta,
    decoded_sessions: Vec<Arc<DecodedSessionIndex>>,
    causal_edges: Vec<RecordedCausalEdge>,
    conditions: CutConditions,
    authorized_logs: Vec<BundleLogEntry>,
    limits: &ReplayLimits,
) -> Result<RsBundle, FlightError> {
    if decoded_sessions.len() > limits.max_bundle_sessions {
        return Err(FlightError::BudgetExceeded("bundle_max_sessions"));
    }

    let total_tape_bytes = decoded_sessions
        .iter()
        .try_fold(0usize, |acc, d| acc.checked_add(d.tape_bytes.len()))
        .ok_or(FlightError::IntegerOverflow("bundle_tape_bytes"))?;
    if total_tape_bytes > limits.max_import_bytes {
        return Err(FlightError::BudgetExceeded("bundle_import_bytes"));
    }

    let total_global_events = decoded_sessions
        .iter()
        .try_fold(0usize, |acc, d| acc.checked_add(d.global_entries.len()))
        .ok_or(FlightError::IntegerOverflow("bundle_global_events"))?;
    if total_global_events > limits.max_events {
        return Err(FlightError::BudgetExceeded("bundle_max_events"));
    }

    let total_estimated_bytes = decoded_sessions
        .iter()
        .try_fold(0usize, |acc, d| acc.checked_add(d.estimated_bytes))
        .ok_or(FlightError::IntegerOverflow("bundle_estimated_bytes"))?;
    if total_estimated_bytes > limits.max_uncompressed_bytes {
        return Err(FlightError::BudgetExceeded("bundle_uncompressed_bytes"));
    }

    let mut sessions = Vec::with_capacity(decoded_sessions.len());
    let mut session_tapes = BTreeMap::new();
    let mut global_event_index = Vec::with_capacity(total_global_events);
    let mut fact_to_event_by_instance: BTreeMap<u64, (bool, BTreeMap<u64, u64>)> = BTreeMap::new();
    let mut seq_to_event_by_instance: BTreeMap<u64, BTreeMap<u64, u64>> = BTreeMap::new();
    let mut all_sessions_exact = true;

    for decoded_arc in decoded_sessions {
        match Arc::try_unwrap(decoded_arc) {
            Ok(decoded) => {
                let id = decoded.span.instance_id;
                all_sessions_exact &= decoded.span.integrity_verified && decoded.exact_fact_cursors;
                sessions.push(decoded.span);
                let raw_bytes = match Arc::try_unwrap(decoded.tape_bytes) {
                    Ok(buf) => buf,
                    Err(shared) => (*shared).clone(),
                };
                session_tapes.insert(id, raw_bytes);
                global_event_index.extend(decoded.global_entries);
                fact_to_event_by_instance
                    .insert(id, (decoded.exact_fact_cursors, decoded.fact_to_event));
                seq_to_event_by_instance.insert(id, decoded.seq_to_event);
            }
            Err(shared) => {
                let id = shared.span.instance_id;
                all_sessions_exact &= shared.span.integrity_verified && shared.exact_fact_cursors;
                sessions.push(shared.span.clone());
                session_tapes.insert(id, (*shared.tape_bytes).clone());
                global_event_index.extend(shared.global_entries.iter().cloned());
                fact_to_event_by_instance.insert(
                    id,
                    (shared.exact_fact_cursors, shared.fact_to_event.clone()),
                );
                seq_to_event_by_instance.insert(id, shared.seq_to_event.clone());
            }
        }
    }
    sessions.sort_by_key(|s| (s.created_global_seq, s.instance_id));
    global_event_index.sort_by_key(|e| (e.global_event_seq, e.session_instance_id, e.event_index));

    let mut all_edges_closed = true;
    let mut causal_links = Vec::with_capacity(causal_edges.len());
    for edge in causal_edges {
        let source_event_index = fact_to_event_by_instance
            .get(&edge.source_instance)
            .and_then(|(exact, map)| {
                if *exact {
                    map.get(&edge.fact_cursor).copied()
                } else {
                    None
                }
            });
        let target_event_index = match (edge.target_instance, edge.target_sequence) {
            (Some(ti), Some(seq)) => seq_to_event_by_instance
                .get(&ti)
                .and_then(|map| map.get(&seq).copied()),
            _ => None,
        };
        let has_target_input = edge.target_sequence.is_some();
        let requires_closure = edge.outcome == CausalDeliveryOutcome::Applied || has_target_input;
        let (Some(target_instance), Some(src_ev)) = (edge.target_instance, source_event_index)
        else {
            if requires_closure {
                all_edges_closed = false;
            }
            continue;
        };
        if requires_closure && target_event_index.is_none() {
            all_edges_closed = false;
        }
        causal_links.push(CausalLink::BridgeEdge {
            source_instance: edge.source_instance,
            source_event_index: src_ev,
            fact_cursor: edge.fact_cursor,
            rule: edge.rule,
            delivery_index: edge.delivery_index,
            target_instance,
            target_event_index,
            outcome: edge.outcome,
        });
    }

    let mut bundle = RsBundle {
        manifest: BundleManifest {
            meta,
            consistency: ConsistencyMode::M1Parallel,
            sessions,
        },
        session_tapes,
        global_event_index,
        attempts: Vec::new(),
        publication_refs: Vec::new(),
        causal_links,
        authorized_logs,
    };

    let closed = !bundle.manifest.sessions.is_empty()
        && conditions.topology_unchanged
        && conditions.quiescent_in_flight
        && conditions.quiescent_global_seq
        && conditions.no_retiring_sessions
        && conditions.no_archive_failures
        && conditions.all_active_recorded
        && !conditions.causal_edges_evicted
        && !conditions.retired_sessions_evicted
        && all_edges_closed
        && all_sessions_exact
        && verify_causal_closure(&bundle).is_ok();
    if closed {
        bundle.manifest.consistency = ConsistencyMode::M2CausalClosed;
    }
    Ok(bundle)
}

/// Track A2 helper: map an A1 user behavior timeline into synthetic test action
/// script entries strictly targeting `"synthetic_test"` (never raw reducer `Intent`s
/// and never production backends).
pub fn a1_to_synthetic_action_script(timeline: &[A1TimelineEntry]) -> Vec<ActionScriptEntry> {
    timeline
        .iter()
        .enumerate()
        .map(|(idx, entry)| {
            let mut params = BTreeMap::new();
            params.insert(
                "session_instance_id".to_owned(),
                entry.session_instance_id.to_string(),
            );
            params.insert("outcome".to_owned(), entry.outcome.clone());
            if let Some(ev) = entry.event_index {
                params.insert("event_index".to_owned(), ev.to_string());
            }
            if let Some(corr) = &entry.correlation_id {
                params.insert("correlation_id".to_owned(), corr.clone());
            }
            ActionScriptEntry {
                step: idx as u64 + 1,
                action: entry.action_name.clone(),
                target_env: "synthetic_test".to_owned(),
                wait_condition: Some("session_settled".to_owned()),
                params,
            }
        })
        .collect()
}

pub(crate) fn project_user_timeline(bundle: &RsBundle) -> Vec<A1TimelineEntry> {
    project_a1_user_timeline(bundle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::{JobsBadge, WorkspaceIntent, WorkspaceSession};
    use rust_state::{Admission, Feature, Input, Store, recording::FlightLog};

    fn record_jobs_badge(
        store: &mut Store<WorkspaceSession>,
        log: &mut FlightLog<WorkspaceSession>,
        prev_ms: u64,
        now_ms: u64,
        active_count: u64,
        action: &'static str,
    ) {
        let input = Input::Send(WorkspaceIntent::UpdateJobsBadge {
            badge: JobsBadge {
                active_count,
                has_error: false,
            },
        });
        let step = store.step_at(now_ms, &input);
        let view = store.state().view();
        log.record_input(
            store,
            prev_ms,
            now_ms,
            now_ms,
            &input,
            &step,
            &view,
            &rust_state::recording::DispatchMeta::user().with_action(action),
        )
        .expect("record input");
    }

    fn quiescent_conditions() -> CutConditions {
        CutConditions {
            topology_unchanged: true,
            quiescent_in_flight: true,
            quiescent_global_seq: true,
            no_retiring_sessions: true,
            no_archive_failures: true,
            all_active_recorded: true,
            causal_edges_evicted: false,
            retired_sessions_evicted: false,
        }
    }

    #[test]
    fn recreating_same_pane_id_key_emits_distinct_non_colliding_session_spans() {
        let mut rec = CoordinatorRecording::new();
        rec.enabled = true;
        let mut first_meta = rec.alloc_pane("view");
        first_meta.fact_cursor_baseline_zero = true;
        rec.active_views.insert("p1".to_owned(), first_meta.clone());

        let mut store1 = Store::new(WorkspaceSession::new("ws-1"));
        let mut log1 = FlightLog::new_flight(&store1, rec.config.clone(), first_meta.instance_id)
            .expect("flight log 1");
        record_jobs_badge(&mut store1, &mut log1, 0, 10, 1, "first_p1");
        let tape1 = log1
            .export_tape(&store1, None, TapeMeta::default())
            .expect("tape 1")
            .to_bytes()
            .expect("bytes 1");
        let ended_seq = rec.global_sequence.load(Ordering::Acquire);
        let decoded1 = Arc::new(
            decode_tape_index::<WorkspaceSession>(
                first_meta.instance_id,
                "workspace",
                first_meta.created_global_seq,
                true,
                false,
                Some(ended_seq),
                tape1,
                &ReplayLimits::default(),
            )
            .expect("decode 1"),
        );
        rec.active_views.remove("p1");
        rec.push_retired(decoded1);

        // Recreate exact same PaneId key `"p1"`.
        let mut second_meta = rec.alloc_pane("view");
        second_meta.fact_cursor_baseline_zero = true;
        assert_ne!(first_meta.instance_id, second_meta.instance_id);
        assert!(second_meta.created_global_seq > ended_seq);
        rec.active_views
            .insert("p1".to_owned(), second_meta.clone());

        let mut store2 = Store::new(WorkspaceSession::new("ws-2"));
        let mut log2 = FlightLog::new_flight(&store2, rec.config.clone(), second_meta.instance_id)
            .expect("flight log 2");
        record_jobs_badge(&mut store2, &mut log2, 0, 20, 2, "second_p1");
        let tape2 = log2
            .export_tape(&store2, None, TapeMeta::default())
            .expect("tape 2")
            .to_bytes()
            .expect("bytes 2");
        let decoded2 = Arc::new(
            decode_tape_index::<WorkspaceSession>(
                second_meta.instance_id,
                "workspace",
                second_meta.created_global_seq,
                true,
                false,
                None,
                tape2,
                &ReplayLimits::default(),
            )
            .expect("decode 2"),
        );

        let mut sessions: Vec<_> = rec.retired_sessions.iter().cloned().collect();
        sessions.push(decoded2);
        let bundle = assemble_bundle(
            TapeMeta::default(),
            sessions,
            Vec::new(),
            quiescent_conditions(),
            Vec::new(),
            &ReplayLimits::default(),
        )
        .expect("assemble bundle");
        assert_eq!(bundle.manifest.sessions.len(), 2);
        assert_ne!(
            bundle.manifest.sessions[0].instance_id,
            bundle.manifest.sessions[1].instance_id
        );
        assert_eq!(
            bundle.manifest.sessions[0].ended_global_seq,
            Some(ended_seq)
        );
        assert!(bundle.manifest.sessions[1].created_global_seq > ended_seq);
        let index = bundle.build_timeline_index().expect("timeline index");
        assert_eq!(index.len(), 2);
        assert_eq!(
            index.session_state(1, second_meta.instance_id),
            Some(rust_state::recording::bundle::SessionCursorState::NotCreated)
        );
        assert!(matches!(
            index.session_state(1, first_meta.instance_id),
            Some(rust_state::recording::bundle::SessionCursorState::Ended { .. })
        ));
        assert!(matches!(
            index.session_state(2, second_meta.instance_id),
            Some(rust_state::recording::bundle::SessionCursorState::At { .. })
        ));
    }

    #[test]
    fn late_enablement_and_unresolved_rejected_delivery_stay_m1_parallel() {
        let mut store = Store::new(WorkspaceSession::new("late"));
        let mut log = FlightLog::new_flight(&store, FlightConfig::default(), 10).expect("log");
        record_jobs_badge(&mut store, &mut log, 0, 10, 1, "evt");
        let tape = log
            .export_tape(&store, None, TapeMeta::default())
            .expect("tape")
            .to_bytes()
            .expect("bytes");

        // Late-enabled session (`fact_cursor_baseline_zero = false`) MUST NOT rebase cursors to 0.
        let late_decoded = Arc::new(
            decode_tape_index::<WorkspaceSession>(
                10,
                "workspace",
                0,
                false,
                false,
                None,
                tape.clone(),
                &ReplayLimits::default(),
            )
            .expect("decode late"),
        );
        assert!(!late_decoded.exact_fact_cursors);
        assert!(late_decoded.fact_to_event.is_empty());
        let late_bundle = assemble_bundle(
            TapeMeta::default(),
            vec![late_decoded],
            Vec::new(),
            quiescent_conditions(),
            Vec::new(),
            &ReplayLimits::default(),
        )
        .expect("late bundle");
        assert_eq!(
            late_bundle.manifest.consistency,
            ConsistencyMode::M1Parallel
        );

        // Even with exact cursors, an unresolved Rejected delivery with target_sequence.is_some()
        // MUST prevent M2CausalClosed certification.
        let exact_decoded = Arc::new(
            decode_tape_index::<WorkspaceSession>(
                10,
                "workspace",
                0,
                true,
                false,
                None,
                tape,
                &ReplayLimits::default(),
            )
            .expect("decode exact"),
        );
        let rejected_bundle = assemble_bundle(
            TapeMeta::default(),
            vec![exact_decoded],
            vec![RecordedCausalEdge {
                source_instance: 10,
                fact_cursor: 99,
                rule: "test->target".to_owned(),
                delivery_index: 1,
                target_instance: Some(11),
                target_sequence: Some(5),
                outcome: CausalDeliveryOutcome::Rejected(Admission::Stale),
            }],
            quiescent_conditions(),
            Vec::new(),
            &ReplayLimits::default(),
        )
        .expect("rejected bundle");
        assert_eq!(
            rejected_bundle.manifest.consistency,
            ConsistencyMode::M1Parallel
        );
    }

    #[test]
    fn non_quiescent_cut_stays_m1_parallel_and_archive_budget_evicts_oldest() {
        let mut store = Store::new(WorkspaceSession::new("cut"));
        let mut log = FlightLog::new_flight(&store, FlightConfig::default(), 20).expect("log");
        record_jobs_badge(&mut store, &mut log, 0, 10, 1, "evt");
        let tape = log
            .export_tape(&store, None, TapeMeta::default())
            .expect("tape")
            .to_bytes()
            .expect("bytes");
        let decoded = Arc::new(
            decode_tape_index::<WorkspaceSession>(
                20,
                "workspace",
                0,
                true,
                false,
                None,
                tape,
                &ReplayLimits::default(),
            )
            .expect("decode"),
        );

        let mut non_quiescent = quiescent_conditions();
        non_quiescent.quiescent_global_seq = false;
        let bundle = assemble_bundle(
            TapeMeta::default(),
            vec![Arc::clone(&decoded)],
            Vec::new(),
            non_quiescent,
            Vec::new(),
            &ReplayLimits::default(),
        )
        .expect("non-quiescent bundle");
        assert_eq!(bundle.manifest.consistency, ConsistencyMode::M1Parallel);

        // Enforce ReplayLimits rejection before returning oversized bundles.
        let tiny_limits = ReplayLimits {
            max_import_bytes: 4,
            ..ReplayLimits::default()
        };
        assert!(matches!(
            assemble_bundle(
                TapeMeta::default(),
                vec![Arc::clone(&decoded)],
                Vec::new(),
                quiescent_conditions(),
                Vec::new(),
                &tiny_limits,
            ),
            Err(FlightError::BudgetExceeded("bundle_import_bytes"))
        ));

        // Enforce global retired byte budget eviction.
        let mut rec = CoordinatorRecording::new();
        rec.archive_limits = ArchiveLimits {
            max_retired_sessions: 10,
            max_retired_bytes: decoded.estimated_bytes,
            max_retired_events: 100,
        };
        rec.push_retired(Arc::clone(&decoded));
        assert_eq!(rec.retired_sessions.len(), 1);
        assert!(!rec.retired_sessions_evicted);
        rec.push_retired(Arc::clone(&decoded));
        assert_eq!(rec.retired_sessions.len(), 1);
        assert!(rec.retired_sessions_evicted);
        assert!(rec.retired_bytes <= decoded.estimated_bytes);
    }

    #[tokio::test]
    async fn wait_for_quiescence_settles_revokes_and_bounds_timeout() {
        use std::time::Duration;

        let state = Arc::new(Mutex::new(CoordinatorRecording::new()));
        let auth_gen = {
            let mut rec = state.lock().unwrap();
            rec.enabled = true;
            rec.auth_generation.load(Ordering::Acquire)
        };

        // Already quiescent returns Ok(true) immediately.
        assert_eq!(
            CoordinatorRecording::wait_for_quiescence(&state, auth_gen, Duration::from_millis(200))
                .await,
            Ok(true)
        );

        // In-flight delivery blocks until decremented, then completes Ok(true).
        {
            let mut rec = state.lock().unwrap();
            rec.increment_in_flight(7);
        }
        let state_bg = Arc::clone(&state);
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut rec = state_bg.lock().unwrap();
            rec.decrement_in_flight(7);
        });
        assert_eq!(
            CoordinatorRecording::wait_for_quiescence(&state, auth_gen, Duration::from_millis(500))
                .await,
            Ok(true)
        );
        releaser.await.unwrap();

        // Stuck in-flight delivery hits bounded timeout cleanly with Ok(false).
        {
            let mut rec = state.lock().unwrap();
            rec.increment_in_flight(8);
        }
        assert_eq!(
            CoordinatorRecording::wait_for_quiescence(&state, auth_gen, Duration::from_millis(35))
                .await,
            Ok(false)
        );

        // Revocation while waiting fails closed immediately with Err(FlightError::Revoked).
        let state_revoke = Arc::clone(&state);
        let revoker = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let mut rec = state_revoke.lock().unwrap();
            rec.revoke_sync();
        });
        assert!(matches!(
            CoordinatorRecording::wait_for_quiescence(
                &state,
                auth_gen,
                Duration::from_millis(500),
            )
            .await,
            Err(FlightError::Revoked)
        ));
        revoker.await.unwrap();
    }
}
