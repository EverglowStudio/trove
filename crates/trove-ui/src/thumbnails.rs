//! `ThumbnailWindowSession` state machine & isolated `ResourceBudget`:
//! deduplicates by `(file_hash, derivation_kind, pixel_tier)`, prioritizes visible items
//! over prefetch, immediately cancels obsolete requests on empty/changed viewports,
//! discards late completions and releases their leases, and enforces pressure reclamation
//! (cancel prefetch -> evict off-screen leases -> reclaim rebuildable cache) while ALWAYS
//! protecting foreground heavy media players (`max_active_players = 2`).

use crate::error::{PaneId, UiError};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Per-pane thumbnail viewport slice aggregated deterministically by `ThumbnailWindowSession` (Sink 5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaneThumbnailViewport {
    pub pane_id: PaneId,
    #[serde(with = "crate::u64_decimal_serde")]
    pub generation: u64,
    pub visible: Vec<ThumbnailRequest>,
    pub prefetch: Vec<ThumbnailRequest>,
}

/// Default maximum protected foreground heavy media players (§07).
pub const DEFAULT_MAX_ACTIVE_PLAYERS: usize = 2;
/// Bound lease metadata even for tiny outputs. Size the default window for a
/// full pixel budget of gallery tiles, independent of decoder concurrency.
pub const DEFAULT_VISIBLE_OUTPUT_LEASES: usize =
    (DEFAULT_MAX_DECODED_PIXEL_BYTES / ThumbnailPixelTier::Medium.rgba_bytes()) as usize;
/// Default max concurrent thumbnail decodes.
pub const DEFAULT_MAX_CONCURRENT_DECODES: usize = 4;
/// Default decoded pixel byte budget (64 MiB).
pub const DEFAULT_MAX_DECODED_PIXEL_BYTES: u64 = 64 * 1024 * 1024;
/// Default rebuildable thumbnail cache budget (128 MiB).
pub const DEFAULT_MAX_CACHE_BYTES: u64 = 128 * 1024 * 1024;
/// Bound metadata and the worst-case number of eviction handoffs even for
/// zero-byte cache entries. This is independent of the byte watermark.
pub const MAX_CACHE_ENTRIES: usize = 256;
/// Default low watermark after cache reclamation (64 MiB).
pub const DEFAULT_CACHE_LOW_WATERMARK_BYTES: u64 = 64 * 1024 * 1024;

/// Derivation kind for thumbnail deduplication (§07).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThumbnailDerivationKind {
    ImagePreview,
    VideoPoster,
    ComicCover,
}

/// Target pixel tier for thumbnail deduplication (§07).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThumbnailPixelTier {
    Small,
    Medium,
    Large,
}

impl ThumbnailPixelTier {
    /// Reserve a square RGBA surface at the host's target edge until the
    /// decoder reports the actual row stride and height via decoded_bytes.
    const fn rgba_bytes(self) -> u64 {
        let edge = match self {
            Self::Small => 160,
            Self::Medium => 320,
            Self::Large => 640,
        };
        edge * edge * 4
    }
}

/// Canonical deduplication key: `(file_hash, derivation_kind, pixel_tier)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThumbnailKey {
    pub file_hash: String,
    pub derivation_kind: ThumbnailDerivationKind,
    pub pixel_tier: ThumbnailPixelTier,
}

/// One requested thumbnail in a viewport update.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThumbnailRequest {
    pub key: ThumbnailKey,
    pub file_id: String,
    /// Original file size for the media reader, independent of pixel storage.
    pub expected_size: u64,
}

/// Scheduling priority (Visible ALWAYS precedes Prefetch).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThumbnailPriority {
    Visible,
    Prefetch,
}

/// Explicit resource budget isolating foreground heavy media players from thumbnail work (§07).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceBudget {
    /// Protected foreground heavy media player slots (strictly isolated from thumbnail pressure!).
    pub max_active_players: usize,
    pub max_concurrent_decodes: usize,
    pub max_visible_output_leases: usize,
    pub max_decoded_pixel_bytes: u64,
    pub max_cache_bytes: u64,
    pub cache_low_watermark_bytes: u64,
}

impl Default for ResourceBudget {
    fn default() -> Self {
        Self {
            max_active_players: DEFAULT_MAX_ACTIVE_PLAYERS,
            max_concurrent_decodes: DEFAULT_MAX_CONCURRENT_DECODES,
            max_visible_output_leases: DEFAULT_VISIBLE_OUTPUT_LEASES,
            max_decoded_pixel_bytes: DEFAULT_MAX_DECODED_PIXEL_BYTES,
            max_cache_bytes: DEFAULT_MAX_CACHE_BYTES,
            cache_low_watermark_bytes: DEFAULT_CACHE_LOW_WATERMARK_BYTES,
        }
    }
}

/// Active output lease owned by a ready thumbnail.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputLease {
    pub lease_id: String,
    pub key: ThumbnailKey,
    pub decoded_bytes: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub generation: u64,
}

/// Rebuildable cache entry tracked for watermark reclamation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheEntry {
    pub key: ThumbnailKey,
    pub cache_bytes: u64,
}

/// Maximum automatic retry attempts per generation for transient retryable decode failures.
pub const MAX_RETRYABLE_DECODE_ATTEMPTS: u8 = 2;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct InFlightDecode {
    task_id: TaskId,
    request: ThumbnailRequest,
    priority: ThumbnailPriority,
    generation: u64,
    reserved_bytes: u64,
}

/// Snapshot emitted by `ThumbnailWindowSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThumbnailWindowSnapshot {
    pub viewport_id: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub generation: u64,
    pub budget: ResourceBudget,
    pub active_players: usize,
    pub visible_keys: Vec<ThumbnailKey>,
    pub prefetch_keys: Vec<ThumbnailKey>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_pane_ids: Vec<PaneId>,
    pub ready_leases: BTreeMap<ThumbnailKey, OutputLease>,
    pub in_flight_visible: usize,
    pub in_flight_prefetch: usize,
    pub decoded_pixel_bytes: u64,
    pub cache_bytes: u64,
    pub cancelled_obsolete_count: u64,
    pub late_discarded_count: u64,
    pub closed: bool,
}

/// Intents driving `ThumbnailWindowSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ThumbnailIntent {
    /// Submit a full viewport update (`visible` + `prefetch`) at monotonic `generation`.
    SetViewport {
        viewport_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        visible: Vec<ThumbnailRequest>,
        prefetch: Vec<ThumbnailRequest>,
    },
    /// Report a single pane's visible + prefetch slice for multi-pane Rust aggregation (Sink 5).
    /// Each pane reports ONLY its own visible range; Rust deterministically merges across panes.
    SetPaneViewport {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        visible: Vec<ThumbnailRequest>,
        prefetch: Vec<ThumbnailRequest>,
    },
    /// Remove a closed or hidden pane's viewport slice and recompute the aggregated window.
    RemovePaneViewport {
        pane_id: PaneId,
    },
    /// Update count of active foreground heavy media players (capped to `budget.max_active_players`).
    SetActivePlayers {
        active_players: usize,
    },
    /// Trigger explicit memory/resource pressure reclamation:
    /// cancels prefetch first -> evicts off-screen leases -> reclaims rebuildable cache,
    /// ALWAYS protecting foreground active players!
    ApplyBudgetPressure,
    /// Invalidate cached/leased thumbnails for specific file hashes (e.g., on version/permission change).
    InvalidateHashes {
        file_hashes: Vec<String>,
    },
    /// Update budget limits dynamically (e.g., after real scroll telemetry tuning).
    UpdateBudget {
        budget: ResourceBudget,
    },
    /// Register an already-known cache entry for watermark accounting.
    TrackCacheEntry {
        entry: CacheEntry,
    },
    /// Explicitly retry previously failed thumbnail decodes in the current generation.
    RetryFailed,
    Close,
}

/// Asynchronous work emitted by `ThumbnailWindowSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ThumbnailWork {
    DecodeThumbnail {
        viewport_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        priority: ThumbnailPriority,
        request: ThumbnailRequest,
    },
    ReleaseLease {
        lease_id: String,
        key: ThumbnailKey,
    },
    EvictCacheEntry {
        key: ThumbnailKey,
    },
}

/// Replies returned to `ThumbnailWindowSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ThumbnailReply {
    Decoded {
        key: ThumbnailKey,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        lease_id: String,
        decoded_bytes: u64,
        cache_bytes: u64,
    },
    DecodeFailed {
        key: ThumbnailKey,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        error: UiError,
    },
    LeaseReleased {
        lease_id: String,
    },
    CacheEvicted {
        key: ThumbnailKey,
    },
}

/// Facts emitted by `ThumbnailWindowSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ThumbnailFact {
    LateCompletionDiscarded {
        key: ThumbnailKey,
        #[serde(with = "crate::u64_decimal_serde")]
        observed_generation: u64,
        #[serde(with = "crate::u64_decimal_serde")]
        current_generation: u64,
        released_lease_id: String,
    },
    PressureReclaimed {
        cancelled_prefetch: usize,
        evicted_offscreen_leases: usize,
        evicted_cache_entries: usize,
        protected_active_players: usize,
    },
    Closed,
}

/// Allowlisted metric categories for `ThumbnailWindowSession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThumbnailMetric {
    Decoded,
    LateDiscarded,
    PressureReclaimed,
}

/// Portable `rust-state` feature owning thumbnail scheduling, leases, and budget isolation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThumbnailWindowSession {
    viewport_id: String,
    generation: u64,
    budget: ResourceBudget,
    active_players: usize,
    pane_viewports: BTreeMap<PaneId, PaneThumbnailViewport>,
    visible_order: Vec<ThumbnailRequest>,
    prefetch_order: Vec<ThumbnailRequest>,
    visible_set: BTreeSet<ThumbnailKey>,
    prefetch_set: BTreeSet<ThumbnailKey>,
    in_flight: BTreeMap<ThumbnailKey, InFlightDecode>,
    ready_leases: BTreeMap<ThumbnailKey, OutputLease>,
    releasing: BTreeSet<String>,
    lease_lru: VecDeque<ThumbnailKey>,
    cache_entries: BTreeMap<ThumbnailKey, u64>,
    cache_lru: VecDeque<ThumbnailKey>,
    decoded_pixel_bytes: u64,
    cache_bytes: u64,
    failed_keys: BTreeSet<ThumbnailKey>,
    retry_counts: BTreeMap<ThumbnailKey, u8>,
    evicted_prefetch_keys: BTreeSet<ThumbnailKey>,
    prefetch_suspended: bool,
    cancelled_obsolete_count: u64,
    late_discarded_count: u64,
    closed: bool,
}

impl Default for ThumbnailWindowSession {
    fn default() -> Self {
        Self::new("default", ResourceBudget::default())
    }
}

impl ThumbnailWindowSession {
    /// Leave space for a decode to return a lease, evict the cache and
    /// schedule another burst, even if no other owner has a receipt to ack.
    pub fn handoff_slots(&self, intent: &ThumbnailIntent) -> usize {
        let burst = self.host_slots(intent);
        let budget = match intent {
            ThumbnailIntent::SetViewport { .. }
            | ThumbnailIntent::SetPaneViewport { .. }
            | ThumbnailIntent::RemovePaneViewport { .. }
            | ThumbnailIntent::RetryFailed => &self.budget,
            ThumbnailIntent::UpdateBudget { budget } => budget,
            _ => return burst,
        };
        let decodes = budget
            .max_concurrent_decodes
            .min(budget.max_visible_output_leases);
        if decodes == 0 {
            return burst;
        }
        // Old entries can be evicted only once, across both steps.
        let worst_pair = MAX_CACHE_ENTRIES
            .saturating_add(2)
            .saturating_add(self.ready_leases.len())
            .saturating_add(decodes.saturating_mul(2));
        burst.max(worst_pair)
    }

    pub fn reply_slots(&self, reply: &ThumbnailReply) -> usize {
        // A decode may evict every prefetch lease, release its own output,
        // trim the cache and fill all available decoder slots in one step.
        let reads = self
            .budget
            .max_concurrent_decodes
            .min(self.budget.max_visible_output_leases);
        let schedule = self.ready_leases.len().saturating_add(reads);
        match reply {
            ThumbnailReply::Decoded { cache_bytes, .. } => {
                let evictions = if *cache_bytes > 0 {
                    self.cache_entries.len().saturating_add(1)
                } else {
                    0
                };
                schedule.saturating_add(1).saturating_add(evictions)
            }
            ThumbnailReply::DecodeFailed { .. } => schedule,
            ThumbnailReply::LeaseReleased { .. } | ThumbnailReply::CacheEvicted { .. } => 0,
        }
    }

    /// Charge the whole burst before changing the viewport. A release or
    /// eviction can be requested once per retained object, while new decode
    /// work is limited by both execution slots and output leases.
    pub fn host_slots(&self, intent: &ThumbnailIntent) -> usize {
        let leases = self.ready_leases.len();
        let cache = self.cache_entries.len();
        let decodes = |budget: &ResourceBudget| {
            budget
                .max_concurrent_decodes
                .min(budget.max_visible_output_leases)
        };
        match intent {
            ThumbnailIntent::SetActivePlayers { .. } => 0,
            ThumbnailIntent::SetViewport { .. }
            | ThumbnailIntent::SetPaneViewport { .. }
            | ThumbnailIntent::RemovePaneViewport { .. }
            | ThumbnailIntent::RetryFailed => leases.saturating_add(decodes(&self.budget)),
            ThumbnailIntent::InvalidateHashes { .. } | ThumbnailIntent::ApplyBudgetPressure => {
                leases.saturating_add(cache)
            }
            ThumbnailIntent::UpdateBudget { budget } => {
                leases.saturating_add(cache).saturating_add(decodes(budget))
            }
            ThumbnailIntent::TrackCacheEntry { entry } => {
                let prior = self.cache_entries.get(&entry.key).copied();
                let projected = self
                    .cache_bytes
                    .saturating_sub(prior.unwrap_or(0))
                    .saturating_add(entry.cache_bytes);
                if projected > self.budget.max_cache_bytes {
                    cache.saturating_add(1)
                } else {
                    usize::from(cache == MAX_CACHE_ENTRIES && prior.is_none())
                }
            }
            ThumbnailIntent::Close => leases,
        }
    }

    fn enforce_cache_budget(&mut self, cx: &mut Context<ThumbnailWork, ThumbnailFact>) {
        let target = if self.cache_bytes > self.budget.max_cache_bytes {
            self.budget
                .cache_low_watermark_bytes
                .min(self.budget.max_cache_bytes)
        } else {
            self.cache_bytes
        };
        self.reclaim_cache_to_watermark(target, cx);
    }

    pub fn new(viewport_id: impl Into<String>, budget: ResourceBudget) -> Self {
        Self {
            viewport_id: viewport_id.into(),
            generation: 0,
            budget,
            active_players: 0,
            pane_viewports: BTreeMap::new(),
            visible_order: Vec::new(),
            prefetch_order: Vec::new(),
            visible_set: BTreeSet::new(),
            prefetch_set: BTreeSet::new(),
            in_flight: BTreeMap::new(),
            ready_leases: BTreeMap::new(),
            releasing: BTreeSet::new(),
            lease_lru: VecDeque::new(),
            cache_entries: BTreeMap::new(),
            cache_lru: VecDeque::new(),
            decoded_pixel_bytes: 0,
            cache_bytes: 0,
            failed_keys: BTreeSet::new(),
            retry_counts: BTreeMap::new(),
            evicted_prefetch_keys: BTreeSet::new(),
            prefetch_suspended: false,
            cancelled_obsolete_count: 0,
            late_discarded_count: 0,
            closed: false,
        }
    }

    pub fn budget(&self) -> &ResourceBudget {
        &self.budget
    }

    pub fn active_players(&self) -> usize {
        self.active_players
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_merged_viewport(
        &mut self,
        viewport_changed: bool,
        generation_changed: bool,
        new_visible_order: Vec<ThumbnailRequest>,
        new_visible_set: BTreeSet<ThumbnailKey>,
        new_prefetch_order: Vec<ThumbnailRequest>,
        new_prefetch_set: BTreeSet<ThumbnailKey>,
        cx: &mut Context<ThumbnailWork, ThumbnailFact>,
    ) {
        if generation_changed {
            self.failed_keys.clear();
            self.retry_counts.clear();
            self.evicted_prefetch_keys.clear();
            self.prefetch_suspended = false;
        }
        self.visible_order = new_visible_order;
        self.visible_set = new_visible_set;
        self.prefetch_order = new_prefetch_order;
        self.prefetch_set = new_prefetch_set;

        // Cancel any in-flight decode not wanted by the new viewport (and ALL on empty visible!).
        let obsolete_keys: Vec<ThumbnailKey> = self
            .in_flight
            .keys()
            .filter(|k| {
                viewport_changed
                    || self.visible_set.is_empty()
                    || (!self.visible_set.contains(*k) && !self.prefetch_set.contains(*k))
            })
            .cloned()
            .collect();
        for key in obsolete_keys {
            if let Some(dec) = self.in_flight.remove(&key) {
                cx.cancel(dec.task_id);
                self.cancelled_obsolete_count = self.cancelled_obsolete_count.saturating_add(1);
            }
        }

        // Promote any in-flight prefetch now visible.
        for (key, dec) in &mut self.in_flight {
            if self.visible_set.contains(key) {
                dec.priority = ThumbnailPriority::Visible;
            }
        }

        // On empty visible set, immediately release off-screen leases too!
        let force_offscreen = self.visible_set.is_empty();
        let _ = self.evict_offscreen_leases(force_offscreen, cx);

        self.schedule_pending(cx);
    }

    fn reconcile_pane_viewports(&mut self, cx: &mut Context<ThumbnailWork, ThumbnailFact>) {
        // Deterministic multi-pane aggregation: Visible from ANY pane always precedes Prefetch.
        let mut new_visible_order = Vec::new();
        let mut new_visible_set = BTreeSet::new();
        for pane in self.pane_viewports.values() {
            for req in &pane.visible {
                if new_visible_set.insert(req.key.clone()) {
                    new_visible_order.push(req.clone());
                }
            }
        }
        let mut new_prefetch_order = Vec::new();
        let mut new_prefetch_set = BTreeSet::new();
        if !new_visible_set.is_empty() {
            for pane in self.pane_viewports.values() {
                for req in &pane.prefetch {
                    if !new_visible_set.contains(&req.key)
                        && new_prefetch_set.insert(req.key.clone())
                    {
                        new_prefetch_order.push(req.clone());
                    }
                }
            }
        }
        self.generation = self.generation.saturating_add(1);
        self.apply_merged_viewport(
            false,
            true,
            new_visible_order,
            new_visible_set,
            new_prefetch_order,
            new_prefetch_set,
            cx,
        );
    }

    fn touch_lease_lru(&mut self, key: &ThumbnailKey) {
        self.lease_lru.retain(|k| k != key);
        self.lease_lru.push_back(key.clone());
    }

    fn touch_cache_lru(&mut self, key: &ThumbnailKey) {
        self.cache_lru.retain(|k| k != key);
        self.cache_lru.push_back(key.clone());
    }

    fn release_lease_by_key(
        &mut self,
        key: &ThumbnailKey,
        cx: &mut Context<ThumbnailWork, ThumbnailFact>,
    ) -> bool {
        if let Some(lease) = self.ready_leases.remove(key) {
            self.decoded_pixel_bytes = self.decoded_pixel_bytes.saturating_sub(lease.decoded_bytes);
            self.lease_lru.retain(|k| k != key);
            self.releasing.insert(lease.lease_id.clone());
            cx.run(ThumbnailWork::ReleaseLease {
                lease_id: lease.lease_id,
                key: lease.key,
            });
            true
        } else {
            false
        }
    }

    fn cancel_in_flight_prefetch(
        &mut self,
        cx: &mut Context<ThumbnailWork, ThumbnailFact>,
    ) -> usize {
        let prefetch_keys: Vec<ThumbnailKey> = self
            .in_flight
            .iter()
            .filter(|(_, d)| d.priority == ThumbnailPriority::Prefetch)
            .map(|(k, _)| k.clone())
            .collect();
        let mut count = 0;
        for key in prefetch_keys {
            if let Some(dec) = self.in_flight.remove(&key) {
                cx.cancel(dec.task_id);
                self.cancelled_obsolete_count = self.cancelled_obsolete_count.saturating_add(1);
                count += 1;
            }
        }
        count
    }

    fn reserved_decoded_bytes(&self) -> u64 {
        let in_flight_bytes: u64 = self
            .in_flight
            .values()
            .fold(0u64, |acc, dec| acc.saturating_add(dec.reserved_bytes));
        self.decoded_pixel_bytes.saturating_add(in_flight_bytes)
    }

    fn reserved_lease_count(&self) -> usize {
        self.ready_leases.len().saturating_add(self.in_flight.len())
    }

    fn evict_offscreen_leases(
        &mut self,
        force_all_offscreen: bool,
        cx: &mut Context<ThumbnailWork, ThumbnailFact>,
    ) -> usize {
        self.evict_offscreen_leases_for_budget(force_all_offscreen, 0, 0, cx)
    }

    fn evict_offscreen_leases_for_budget(
        &mut self,
        force_all_offscreen: bool,
        extra_leases_needed: usize,
        extra_bytes_needed: u64,
        cx: &mut Context<ThumbnailWork, ThumbnailFact>,
    ) -> usize {
        let mut evicted = 0;
        let candidates: Vec<ThumbnailKey> = self
            .lease_lru
            .iter()
            .filter(|k| !self.visible_set.contains(*k))
            .cloned()
            .collect();

        for key in candidates {
            if !force_all_offscreen && self.fits_budget(extra_leases_needed, extra_bytes_needed) {
                break;
            }
            if self.release_lease_by_key(&key, cx) {
                if self.prefetch_set.contains(&key) {
                    self.evicted_prefetch_keys.insert(key);
                }
                evicted += 1;
            }
        }
        evicted
    }

    fn fits_budget(&self, leases: usize, bytes: u64) -> bool {
        self.reserved_lease_count().saturating_add(leases) <= self.budget.max_visible_output_leases
            && self
                .reserved_decoded_bytes()
                .checked_add(bytes)
                .is_some_and(|total| total <= self.budget.max_decoded_pixel_bytes)
    }

    fn make_room_for_output(
        &mut self,
        key: &ThumbnailKey,
        bytes: u64,
        cx: &mut Context<ThumbnailWork, ThumbnailFact>,
    ) -> bool {
        if self.fits_budget(1, bytes) {
            return true;
        }
        if !self.visible_set.contains(key) || bytes > self.budget.max_decoded_pixel_bytes {
            return false;
        }
        self.evict_offscreen_leases_for_budget(false, 1, bytes, cx);
        self.fits_budget(1, bytes)
    }

    fn reclaim_cache_to_watermark(
        &mut self,
        target_watermark: u64,
        cx: &mut Context<ThumbnailWork, ThumbnailFact>,
    ) -> usize {
        let mut evicted = 0;
        while self.cache_bytes > target_watermark || self.cache_entries.len() > MAX_CACHE_ENTRIES {
            let next_key = self
                .cache_lru
                .iter()
                .find(|k| !self.visible_set.contains(*k))
                .cloned()
                .or_else(|| self.cache_lru.front().cloned());
            let Some(key) = next_key else {
                break;
            };
            self.cache_lru.retain(|k| *k != key);
            if let Some(bytes) = self.cache_entries.remove(&key) {
                self.cache_bytes = self.cache_bytes.saturating_sub(bytes);
                cx.run(ThumbnailWork::EvictCacheEntry { key });
                evicted += 1;
            }
        }
        evicted
    }

    fn schedule_pending(&mut self, cx: &mut Context<ThumbnailWork, ThumbnailFact>) {
        // Enforce concurrency, retained output lease count, and decoded pixel byte budgets
        // BEFORE scheduling new decodes.
        let mut capacity = self
            .budget
            .max_concurrent_decodes
            .saturating_sub(self.in_flight.len());

        // 1. Visible requests first (may reclaim off-screen leases to fit visible items).
        let visible_candidates: Vec<ThumbnailRequest> = self.visible_order.clone();
        for req in visible_candidates {
            if capacity == 0 {
                break;
            }
            if self.ready_leases.contains_key(&req.key)
                || self.in_flight.contains_key(&req.key)
                || self.failed_keys.contains(&req.key)
            {
                continue;
            }
            let reserved_bytes = req.key.pixel_tier.rgba_bytes();
            if !self.make_room_for_output(&req.key, reserved_bytes, cx) {
                continue;
            }
            let task_id = cx.run(ThumbnailWork::DecodeThumbnail {
                viewport_id: self.viewport_id.clone(),
                generation: self.generation,
                priority: ThumbnailPriority::Visible,
                request: req.clone(),
            });
            self.in_flight.insert(
                req.key.clone(),
                InFlightDecode {
                    task_id,
                    reserved_bytes,
                    request: req,
                    priority: ThumbnailPriority::Visible,
                    generation: self.generation,
                },
            );
            capacity -= 1;
        }

        // 2. Only schedule prefetch when there are NO unscheduled visible items, visible set
        //    is non-empty, budget pressure hasn't suspended prefetch, and output budgets have slack.
        let unscheduled_visible = self.visible_order.iter().any(|r| {
            !self.ready_leases.contains_key(&r.key)
                && !self.in_flight.contains_key(&r.key)
                && !self.failed_keys.contains(&r.key)
        });
        if self.visible_order.is_empty()
            || unscheduled_visible
            || capacity == 0
            || self.prefetch_suspended
        {
            return;
        }

        let prefetch_candidates: Vec<ThumbnailRequest> = self.prefetch_order.clone();
        for req in prefetch_candidates {
            if capacity == 0 {
                break;
            }
            if self.ready_leases.contains_key(&req.key)
                || self.in_flight.contains_key(&req.key)
                || self.failed_keys.contains(&req.key)
                || self.evicted_prefetch_keys.contains(&req.key)
            {
                continue;
            }
            // Stop scheduling prefetch as soon as retained output lease count or decoded
            // pixel byte budget is saturated — NEVER evict a prefetch lease just to re-decode!
            let reserved_bytes = req.key.pixel_tier.rgba_bytes();
            if !self.fits_budget(1, reserved_bytes) {
                break;
            }
            let task_id = cx.run(ThumbnailWork::DecodeThumbnail {
                viewport_id: self.viewport_id.clone(),
                generation: self.generation,
                priority: ThumbnailPriority::Prefetch,
                request: req.clone(),
            });
            self.in_flight.insert(
                req.key.clone(),
                InFlightDecode {
                    task_id,
                    reserved_bytes,
                    request: req,
                    priority: ThumbnailPriority::Prefetch,
                    generation: self.generation,
                },
            );
            capacity -= 1;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThumbnailExpected {
    Decode(ThumbnailKey, u64),
    Release(String),
    Evict(ThumbnailKey),
}
impl Feature for ThumbnailWindowSession {
    type ExpectedReply = ThumbnailExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use ThumbnailExpected as E;
        use ThumbnailWork as W;
        match work {
            W::DecodeThumbnail {
                generation,
                request,
                ..
            } => E::Decode(request.key.clone(), *generation),
            W::ReleaseLease { lease_id, .. } => E::Release(lease_id.clone()),
            W::EvictCacheEntry { key } => E::Evict(key.clone()),
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use ThumbnailExpected as E;
        use ThumbnailReply as R;
        match (expected, reply) {
            (
                E::Decode(k, g),
                R::Decoded {
                    key, generation, ..
                }
                | R::DecodeFailed {
                    key, generation, ..
                },
            ) => {
                k == key
                    && g == generation
                    && self
                        .in_flight
                        .get(k)
                        .is_some_and(|job| job.task_id == id && job.generation == *g)
                    && !matches!(reply,R::Decoded{lease_id,..} if lease_id.is_empty() || self.releasing.contains(lease_id) || self.ready_leases.values().any(|lease|lease.lease_id==*lease_id))
            }
            (E::Release(expected), R::LeaseReleased { lease_id }) => expected == lease_id,
            (E::Evict(expected), R::CacheEvicted { key }) => expected == key,
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.thumbnails/v3";

    type Intent = ThumbnailIntent;
    type Reply = ThumbnailReply;
    type Work = ThumbnailWork;
    type Fact = ThumbnailFact;
    type View = ThumbnailWindowSnapshot;
    type Metric = ThumbnailMetric;

    fn view(&self) -> Self::View {
        let in_flight_visible = self
            .in_flight
            .values()
            .filter(|d| d.priority == ThumbnailPriority::Visible)
            .count();
        let in_flight_prefetch = self.in_flight.len().saturating_sub(in_flight_visible);
        ThumbnailWindowSnapshot {
            viewport_id: self.viewport_id.clone(),
            generation: self.generation,
            budget: self.budget.clone(),
            active_players: self.active_players,
            visible_keys: self.visible_order.iter().map(|r| r.key.clone()).collect(),
            prefetch_keys: self.prefetch_order.iter().map(|r| r.key.clone()).collect(),
            active_pane_ids: self.pane_viewports.keys().cloned().collect(),
            ready_leases: self.ready_leases.clone(),
            in_flight_visible,
            in_flight_prefetch,
            decoded_pixel_bytes: self.decoded_pixel_bytes,
            cache_bytes: self.cache_bytes,
            cancelled_obsolete_count: self.cancelled_obsolete_count,
            late_discarded_count: self.late_discarded_count,
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        let mut out = Vec::new();
        // A decode is useful only when the state actually accepts its lease.
        if let Input::Receive {
            reply: ThumbnailReply::Decoded { key, lease_id, .. },
            ..
        } = input
            && self
                .ready_leases
                .get(key)
                .is_some_and(|lease| lease.lease_id == *lease_id)
        {
            out.push(ThumbnailMetric::Decoded);
        }
        for fact in &step.facts {
            match fact {
                ThumbnailFact::LateCompletionDiscarded { .. } => {
                    out.push(ThumbnailMetric::LateDiscarded);
                }
                ThumbnailFact::PressureReclaimed {
                    cancelled_prefetch: 0,
                    evicted_offscreen_leases: 0,
                    evicted_cache_entries: 0,
                    ..
                }
                | ThumbnailFact::Closed => {}
                ThumbnailFact::PressureReclaimed { .. } => {
                    out.push(ThumbnailMetric::PressureReclaimed)
                }
            }
        }
        out
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if self.closed && matches!(input, Input::Send(_)) {
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                ThumbnailIntent::SetViewport {
                    viewport_id,
                    generation,
                    visible,
                    prefetch,
                } => {
                    if *generation < self.generation && *viewport_id == self.viewport_id {
                        return;
                    }
                    self.pane_viewports.clear();
                    let viewport_changed = *viewport_id != self.viewport_id;
                    let generation_changed = *generation > self.generation || viewport_changed;
                    self.viewport_id = viewport_id.clone();
                    self.generation = *generation;

                    // Deduplicate by `(file_hash, derivation_kind, pixel_tier)`:
                    // Visible ALWAYS takes precedence over Prefetch!
                    let mut new_visible_order = Vec::new();
                    let mut new_visible_set = BTreeSet::new();
                    for req in visible {
                        if new_visible_set.insert(req.key.clone()) {
                            new_visible_order.push(req.clone());
                        }
                    }
                    let mut new_prefetch_order = Vec::new();
                    let mut new_prefetch_set = BTreeSet::new();
                    if !new_visible_set.is_empty() {
                        for req in prefetch {
                            if !new_visible_set.contains(&req.key)
                                && new_prefetch_set.insert(req.key.clone())
                            {
                                new_prefetch_order.push(req.clone());
                            }
                        }
                    }
                    self.apply_merged_viewport(
                        viewport_changed,
                        generation_changed,
                        new_visible_order,
                        new_visible_set,
                        new_prefetch_order,
                        new_prefetch_set,
                        cx,
                    );
                }
                ThumbnailIntent::SetPaneViewport {
                    pane_id,
                    generation,
                    visible,
                    prefetch,
                } => {
                    if let Some(existing) = self.pane_viewports.get(pane_id)
                        && *generation < existing.generation
                    {
                        return;
                    }
                    if visible.is_empty() && prefetch.is_empty() {
                        self.pane_viewports.remove(pane_id);
                    } else {
                        self.pane_viewports.insert(
                            pane_id.clone(),
                            PaneThumbnailViewport {
                                pane_id: pane_id.clone(),
                                generation: *generation,
                                visible: visible.clone(),
                                prefetch: prefetch.clone(),
                            },
                        );
                    }
                    self.reconcile_pane_viewports(cx);
                }
                ThumbnailIntent::RemovePaneViewport { pane_id } => {
                    if self.pane_viewports.remove(pane_id).is_some() {
                        self.reconcile_pane_viewports(cx);
                    }
                }
                ThumbnailIntent::SetActivePlayers { active_players } => {
                    self.active_players = (*active_players).min(self.budget.max_active_players);
                }
                ThumbnailIntent::ApplyBudgetPressure => {
                    // Strict reclamation priority protecting foreground active players:
                    // 1) cancel in-flight prefetch -> 2) evict off-screen leases -> 3) reclaim rebuildable cache.
                    self.prefetch_suspended = true;
                    let cancelled_prefetch = self.cancel_in_flight_prefetch(cx);
                    let evicted_offscreen_leases = self.evict_offscreen_leases(true, cx);
                    let evicted_cache_entries =
                        self.reclaim_cache_to_watermark(self.budget.cache_low_watermark_bytes, cx);
                    cx.fact(ThumbnailFact::PressureReclaimed {
                        cancelled_prefetch,
                        evicted_offscreen_leases,
                        evicted_cache_entries,
                        protected_active_players: self.active_players,
                    });
                }
                ThumbnailIntent::InvalidateHashes { file_hashes } => {
                    let invalidated: BTreeSet<&str> =
                        file_hashes.iter().map(String::as_str).collect();
                    self.failed_keys
                        .retain(|k| !invalidated.contains(k.file_hash.as_str()));
                    self.retry_counts
                        .retain(|k, _| !invalidated.contains(k.file_hash.as_str()));
                    self.evicted_prefetch_keys
                        .retain(|k| !invalidated.contains(k.file_hash.as_str()));
                    let in_flight_drop: Vec<ThumbnailKey> = self
                        .in_flight
                        .keys()
                        .filter(|k| invalidated.contains(k.file_hash.as_str()))
                        .cloned()
                        .collect();
                    for key in in_flight_drop {
                        if let Some(dec) = self.in_flight.remove(&key) {
                            cx.cancel(dec.task_id);
                            self.cancelled_obsolete_count =
                                self.cancelled_obsolete_count.saturating_add(1);
                        }
                    }
                    let lease_drop: Vec<ThumbnailKey> = self
                        .ready_leases
                        .keys()
                        .filter(|k| invalidated.contains(k.file_hash.as_str()))
                        .cloned()
                        .collect();
                    for key in lease_drop {
                        let _ = self.release_lease_by_key(&key, cx);
                    }
                    let cache_drop: Vec<ThumbnailKey> = self
                        .cache_entries
                        .keys()
                        .filter(|k| invalidated.contains(k.file_hash.as_str()))
                        .cloned()
                        .collect();
                    for key in cache_drop {
                        if let Some(bytes) = self.cache_entries.remove(&key) {
                            self.cache_bytes = self.cache_bytes.saturating_sub(bytes);
                            self.cache_lru.retain(|k| *k != key);
                            cx.run(ThumbnailWork::EvictCacheEntry { key });
                        }
                    }
                }
                ThumbnailIntent::UpdateBudget { budget } => {
                    let expanded = budget.max_visible_output_leases
                        > self.budget.max_visible_output_leases
                        || budget.max_decoded_pixel_bytes > self.budget.max_decoded_pixel_bytes;
                    self.budget = budget.clone();
                    self.active_players = self.active_players.min(self.budget.max_active_players);
                    if expanded {
                        self.evicted_prefetch_keys.clear();
                        self.prefetch_suspended = false;
                    }
                    let _ = self.evict_offscreen_leases(false, cx);
                    self.enforce_cache_budget(cx);
                    self.schedule_pending(cx);
                }
                ThumbnailIntent::RetryFailed => {
                    self.failed_keys.clear();
                    self.retry_counts.clear();
                    self.schedule_pending(cx);
                }
                ThumbnailIntent::TrackCacheEntry { entry } => {
                    if let Some(prev) = self
                        .cache_entries
                        .insert(entry.key.clone(), entry.cache_bytes)
                    {
                        self.cache_bytes = self.cache_bytes.saturating_sub(prev);
                    }
                    self.cache_bytes = self.cache_bytes.saturating_add(entry.cache_bytes);
                    self.touch_cache_lru(&entry.key);
                    self.enforce_cache_budget(cx);
                }
                ThumbnailIntent::Close => {
                    self.closed = true;
                    for dec in std::mem::take(&mut self.in_flight).into_values() {
                        cx.cancel(dec.task_id);
                    }
                    let lease_keys: Vec<ThumbnailKey> = self.ready_leases.keys().cloned().collect();
                    for key in lease_keys {
                        let _ = self.release_lease_by_key(&key, cx);
                    }
                    self.pane_viewports.clear();
                    self.visible_order.clear();
                    self.visible_set.clear();
                    self.prefetch_order.clear();
                    self.prefetch_set.clear();
                    cx.fact(ThumbnailFact::Closed);
                }
            },
            Input::Receive { reply, .. } => match reply {
                ThumbnailReply::Decoded {
                    key,
                    generation,
                    lease_id,
                    decoded_bytes,
                    cache_bytes,
                } => {
                    self.in_flight.remove(key);
                    let still_wanted =
                        self.visible_set.contains(key) || self.prefetch_set.contains(key);
                    // Late completion from an older generation (or no longer wanted):
                    // discard immediately AND release its lease!
                    if *generation < self.generation || !still_wanted {
                        self.late_discarded_count = self.late_discarded_count.saturating_add(1);
                        self.releasing.insert(lease_id.clone());
                        cx.run(ThumbnailWork::ReleaseLease {
                            lease_id: lease_id.clone(),
                            key: key.clone(),
                        });
                        cx.fact(ThumbnailFact::LateCompletionDiscarded {
                            key: key.clone(),
                            observed_generation: *generation,
                            current_generation: self.generation,
                            released_lease_id: lease_id.clone(),
                        });
                        self.schedule_pending(cx);
                        return;
                    }

                    // The actual surface may exceed the reservation. Reclaim
                    // offscreen outputs for visible work, but never displace
                    // visible leases or spend another decode's reservation.
                    if !self.make_room_for_output(key, *decoded_bytes, cx) {
                        self.failed_keys.insert(key.clone());
                        self.releasing.insert(lease_id.clone());
                        cx.run(ThumbnailWork::ReleaseLease {
                            lease_id: lease_id.clone(),
                            key: key.clone(),
                        });
                        self.schedule_pending(cx);
                        return;
                    }
                    self.ready_leases.insert(
                        key.clone(),
                        OutputLease {
                            lease_id: lease_id.clone(),
                            key: key.clone(),
                            decoded_bytes: *decoded_bytes,
                            generation: *generation,
                        },
                    );
                    self.decoded_pixel_bytes =
                        self.decoded_pixel_bytes.saturating_add(*decoded_bytes);
                    self.touch_lease_lru(key);

                    if *cache_bytes > 0 {
                        if let Some(prev) = self.cache_entries.insert(key.clone(), *cache_bytes) {
                            self.cache_bytes = self.cache_bytes.saturating_sub(prev);
                        }
                        self.cache_bytes = self.cache_bytes.saturating_add(*cache_bytes);
                        self.touch_cache_lru(key);
                    }

                    self.enforce_cache_budget(cx);

                    self.schedule_pending(cx);
                }
                ThumbnailReply::DecodeFailed {
                    key,
                    generation,
                    error,
                } => {
                    self.in_flight.remove(key);
                    if *generation >= self.generation {
                        if !error.retryable {
                            self.failed_keys.insert(key.clone());
                        } else {
                            let attempts = self.retry_counts.entry(key.clone()).or_insert(0);
                            *attempts = attempts.saturating_add(1);
                            if *attempts >= MAX_RETRYABLE_DECODE_ATTEMPTS {
                                self.failed_keys.insert(key.clone());
                            }
                        }
                    }
                    self.schedule_pending(cx);
                }
                ThumbnailReply::LeaseReleased { lease_id } => {
                    self.releasing.remove(lease_id);
                }
                ThumbnailReply::CacheEvicted { .. } => {}
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::{Effect, Store};

    fn gallery(generation: u64, range: std::ops::Range<usize>) -> ThumbnailIntent {
        ThumbnailIntent::SetViewport {
            viewport_id: "gallery".into(),
            generation,
            visible: range
                .map(|i| ThumbnailRequest {
                    key: ThumbnailKey {
                        file_hash: i.to_string(),
                        derivation_kind: ThumbnailDerivationKind::VideoPoster,
                        pixel_tier: ThumbnailPixelTier::Medium,
                    },
                    file_id: i.to_string(),
                    expected_size: if i % 2 == 0 { 1 } else { 1 << 32 },
                })
                .collect(),
            prefetch: vec![],
        }
    }

    fn decoded(job: &InFlightDecode, decoded_bytes: u64) -> ThumbnailReply {
        ThumbnailReply::Decoded {
            key: job.request.key.clone(),
            generation: job.generation,
            lease_id: format!("lease-{}", job.request.file_id),
            decoded_bytes,
            cache_bytes: 0,
        }
    }

    #[test]
    fn gallery_drains_in_bounded_batches_independent_of_source_size() {
        for count in [5, 8, 15, 32] {
            let mut store = Store::new(ThumbnailWindowSession::default());
            let first = store.send(gallery(1, 0..count));
            assert_eq!(first.view.in_flight_visible, 4);
            let actual = 320 * 180 * 4;
            for completed in 1..=count {
                let job = store.state().in_flight.values().next().unwrap().clone();
                let result = store.receive(job.task_id, decoded(&job, actual));
                assert_eq!(result.view.ready_leases.len(), completed);
                assert_eq!(result.view.in_flight_visible, (count - completed).min(4));
                assert_eq!(result.view.decoded_pixel_bytes, completed as u64 * actual);
            }
            assert!(store.pending().is_empty());
        }
    }

    #[test]
    fn gallery_prefetch_reserves_its_own_tier_until_actual_bytes_are_known() {
        let small = 160 * 160 * 4;
        let large = 640 * 640 * 4;
        let budget = ResourceBudget {
            max_decoded_pixel_bytes: large + small,
            ..ResourceBudget::default()
        };
        let mut store = Store::new(ThumbnailWindowSession::new("gallery", budget));
        let mut intent = gallery(1, 0..3);
        let ThumbnailIntent::SetViewport {
            visible, prefetch, ..
        } = &mut intent
        else {
            unreachable!()
        };
        *prefetch = visible.split_off(1);
        visible[0].key.pixel_tier = ThumbnailPixelTier::Large;
        for request in prefetch {
            request.key.pixel_tier = ThumbnailPixelTier::Small;
        }
        let initial = store.send(intent);
        assert_eq!(initial.view.in_flight_visible, 1);
        assert_eq!(initial.view.in_flight_prefetch, 1);
        assert_eq!(store.state().reserved_decoded_bytes(), large + small);

        let job = store.state().in_flight.values().next().unwrap().clone();
        let result = store.receive(job.task_id, decoded(&job, large - small));
        assert_eq!(result.view.in_flight_prefetch, 2);
        assert_eq!(store.state().reserved_decoded_bytes(), large + small);
    }

    #[test]
    fn gallery_accounts_for_reservations_and_reclaims_offscreen_leases() {
        let tile = 320 * 320 * 4;
        let budget = ResourceBudget {
            max_decoded_pixel_bytes: 2 * tile,
            ..ResourceBudget::default()
        };
        let mut store = Store::new(ThumbnailWindowSession::new("gallery", budget));
        assert_eq!(store.send(gallery(1, 0..4)).view.in_flight_visible, 2);
        for _ in 0..2 {
            let job = store.state().in_flight.values().next().unwrap().clone();
            let result = store.receive(job.task_id, decoded(&job, tile));
            assert!(result.step.effects.is_empty());
            assert_eq!(store.state().reserved_decoded_bytes(), 2 * tile);
        }

        let scroll = store.send(gallery(2, 1..3));
        assert_eq!(scroll.view.in_flight_visible, 1);
        assert_eq!(scroll.view.ready_leases.len(), 1);
        assert!(scroll.step.effects.iter().any(|effect| matches!(effect,
            Effect::Run { work: ThumbnailWork::ReleaseLease { lease_id, .. }, .. }
                if lease_id == "lease-0"
        )));
        let job = store.state().in_flight.values().next().unwrap().clone();
        let oversized = store.receive(job.task_id, decoded(&job, tile + 1));
        assert_eq!(oversized.view.decoded_pixel_bytes, tile);
        assert_eq!(oversized.view.in_flight_visible, 0);
        assert!(matches!(oversized.step.effects.as_slice(),
            [Effect::Run { work: ThumbnailWork::ReleaseLease { lease_id, .. }, .. }]
                if lease_id == "lease-2"
        ));
        let retry = store.send(ThumbnailIntent::RetryFailed);
        assert_eq!(retry.view.in_flight_visible, 1);
        let id = store.state().in_flight.values().next().unwrap().task_id;
        let empty = store.send(gallery(3, 0..0));
        assert!(empty.step.effects.contains(&Effect::Cancel { id }));
        assert!(empty.view.ready_leases.is_empty());
        assert_eq!(store.state().reserved_decoded_bytes(), 0);
    }
}
