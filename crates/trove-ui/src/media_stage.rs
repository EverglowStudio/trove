//! `MediaStageSession` state machine (one per media pane):
//! Work/Similar/Flat content sequences, exact Up/Down/Left/Right boundary navigation (B03),
//! re-randomize/rating sequence relocation preserving playback, `media_generation` stale
//! frame/error rejection, in-place retry on read errors, and a strict multi-phase idempotent
//! close drain (`Idle -> DrainingReads -> StoppingAudio -> ReleasingSurfaces -> AwaitingBackendAck -> AwaitingRustClose -> Closed`).

use crate::error::{MediaItemKind, PaneId, UiError, UiErrorCode, ViewSessionId};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use trove_core::library::views::SimilarWorkBinding;

fn default_true() -> bool {
    true
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn deserialize_opt_ui_error_or_string<'de, D>(
    deserializer: D,
) -> Result<Option<UiError>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum UiErrorOrString {
        Structured(UiError),
        Message(String),
    }

    let opt = Option::<UiErrorOrString>::deserialize(deserializer)?;
    Ok(opt.map(|val| match val {
        UiErrorOrString::Structured(err) => err,
        UiErrorOrString::Message(msg) => UiError::new(UiErrorCode::Internal, msg),
    }))
}

/// Fully-resolved fixed-version media target (§07).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaOpenTarget {
    pub session_id: ViewSessionId,
    pub query_generation: u64,
    pub row_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
    pub file_id: String,
    pub expected_hash: String,
    pub expected_size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_occurrence: Option<String>,
    pub media_kind: MediaItemKind,
}

impl MediaOpenTarget {
    /// Stable identity check used when relocating inside a refreshed sequence (re-randomize / rating).
    pub fn same_identity(&self, other: &Self) -> bool {
        if let (Some(wa), Some(wb)) = (&self.work_id, &other.work_id)
            && wa != wb
        {
            return false;
        }
        if let (Some(aa), Some(ab)) = (&self.artifact_id, &other.artifact_id)
            && aa != ab
        {
            return false;
        }
        self.file_id == other.file_id
            && self.binding_id == other.binding_id
            && self.alias_occurrence == other.alias_occurrence
    }
}

/// One Work group inside a Works-mode `MediaSequence`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkMediaGroup {
    pub work_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
    pub members: Vec<MediaOpenTarget>,
}

/// One member inside a Similar cluster preserving clarity rank and live Work bindings (§07).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimilarMediaEntry {
    pub target: MediaOpenTarget,
    pub clarity_rank: i64,
    pub original_rank: i64,
    pub work_bindings: Vec<SimilarWorkBinding>,
}

/// One similarity cluster inside a Similar-mode `MediaSequence`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimilarClusterMediaGroup {
    pub cluster_id: String,
    pub cluster_key: String,
    pub members: Vec<SimilarMediaEntry>,
}

/// Ordered sequence navigating across Works, Similar clusters, or flat directory/search bindings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaSequence {
    Empty,
    Works {
        groups: Vec<WorkMediaGroup>,
    },
    SimilarClusters {
        clusters: Vec<SimilarClusterMediaGroup>,
    },
    Flat {
        items: Vec<MediaOpenTarget>,
    },
}

impl MediaSequence {
    fn group_count(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Works { groups } => groups.len(),
            Self::SimilarClusters { clusters } => clusters.len(),
            Self::Flat { items } => usize::from(!items.is_empty()),
        }
    }

    fn member_count(&self, group_idx: usize) -> usize {
        match self {
            Self::Empty => 0,
            Self::Works { groups } => groups.get(group_idx).map_or(0, |g| g.members.len()),
            Self::SimilarClusters { clusters } => {
                clusters.get(group_idx).map_or(0, |c| c.members.len())
            }
            Self::Flat { items } => {
                if group_idx == 0 {
                    items.len()
                } else {
                    0
                }
            }
        }
    }

    pub fn get(&self, group_idx: usize, member_idx: usize) -> Option<&MediaOpenTarget> {
        match self {
            Self::Empty => None,
            Self::Works { groups } => groups.get(group_idx)?.members.get(member_idx),
            Self::SimilarClusters { clusters } => {
                clusters.get(group_idx)?.members.get(member_idx).map(|m| &m.target)
            }
            Self::Flat { items } => (group_idx == 0).then(|| items.get(member_idx)).flatten(),
        }
    }

    /// Locate a target by exact identity first, falling back to `(work_id, file_id)` or `file_id`.
    pub fn locate(&self, target: &MediaOpenTarget) -> Option<(usize, usize)> {
        let g_count = self.group_count();
        for g in 0..g_count {
            for m in 0..self.member_count(g) {
                if let Some(cand) = self.get(g, m)
                    && cand.same_identity(target)
                {
                    return Some((g, m));
                }
            }
        }
        for g in 0..g_count {
            for m in 0..self.member_count(g) {
                if let Some(cand) = self.get(g, m)
                    && cand.file_id == target.file_id
                    && cand.work_id == target.work_id
                {
                    return Some((g, m));
                }
            }
        }
        None
    }

    /// Return the first valid `(group_idx, member_idx)` with a member.
    fn first_non_empty_group(&self) -> Option<(usize, usize)> {
        for g in 0..self.group_count() {
            if self.member_count(g) > 0 {
                return Some((g, 0));
            }
        }
        None
    }
}

/// Typed read/media error kinds surfaced in place without skipping to another work (§07).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaStageErrorKind {
    VersionChanged,
    NotFound,
    PermissionDenied,
    Unavailable,
    Unsupported,
}

/// Typed error attached to `PlaybackState::Error`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaStageError {
    pub kind: MediaStageErrorKind,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_id: Option<String>,
    pub can_retry_in_place: bool,
}

/// Desired play/pause intent preserved across sequential item switches (§07, B03).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackIntent {
    #[default]
    Paused,
    Playing,
}

/// Live playback state for the active `media_generation`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum PlaybackState {
    #[default]
    Paused,
    Playing,
    Seeking {
        target_ms: u64,
    },
    Error {
        error: MediaStageError,
    },
}

/// Boundary feedback when Up/Down/Left/Right hits global sequence start or end (B03).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoundaryNotice {
    StartOfSequence,
    EndOfSequence,
}

/// Complete report emitted when a `MediaStageSession` finishes its multi-phase close drain (§07).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaStageCloseReport {
    pub pane_id: PaneId,
    pub read_errors: Vec<UiError>,
    pub backend_errors: Vec<UiError>,
    pub cleanup_errors: Vec<UiError>,
    pub coalesced_close_requests: u32,
    /// True when backend release was unacknowledged and blocking Rust reader close was skipped.
    #[serde(default, skip_serializing_if = "is_false")]
    pub skipped_rust_reader_close: bool,
}

impl MediaStageCloseReport {
    pub fn is_clean(&self) -> bool {
        !self.skipped_rust_reader_close
            && self.read_errors.is_empty()
            && self.backend_errors.is_empty()
            && self.cleanup_errors.is_empty()
    }
}

/// Strict multi-phase idempotent close state machine (§07).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaStageClosePhase {
    #[default]
    Idle,
    DrainingReads,
    StoppingAudio,
    ReleasingSurfaces,
    AwaitingBackendAck,
    AwaitingRustClose,
    Closed {
        report: Box<MediaStageCloseReport>,
    },
}

/// Snapshot emitted by `MediaStageSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaStageSnapshot {
    pub pane_id: PaneId,
    pub media_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_target: Option<MediaOpenTarget>,
    pub group_index: Option<usize>,
    pub member_index: Option<usize>,
    pub playback_state: PlaybackState,
    pub playback_intent: PlaybackIntent,
    pub position_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    pub volume: f32,
    pub user_muted: bool,
    pub last_rendered_frame_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_notice: Option<BoundaryNotice>,
    pub close_phase: MediaStageClosePhase,
}

/// Intents driving `MediaStageSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaStageIntent {
    /// Open a sequence starting at `(group_index, member_index)` (first open starts Paused!).
    OpenSequence {
        sequence: MediaSequence,
        group_index: usize,
        member_index: usize,
    },
    /// Open one explicit fixed-version target directly (starts Paused on first open).
    OpenTarget {
        target: MediaOpenTarget,
    },
    /// Refresh underlying sequence (e.g. after re-randomize or rating filter shift) WITHOUT
    /// interrupting the currently playing item or losing playback position (§07, G02)!
    UpdateSequence {
        sequence: MediaSequence,
    },
    /// Up arrow: previous Work/cluster's first member (B03).
    NavigatePrevWork,
    /// Down arrow: next Work/cluster's first member (B03).
    NavigateNextWork,
    /// Left arrow: previous member within Work, wrapping to previous Work's last member (B03).
    NavigatePrevItem,
    /// Right arrow: next member within Work, wrapping to next Work's first member (B03).
    NavigateNextItem,
    Play,
    Pause,
    TogglePlayPause,
    Seek {
        target_ms: u64,
    },
    SetVolume {
        volume: f32,
    },
    SetUserMuted {
        muted: bool,
    },
    /// Retry the exact same current target in place after a read error (never skips!).
    RetryCurrent,
    /// Frame presentation observation from backend; strictly rejected if `media_generation != current`!
    ObserveFrame {
        media_generation: u64,
        position_ms: u64,
    },
    /// Playback position tick; strictly rejected if `media_generation != current`!
    ObservePosition {
        media_generation: u64,
        position_ms: u64,
        duration_ms: Option<u64>,
    },
    /// Async playback/read error observation; strictly rejected if `media_generation != current`!
    ObserveError {
        media_generation: u64,
        error: MediaStageError,
    },
    /// Initiate or coalesce onto the strict multi-phase idempotent close drain (§07).
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingMediaOpen {
    media_generation: u64,
    target: MediaOpenTarget,
    auto_play: bool,
}

/// Asynchronous / host-directed work emitted by `MediaStageSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaStageWork {
    /// Instruct the native host to release image/comic/video leases for `generation`
    /// BEFORE Rust closes the previous media reader and opens the replacement target.
    RetireNativeMedia {
        pane_id: PaneId,
        generation: u64,
    },
    StopAudio {
        pane_id: PaneId,
        /// Present for ordinary switch-time stops; `None` during close drain.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        media_generation: Option<u64>,
    },
    OpenMedia {
        pane_id: PaneId,
        media_generation: u64,
        target: Box<MediaOpenTarget>,
        auto_play: bool,
    },
    SetPlayback {
        pane_id: PaneId,
        media_generation: u64,
        playing: bool,
    },
    SeekMedia {
        pane_id: PaneId,
        media_generation: u64,
        target_ms: u64,
    },
    ApplyAudio {
        pane_id: PaneId,
        volume: f32,
        user_muted: bool,
    },
    // Multi-phase close drain steps:
    DrainReads {
        pane_id: PaneId,
    },
    ReleaseSurfaces {
        pane_id: PaneId,
    },
    AwaitBackendClose {
        pane_id: PaneId,
    },
    CloseRustReader {
        pane_id: PaneId,
    },
}

/// Replies returned to `MediaStageSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaStageReply {
    MediaOpened {
        media_generation: u64,
        duration_ms: Option<u64>,
    },
    MediaOpenFailed {
        media_generation: u64,
        error: MediaStageError,
    },
    SeekCompleted {
        media_generation: u64,
        position_ms: u64,
    },
    SeekFailed {
        media_generation: u64,
        error: MediaStageError,
    },
    NativeMediaRetired {
        generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    // Multi-phase close drain replies:
    ReadsDrained {
        error: Option<UiError>,
    },
    AudioStopped {
        error: Option<UiError>,
    },
    SurfacesReleased {
        error: Option<UiError>,
    },
    BackendClosed {
        #[serde(default = "default_true")]
        acknowledged: bool,
        #[serde(default, deserialize_with = "deserialize_opt_ui_error_or_string")]
        error: Option<UiError>,
    },
    RustReaderClosed {
        error: Option<UiError>,
    },
}

/// Facts emitted by `MediaStageSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaStageFact {
    ItemSwitched {
        pane_id: PaneId,
        media_generation: u64,
        file_id: String,
        work_id: Option<String>,
        preserved_intent: PlaybackIntent,
    },
    StaleObservationRejected {
        pane_id: PaneId,
        observed_generation: u64,
        current_generation: u64,
    },
    HitBoundary {
        pane_id: PaneId,
        notice: BoundaryNotice,
    },
    CloseCoalesced {
        pane_id: PaneId,
        coalesced_count: u32,
    },
    Closed {
        report: Box<MediaStageCloseReport>,
    },
}

/// Allowlisted metric categories for `MediaStageSession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaStageMetric {
    Opened,
    Switched,
    ReadFailed,
    StaleRejected,
    Closed,
}

/// Portable `rust-state` feature owning one media pane's sequence, generation, playback, and close drain.
#[derive(Clone, Debug, PartialEq)]
pub struct MediaStageSession {
    pane_id: PaneId,
    sequence: MediaSequence,
    current_target: Option<MediaOpenTarget>,
    group_index: Option<usize>,
    member_index: Option<usize>,
    /// Fallback cursor used when `UpdateSequence` removes the currently playing item so
    /// subsequent Left/Right/Up/Down navigation still resolves the right neighbor.
    detached_anchor: Option<(usize, usize)>,
    media_generation: u64,
    playback_state: PlaybackState,
    playback_intent: PlaybackIntent,
    position_ms: u64,
    duration_ms: Option<u64>,
    volume: f32,
    user_muted: bool,
    last_rendered_frame_generation: Option<u64>,
    boundary_notice: Option<BoundaryNotice>,
    open_slot: Option<TaskId>,
    audio_stop_slot: Option<TaskId>,
    retire_slot: Option<TaskId>,
    retiring_generation: Option<u64>,
    active_native_generation: Option<u64>,
    active_native_audio: bool,
    pending_open: Option<PendingMediaOpen>,
    seek_slot: Option<TaskId>,
    close_slot: Option<TaskId>,
    close_phase: MediaStageClosePhase,
    pending_close_report: MediaStageCloseReport,
}

impl MediaStageSession {
    pub fn new(pane_id: impl Into<String>) -> Self {
        let pane_id = pane_id.into();
        Self {
            pane_id: pane_id.clone(),
            sequence: MediaSequence::Empty,
            current_target: None,
            group_index: None,
            member_index: None,
            detached_anchor: None,
            media_generation: 0,
            playback_state: PlaybackState::Paused,
            playback_intent: PlaybackIntent::Paused,
            position_ms: 0,
            duration_ms: None,
            volume: 1.0,
            user_muted: false,
            last_rendered_frame_generation: None,
            boundary_notice: None,
            open_slot: None,
            audio_stop_slot: None,
            retire_slot: None,
            retiring_generation: None,
            active_native_generation: None,
            active_native_audio: false,
            pending_open: None,
            seek_slot: None,
            close_slot: None,
            close_phase: MediaStageClosePhase::Idle,
            pending_close_report: MediaStageCloseReport {
                pane_id,
                ..MediaStageCloseReport::default()
            },
        }
    }

    pub fn pane_id(&self) -> &str {
        &self.pane_id
    }

    pub fn media_generation(&self) -> u64 {
        self.media_generation
    }

    pub fn current_target(&self) -> Option<&MediaOpenTarget> {
        self.current_target.as_ref()
    }

    pub fn close_phase(&self) -> &MediaStageClosePhase {
        &self.close_phase
    }

    fn maybe_start_pending_open(&mut self, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        if self.audio_stop_slot.is_some() || self.retire_slot.is_some() {
            return;
        }
        if let Some(pending) = self.pending_open.take()
            && pending.media_generation == self.media_generation
        {
            self.active_native_generation = Some(pending.media_generation);
            self.active_native_audio = pending.target.media_kind.supports_audio();
            cx.run_latest(
                &mut self.open_slot,
                MediaStageWork::OpenMedia {
                    pane_id: self.pane_id.clone(),
                    media_generation: pending.media_generation,
                    target: Box::new(pending.target),
                    auto_play: pending.auto_play,
                },
            );
        }
    }

    fn schedule_open_with_native_retirement(
        &mut self,
        target: MediaOpenTarget,
        auto_play: bool,
        cx: &mut Context<MediaStageWork, MediaStageFact>,
    ) {
        if let Some(old_gen) = self.active_native_generation {
            cx.cancel_slot(&mut self.open_slot);
            self.pending_open = Some(PendingMediaOpen {
                media_generation: self.media_generation,
                target,
                auto_play,
            });
            if self.active_native_audio && self.audio_stop_slot.is_none() {
                cx.run_latest(
                    &mut self.audio_stop_slot,
                    MediaStageWork::StopAudio {
                        pane_id: self.pane_id.clone(),
                        media_generation: Some(self.media_generation),
                    },
                );
            }
            if self.retire_slot.is_none() || self.retiring_generation != Some(old_gen) {
                self.retiring_generation = Some(old_gen);
                cx.run_latest(
                    &mut self.retire_slot,
                    MediaStageWork::RetireNativeMedia {
                        pane_id: self.pane_id.clone(),
                        generation: old_gen,
                    },
                );
            }
        } else {
            cx.cancel_slot(&mut self.audio_stop_slot);
            cx.cancel_slot(&mut self.retire_slot);
            self.retiring_generation = None;
            self.pending_open = None;
            self.active_native_generation = Some(self.media_generation);
            self.active_native_audio = target.media_kind.supports_audio();
            cx.run_latest(
                &mut self.open_slot,
                MediaStageWork::OpenMedia {
                    pane_id: self.pane_id.clone(),
                    media_generation: self.media_generation,
                    target: Box::new(target),
                    auto_play,
                },
            );
        }
    }

    fn switch_to_target(
        &mut self,
        target: MediaOpenTarget,
        group_index: Option<usize>,
        member_index: Option<usize>,
        is_first_open: bool,
        cx: &mut Context<MediaStageWork, MediaStageFact>,
    ) {
        cx.cancel_slot(&mut self.seek_slot);
        self.media_generation = self.media_generation.saturating_add(1);
        self.boundary_notice = None;
        self.position_ms = 0;
        self.duration_ms = None;
        self.group_index = group_index;
        self.member_index = member_index;
        self.detached_anchor = None;

        // First open ALWAYS starts Paused; subsequent item switches preserve `playback_intent` (§07)!
        if is_first_open {
            self.playback_intent = PlaybackIntent::Paused;
        }
        let auto_play = self.playback_intent == PlaybackIntent::Playing
            && target.media_kind.supports_audio();
        self.playback_state = if auto_play {
            PlaybackState::Playing
        } else {
            PlaybackState::Paused
        };

        let file_id = target.file_id.clone();
        let work_id = target.work_id.clone();
        self.current_target = Some(target.clone());

        // When replacing an already-open generation, serialize the replacement `OpenMedia`
        // behind generation-bound `RetireNativeMedia` (and `StopAudio` when audio-capable)
        // so native leases are released BEFORE Rust closes the previous media reader.
        self.schedule_open_with_native_retirement(target, auto_play, cx);
        cx.fact(MediaStageFact::ItemSwitched {
            pane_id: self.pane_id.clone(),
            media_generation: self.media_generation,
            file_id,
            work_id,
            preserved_intent: self.playback_intent,
        });
    }

    fn effective_cursor(&self) -> Option<(usize, usize)> {
        match (self.group_index, self.member_index) {
            (Some(g), Some(m)) => Some((g, m)),
            _ => self.detached_anchor,
        }
    }

    fn navigate_work(&mut self, forward: bool, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        let g_count = self.sequence.group_count();
        if g_count == 0 {
            return;
        }
        let Some((cur_g, _)) = self.effective_cursor() else {
            if let Some((g, m)) = self.sequence.first_non_empty_group()
                && let Some(target) = self.sequence.get(g, m).cloned()
            {
                self.switch_to_target(target, Some(g), Some(m), self.current_target.is_none(), cx);
            }
            return;
        };

        if forward {
            for next_g in (cur_g + 1)..g_count {
                if let Some(target) = self.sequence.get(next_g, 0).cloned() {
                    self.switch_to_target(target, Some(next_g), Some(0), false, cx);
                    return;
                }
            }
            self.boundary_notice = Some(BoundaryNotice::EndOfSequence);
            cx.fact(MediaStageFact::HitBoundary {
                pane_id: self.pane_id.clone(),
                notice: BoundaryNotice::EndOfSequence,
            });
        } else {
            for prev_g in (0..cur_g).rev() {
                if let Some(target) = self.sequence.get(prev_g, 0).cloned() {
                    self.switch_to_target(target, Some(prev_g), Some(0), false, cx);
                    return;
                }
            }
            self.boundary_notice = Some(BoundaryNotice::StartOfSequence);
            cx.fact(MediaStageFact::HitBoundary {
                pane_id: self.pane_id.clone(),
                notice: BoundaryNotice::StartOfSequence,
            });
        }
    }

    fn navigate_item(&mut self, forward: bool, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        let g_count = self.sequence.group_count();
        if g_count == 0 {
            return;
        }
        let Some((cur_g, cur_m)) = self.effective_cursor() else {
            if let Some((g, m)) = self.sequence.first_non_empty_group()
                && let Some(target) = self.sequence.get(g, m).cloned()
            {
                self.switch_to_target(target, Some(g), Some(m), self.current_target.is_none(), cx);
            }
            return;
        };

        if forward {
            let cur_len = self.sequence.member_count(cur_g);
            if cur_m + 1 < cur_len
                && let Some(target) = self.sequence.get(cur_g, cur_m + 1).cloned()
            {
                self.switch_to_target(target, Some(cur_g), Some(cur_m + 1), false, cx);
                return;
            }
            // Wrap to next group's FIRST member!
            for next_g in (cur_g + 1)..g_count {
                if let Some(target) = self.sequence.get(next_g, 0).cloned() {
                    self.switch_to_target(target, Some(next_g), Some(0), false, cx);
                    return;
                }
            }
            self.boundary_notice = Some(BoundaryNotice::EndOfSequence);
            cx.fact(MediaStageFact::HitBoundary {
                pane_id: self.pane_id.clone(),
                notice: BoundaryNotice::EndOfSequence,
            });
        } else {
            if cur_m > 0
                && let Some(target) = self.sequence.get(cur_g, cur_m - 1).cloned()
            {
                self.switch_to_target(target, Some(cur_g), Some(cur_m - 1), false, cx);
                return;
            }
            // Wrap to previous group's LAST member!
            for prev_g in (0..cur_g).rev() {
                let len = self.sequence.member_count(prev_g);
                if len > 0
                    && let Some(target) = self.sequence.get(prev_g, len - 1).cloned()
                {
                    self.switch_to_target(target, Some(prev_g), Some(len - 1), false, cx);
                    return;
                }
            }
            self.boundary_notice = Some(BoundaryNotice::StartOfSequence);
            cx.fact(MediaStageFact::HitBoundary {
                pane_id: self.pane_id.clone(),
                notice: BoundaryNotice::StartOfSequence,
            });
        }
    }
}

impl Feature for MediaStageSession {
    const SCHEMA: &'static str = "trove.ui.media_stage/v1";

    type Intent = MediaStageIntent;
    type Reply = MediaStageReply;
    type Work = MediaStageWork;
    type Fact = MediaStageFact;
    type View = MediaStageSnapshot;
    type Metric = MediaStageMetric;

    fn view(&self) -> Self::View {
        MediaStageSnapshot {
            pane_id: self.pane_id.clone(),
            media_generation: self.media_generation,
            current_target: self.current_target.clone(),
            group_index: self.group_index,
            member_index: self.member_index,
            playback_state: self.playback_state.clone(),
            playback_intent: self.playback_intent,
            position_ms: self.position_ms,
            duration_ms: self.duration_ms,
            volume: self.volume,
            user_muted: self.user_muted,
            last_rendered_frame_generation: self.last_rendered_frame_generation,
            boundary_notice: self.boundary_notice,
            close_phase: self.close_phase.clone(),
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        let mut out = Vec::new();
        match input {
            Input::Receive {
                reply: MediaStageReply::MediaOpened { .. },
                ..
            } => out.push(MediaStageMetric::Opened),
            Input::Receive {
                reply: MediaStageReply::MediaOpenFailed { .. },
                ..
            } => out.push(MediaStageMetric::ReadFailed),
            _ => {}
        }
        for fact in &step.facts {
            match fact {
                MediaStageFact::ItemSwitched { .. } => out.push(MediaStageMetric::Switched),
                MediaStageFact::StaleObservationRejected { .. } => {
                    out.push(MediaStageMetric::StaleRejected);
                }
                MediaStageFact::Closed { .. } => out.push(MediaStageMetric::Closed),
                _ => {}
            }
        }
        out
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        // Strict close-gate: once closing or closed, ONLY `Close` (coalesced) and close-drain replies are accepted!
        if !matches!(self.close_phase, MediaStageClosePhase::Idle) {
            match input {
                Input::Send(MediaStageIntent::Close) => {
                    self.pending_close_report.coalesced_close_requests = self
                        .pending_close_report
                        .coalesced_close_requests
                        .saturating_add(1);
                    if let MediaStageClosePhase::Closed { report } = &mut self.close_phase {
                        report.coalesced_close_requests =
                            self.pending_close_report.coalesced_close_requests;
                    }
                    cx.fact(MediaStageFact::CloseCoalesced {
                        pane_id: self.pane_id.clone(),
                        coalesced_count: self.pending_close_report.coalesced_close_requests,
                    });
                }
                Input::Receive { id, reply } => {
                    // Accept close-drain replies ONLY when the task ID matches the active `close_slot`.
                    // Any stale switch-time `AudioStopped` or older task reply is strictly dropped!
                    if self.close_slot != Some(*id) {
                        return;
                    }
                    self.close_slot = None;
                    match (&self.close_phase, reply) {
                        (MediaStageClosePhase::DrainingReads, MediaStageReply::ReadsDrained { error }) => {
                            if let Some(err) = error {
                                self.pending_close_report.read_errors.push(err.clone());
                            }
                            self.close_phase = MediaStageClosePhase::StoppingAudio;
                            cx.run_latest(
                                &mut self.close_slot,
                                MediaStageWork::StopAudio {
                                    pane_id: self.pane_id.clone(),
                                    media_generation: None,
                                },
                            );
                        }
                        (MediaStageClosePhase::StoppingAudio, MediaStageReply::AudioStopped { error }) => {
                            if let Some(err) = error {
                                self.pending_close_report.backend_errors.push(err.clone());
                            }
                            self.close_phase = MediaStageClosePhase::ReleasingSurfaces;
                            cx.run_latest(
                                &mut self.close_slot,
                                MediaStageWork::ReleaseSurfaces {
                                    pane_id: self.pane_id.clone(),
                                },
                            );
                        }
                        (
                            MediaStageClosePhase::ReleasingSurfaces,
                            MediaStageReply::SurfacesReleased { error },
                        ) => {
                            if let Some(err) = error {
                                self.pending_close_report.cleanup_errors.push(err.clone());
                            }
                            self.close_phase = MediaStageClosePhase::AwaitingBackendAck;
                            cx.run_latest(
                                &mut self.close_slot,
                                MediaStageWork::AwaitBackendClose {
                                    pane_id: self.pane_id.clone(),
                                },
                            );
                        }
                        (
                            MediaStageClosePhase::AwaitingBackendAck,
                            MediaStageReply::BackendClosed {
                                acknowledged,
                                error,
                            },
                        ) => {
                            if let Some(err) = error {
                                self.pending_close_report.backend_errors.push(err.clone());
                            }
                            if !*acknowledged {
                                self.pending_close_report.skipped_rust_reader_close = true;
                                self.pending_close_report.backend_errors.push(UiError::new(
                                    UiErrorCode::FailedPrecondition,
                                    "backend close unacknowledged; skipped blocking reader close",
                                ));
                                let report = self.pending_close_report.clone();
                                self.close_phase = MediaStageClosePhase::Closed {
                                    report: Box::new(report.clone()),
                                };
                                cx.fact(MediaStageFact::Closed {
                                    report: Box::new(report),
                                });
                            } else {
                                self.close_phase = MediaStageClosePhase::AwaitingRustClose;
                                cx.run_latest(
                                    &mut self.close_slot,
                                    MediaStageWork::CloseRustReader {
                                        pane_id: self.pane_id.clone(),
                                    },
                                );
                            }
                        }
                        (
                            MediaStageClosePhase::AwaitingRustClose,
                            MediaStageReply::RustReaderClosed { error },
                        ) => {
                            if let Some(err) = error {
                                self.pending_close_report.cleanup_errors.push(err.clone());
                            }
                            let report = self.pending_close_report.clone();
                            self.close_phase = MediaStageClosePhase::Closed {
                                report: Box::new(report.clone()),
                            };
                            cx.fact(MediaStageFact::Closed {
                                report: Box::new(report),
                            });
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
            return;
        }

        match input {
            Input::Send(intent) => match intent {
                MediaStageIntent::OpenSequence {
                    sequence,
                    group_index,
                    member_index,
                } => {
                    let is_first = self.current_target.is_none();
                    self.sequence = sequence.clone();
                    if let Some(target) = self.sequence.get(*group_index, *member_index).cloned() {
                        self.switch_to_target(
                            target,
                            Some(*group_index),
                            Some(*member_index),
                            is_first,
                            cx,
                        );
                    }
                }
                MediaStageIntent::OpenTarget { target } => {
                    let is_first = self.current_target.is_none();
                    if let Some((g, m)) = self.sequence.locate(target) {
                        self.switch_to_target(target.clone(), Some(g), Some(m), is_first, cx);
                    } else {
                        self.sequence = MediaSequence::Flat {
                            items: vec![target.clone()],
                        };
                        self.switch_to_target(target.clone(), Some(0), Some(0), is_first, cx);
                    }
                }
                MediaStageIntent::UpdateSequence { sequence } => {
                    // Retain current media, `media_generation`, `position_ms`, and `playback_state`!
                    // Re-resolve cursor indices by stable identity for future successor navigation.
                    let prev_cursor = self.effective_cursor();
                    self.sequence = sequence.clone();
                    if let Some(cur) = &self.current_target {
                        if let Some((g, m)) = self.sequence.locate(cur) {
                            self.group_index = Some(g);
                            self.member_index = Some(m);
                            self.detached_anchor = None;
                        } else {
                            self.group_index = None;
                            self.member_index = None;
                            // Clamp previous cursor into the new sequence bounds for neighbor navigation.
                            self.detached_anchor = prev_cursor.and_then(|(g, m)| {
                                let gc = self.sequence.group_count();
                                if gc == 0 {
                                    return None;
                                }
                                let cg = g.min(gc - 1);
                                let mc = self.sequence.member_count(cg);
                                if mc == 0 {
                                    self.sequence.first_non_empty_group()
                                } else {
                                    Some((cg, m.min(mc - 1)))
                                }
                            });
                        }
                    }
                }
                MediaStageIntent::NavigatePrevWork => self.navigate_work(false, cx),
                MediaStageIntent::NavigateNextWork => self.navigate_work(true, cx),
                MediaStageIntent::NavigatePrevItem => self.navigate_item(false, cx),
                MediaStageIntent::NavigateNextItem => self.navigate_item(true, cx),
                MediaStageIntent::Play => {
                    self.playback_intent = PlaybackIntent::Playing;
                    if let Some(cur) = &self.current_target
                        && cur.media_kind.supports_audio()
                    {
                        self.playback_state = PlaybackState::Playing;
                        cx.run(MediaStageWork::SetPlayback {
                            pane_id: self.pane_id.clone(),
                            media_generation: self.media_generation,
                            playing: true,
                        });
                    }
                }
                MediaStageIntent::Pause => {
                    self.playback_intent = PlaybackIntent::Paused;
                    self.playback_state = PlaybackState::Paused;
                    cx.run(MediaStageWork::SetPlayback {
                        pane_id: self.pane_id.clone(),
                        media_generation: self.media_generation,
                        playing: false,
                    });
                }
                MediaStageIntent::TogglePlayPause => {
                    if self.playback_intent == PlaybackIntent::Playing {
                        self.playback_intent = PlaybackIntent::Paused;
                        self.playback_state = PlaybackState::Paused;
                        cx.run(MediaStageWork::SetPlayback {
                            pane_id: self.pane_id.clone(),
                            media_generation: self.media_generation,
                            playing: false,
                        });
                    } else {
                        self.playback_intent = PlaybackIntent::Playing;
                        if let Some(cur) = &self.current_target
                            && cur.media_kind.supports_audio()
                        {
                            self.playback_state = PlaybackState::Playing;
                            cx.run(MediaStageWork::SetPlayback {
                                pane_id: self.pane_id.clone(),
                                media_generation: self.media_generation,
                                playing: true,
                            });
                        }
                    }
                }
                MediaStageIntent::Seek { target_ms } => {
                    if self.current_target.is_none() {
                        return;
                    }
                    self.playback_state = PlaybackState::Seeking {
                        target_ms: *target_ms,
                    };
                    cx.run_latest(
                        &mut self.seek_slot,
                        MediaStageWork::SeekMedia {
                            pane_id: self.pane_id.clone(),
                            media_generation: self.media_generation,
                            target_ms: *target_ms,
                        },
                    );
                }
                MediaStageIntent::SetVolume { volume } => {
                    if volume.is_finite() {
                        self.volume = volume.clamp(0.0, 1.0);
                        cx.run(MediaStageWork::ApplyAudio {
                            pane_id: self.pane_id.clone(),
                            volume: self.volume,
                            user_muted: self.user_muted,
                        });
                    }
                }
                MediaStageIntent::SetUserMuted { muted } => {
                    self.user_muted = *muted;
                    cx.run(MediaStageWork::ApplyAudio {
                        pane_id: self.pane_id.clone(),
                        volume: self.volume,
                        user_muted: self.user_muted,
                    });
                }
                MediaStageIntent::RetryCurrent => {
                    let Some(target) = self.current_target.clone() else {
                        return;
                    };
                    self.media_generation = self.media_generation.saturating_add(1);
                    let auto_play = self.playback_intent == PlaybackIntent::Playing
                        && target.media_kind.supports_audio();
                    self.playback_state = if auto_play {
                        PlaybackState::Playing
                    } else {
                        PlaybackState::Paused
                    };
                    self.schedule_open_with_native_retirement(target, auto_play, cx);
                }
                MediaStageIntent::ObserveFrame {
                    media_generation,
                    position_ms,
                } => {
                    if *media_generation != self.media_generation {
                        cx.fact(MediaStageFact::StaleObservationRejected {
                            pane_id: self.pane_id.clone(),
                            observed_generation: *media_generation,
                            current_generation: self.media_generation,
                        });
                        return;
                    }
                    self.last_rendered_frame_generation = Some(*media_generation);
                    self.position_ms = *position_ms;
                }
                MediaStageIntent::ObservePosition {
                    media_generation,
                    position_ms,
                    duration_ms,
                } => {
                    if *media_generation != self.media_generation {
                        cx.fact(MediaStageFact::StaleObservationRejected {
                            pane_id: self.pane_id.clone(),
                            observed_generation: *media_generation,
                            current_generation: self.media_generation,
                        });
                        return;
                    }
                    self.position_ms = *position_ms;
                    if duration_ms.is_some() {
                        self.duration_ms = *duration_ms;
                    }
                }
                MediaStageIntent::ObserveError {
                    media_generation,
                    error,
                } => {
                    if *media_generation != self.media_generation {
                        cx.fact(MediaStageFact::StaleObservationRejected {
                            pane_id: self.pane_id.clone(),
                            observed_generation: *media_generation,
                            current_generation: self.media_generation,
                        });
                        return;
                    }
                    // Retain current_target & position_ms; offer in-place retry; NEVER skip to next work!
                    self.playback_state = PlaybackState::Error {
                        error: error.clone(),
                    };
                }
                MediaStageIntent::Close => {
                    cx.cancel_slot(&mut self.open_slot);
                    cx.cancel_slot(&mut self.audio_stop_slot);
                    cx.cancel_slot(&mut self.retire_slot);
                    cx.cancel_slot(&mut self.seek_slot);
                    self.retiring_generation = None;
                    self.active_native_generation = None;
                    self.active_native_audio = false;
                    self.pending_open = None;
                    self.playback_state = PlaybackState::Paused;
                    self.close_phase = MediaStageClosePhase::DrainingReads;
                    cx.run_latest(
                        &mut self.close_slot,
                        MediaStageWork::DrainReads {
                            pane_id: self.pane_id.clone(),
                        },
                    );
                }
            },
            Input::Receive { id, reply } => {
                if self.open_slot == Some(*id) {
                    self.open_slot = None;
                }
                if self.seek_slot == Some(*id) {
                    self.seek_slot = None;
                }
                match reply {
                    MediaStageReply::MediaOpened {
                        media_generation,
                        duration_ms,
                    } => {
                        if *media_generation != self.media_generation {
                            cx.fact(MediaStageFact::StaleObservationRejected {
                                pane_id: self.pane_id.clone(),
                                observed_generation: *media_generation,
                                current_generation: self.media_generation,
                            });
                            return;
                        }
                        self.duration_ms = *duration_ms;
                    }
                    MediaStageReply::MediaOpenFailed {
                        media_generation,
                        error,
                    } => {
                        if *media_generation != self.media_generation {
                            cx.fact(MediaStageFact::StaleObservationRejected {
                                pane_id: self.pane_id.clone(),
                                observed_generation: *media_generation,
                                current_generation: self.media_generation,
                            });
                            return;
                        }
                        if self.active_native_generation == Some(*media_generation) {
                            self.active_native_generation = None;
                            self.active_native_audio = false;
                        }
                        self.playback_state = PlaybackState::Error {
                            error: error.clone(),
                        };
                    }
                    MediaStageReply::SeekCompleted {
                        media_generation,
                        position_ms,
                    } => {
                        if *media_generation != self.media_generation {
                            cx.fact(MediaStageFact::StaleObservationRejected {
                                pane_id: self.pane_id.clone(),
                                observed_generation: *media_generation,
                                current_generation: self.media_generation,
                            });
                            return;
                        }
                        self.position_ms = *position_ms;
                        self.playback_state = match self.playback_intent {
                            PlaybackIntent::Playing => PlaybackState::Playing,
                            PlaybackIntent::Paused => PlaybackState::Paused,
                        };
                    }
                    MediaStageReply::SeekFailed {
                        media_generation,
                        error,
                    } => {
                        if *media_generation != self.media_generation {
                            cx.fact(MediaStageFact::StaleObservationRejected {
                                pane_id: self.pane_id.clone(),
                                observed_generation: *media_generation,
                                current_generation: self.media_generation,
                            });
                            return;
                        }
                        self.playback_state = PlaybackState::Error {
                            error: error.clone(),
                        };
                    }
                    MediaStageReply::AudioStopped { .. } => {
                        if self.audio_stop_slot != Some(*id) {
                            return;
                        }
                        self.audio_stop_slot = None;
                        self.active_native_audio = false;
                        self.maybe_start_pending_open(cx);
                    }
                    MediaStageReply::NativeMediaRetired { generation, error } => {
                        if self.retire_slot != Some(*id) {
                            return;
                        }
                        if self.retiring_generation != Some(*generation) {
                            let expected =
                                self.retiring_generation.unwrap_or(self.media_generation);
                            cx.fact(MediaStageFact::StaleObservationRejected {
                                pane_id: self.pane_id.clone(),
                                observed_generation: *generation,
                                current_generation: expected,
                            });
                            if let Some(expected_gen) = self.retiring_generation {
                                cx.run_latest(
                                    &mut self.retire_slot,
                                    MediaStageWork::RetireNativeMedia {
                                        pane_id: self.pane_id.clone(),
                                        generation: expected_gen,
                                    },
                                );
                            }
                            return;
                        }
                        self.retire_slot = None;
                        self.retiring_generation = None;
                        self.active_native_generation = None;
                        if let Some(err_msg) = error {
                            self.pending_close_report
                                .cleanup_errors
                                .push(UiError::new(UiErrorCode::Internal, err_msg.clone()));
                        }
                        self.maybe_start_pending_open(cx);
                    }
                    MediaStageReply::ReadsDrained { .. }
                    | MediaStageReply::SurfacesReleased { .. }
                    | MediaStageReply::BackendClosed { .. }
                    | MediaStageReply::RustReaderClosed { .. } => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod test_store_tests {
    use super::*;
    use rust_state::TestStore;

    #[test]
    fn test_store_double_close_coalesces_idempotently() {
        let initial = MediaStageSession::new("media-ts");
        let initial_view = initial.view();
        let mut s = TestStore::new(initial, initial_view);

        let drain_id = s.send(MediaStageIntent::Close, |e| {
            e.state.close_phase = MediaStageClosePhase::DrainingReads;
            e.state.playback_state = PlaybackState::Paused;
            let id = e.run_latest(
                |st| &mut st.close_slot,
                MediaStageWork::DrainReads {
                    pane_id: "media-ts".into(),
                },
            );
            *e.view = e.state.view();
            id
        });

        s.send(MediaStageIntent::Close, |e| {
            e.state.pending_close_report.coalesced_close_requests = 1;
            e.fact(MediaStageFact::CloseCoalesced {
                pane_id: "media-ts".into(),
                coalesced_count: 1,
            });
            *e.view = e.state.view();
        });

        let stop_id = s.receive(drain_id, MediaStageReply::ReadsDrained { error: None }, |e| {
            e.state.close_slot = None;
            e.state.close_phase = MediaStageClosePhase::StoppingAudio;
            let id = e.run_latest(
                |st| &mut st.close_slot,
                MediaStageWork::StopAudio {
                    pane_id: "media-ts".into(),
                    media_generation: None,
                },
            );
            *e.view = e.state.view();
            id
        });

        let surf_id = s.receive(stop_id, MediaStageReply::AudioStopped { error: None }, |e| {
            e.state.close_slot = None;
            e.state.close_phase = MediaStageClosePhase::ReleasingSurfaces;
            let id = e.run_latest(
                |st| &mut st.close_slot,
                MediaStageWork::ReleaseSurfaces {
                    pane_id: "media-ts".into(),
                },
            );
            *e.view = e.state.view();
            id
        });

        let ack_id = s.receive(
            surf_id,
            MediaStageReply::SurfacesReleased { error: None },
            |e| {
                e.state.close_slot = None;
                e.state.close_phase = MediaStageClosePhase::AwaitingBackendAck;
                let id = e.run_latest(
                    |st| &mut st.close_slot,
                    MediaStageWork::AwaitBackendClose {
                        pane_id: "media-ts".into(),
                    },
                );
                *e.view = e.state.view();
                id
            },
        );

        let rust_id = s.receive(
            ack_id,
            MediaStageReply::BackendClosed {
                acknowledged: true,
                error: None,
            },
            |e| {
            e.state.close_slot = None;
            e.state.close_phase = MediaStageClosePhase::AwaitingRustClose;
            let id = e.run_latest(
                |st| &mut st.close_slot,
                MediaStageWork::CloseRustReader {
                    pane_id: "media-ts".into(),
                },
            );
            *e.view = e.state.view();
            id
        });

        s.receive(
            rust_id,
            MediaStageReply::RustReaderClosed { error: None },
            |e| {
                e.state.close_slot = None;
                e.state.current_target = None;
                e.state.group_index = None;
                e.state.member_index = None;
                let report = e.state.pending_close_report.clone();
                e.state.close_phase = MediaStageClosePhase::Closed {
                    report: Box::new(report.clone()),
                };
                e.fact(MediaStageFact::Closed {
                    report: Box::new(report),
                });
                e.metric(MediaStageMetric::Closed);
                *e.view = e.state.view();
            },
        );

        s.finish();
    }
}
