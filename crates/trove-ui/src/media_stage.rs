//! `MediaStageSession` state machine (one per media pane):
//! Work/Similar/Flat content sequences, exact Up/Down/Left/Right boundary navigation (B03),
//! re-randomize/rating sequence relocation preserving playback, `media_generation` stale
//! frame/error rejection, in-place retry on read errors, and a strict multi-phase idempotent
//! close drain (`Idle -> DrainingReads -> StoppingAudio -> ReleasingSurfaces -> AwaitingBackendAck -> AwaitingRustClose -> Closed`).

use crate::{
    error::{MediaItemKind, PaneId, UiError, UiErrorCode, ViewSessionId},
    view_session::{BatchViewOpenContext, DirectoryMountContext},
};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use trove_core::library::{
    ItemQueryScope, ItemReadVersion,
    views::{DirectoryKey, SimilarWorkBinding, ViewSpec},
};

fn default_true() -> bool {
    true
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn deserialize_opt_ui_error_or_string<'de, D>(deserializer: D) -> Result<Option<UiError>, D::Error>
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
    #[serde(with = "crate::u64_decimal_serde")]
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

fn same_work_member(a: &MediaOpenTarget, b: &MediaOpenTarget) -> bool {
    a.file_id == b.file_id
        && a.binding_id == b.binding_id
        && a.alias_occurrence == b.alias_occurrence
}

fn dedup_work_members(members: Vec<MediaOpenTarget>) -> Vec<MediaOpenTarget> {
    let mut out: Vec<MediaOpenTarget> = Vec::with_capacity(members.len());
    for member in members {
        if !out
            .iter()
            .any(|existing| same_work_member(existing, &member))
        {
            out.push(member);
        }
    }
    out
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
            Self::SimilarClusters { clusters } => clusters
                .get(group_idx)?
                .members
                .get(member_idx)
                .map(|m| &m.target),
            Self::Flat { items } => (group_idx == 0).then(|| items.get(member_idx)).flatten(),
        }
    }

    fn next_item(&self, group: usize, member: usize) -> Option<(usize, usize)> {
        if member + 1 < self.member_count(group) {
            return Some((group, member + 1));
        }
        ((group + 1)..self.group_count())
            .find(|&g| self.member_count(g) > 0)
            .map(|g| (g, 0))
    }

    fn previous_item(&self, group: usize, member: usize) -> Option<(usize, usize)> {
        if member > 0 {
            return Some((group, member - 1));
        }
        (0..group)
            .rev()
            .find_map(|g| self.member_count(g).checked_sub(1).map(|m| (g, m)))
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

    fn direct_anchor(&self, target: &MediaOpenTarget) -> Option<(usize, usize)> {
        let (g, m) = self.locate(target)?;
        let anchor = self.get(g, m)?;
        (anchor.same_identity(target)
            && anchor.session_id == target.session_id
            && anchor.query_generation == target.query_generation
            && anchor.expected_hash == target.expected_hash
            && anchor.expected_size == target.expected_size)
            .then_some((g, m))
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

    /// Merge a newly fetched boundary page into this resident sequence while deduplicating
    /// overlapping items/groups and computing cursor shifts when prepending.
    fn merge_boundary(
        &mut self,
        direction: SequenceContinuationDirection,
        incoming: Self,
    ) -> SequenceMergeOutcome {
        if matches!(self, Self::Empty) {
            let added = incoming.total_items();
            *self = incoming;
            return SequenceMergeOutcome {
                added_entries: added,
                group_shift: 0,
                first_group_member_shift: 0,
            };
        }
        match (self, incoming) {
            (
                Self::Works { groups },
                Self::Works {
                    groups: incoming_groups,
                },
            ) => match direction {
                SequenceContinuationDirection::Next => {
                    let mut added = 0usize;
                    for mut group in incoming_groups {
                        if group.members.is_empty() {
                            continue;
                        }
                        if let Some(existing) =
                            groups.iter_mut().find(|g| g.work_id == group.work_id)
                        {
                            for member in group.members.drain(..) {
                                if !existing
                                    .members
                                    .iter()
                                    .any(|m| same_work_member(m, &member))
                                {
                                    existing.members.push(member);
                                    added += 1;
                                }
                            }
                        } else {
                            group.members = dedup_work_members(group.members);
                            if !group.members.is_empty() {
                                added += group.members.len();
                                groups.push(group);
                            }
                        }
                    }
                    SequenceMergeOutcome {
                        added_entries: added,
                        group_shift: 0,
                        first_group_member_shift: 0,
                    }
                }
                SequenceContinuationDirection::Prev => {
                    let mut prepend_groups: Vec<WorkMediaGroup> = Vec::new();
                    let mut first_group_member_shift = 0usize;
                    let mut added = 0usize;
                    for mut group in incoming_groups {
                        if group.members.is_empty() {
                            continue;
                        }
                        if let Some(first) = groups.first_mut()
                            && first.work_id == group.work_id
                        {
                            let mut new_members = Vec::new();
                            for member in group.members.drain(..) {
                                if !first.members.iter().any(|m| same_work_member(m, &member))
                                    && !new_members.iter().any(|m| same_work_member(m, &member))
                                {
                                    new_members.push(member);
                                }
                            }
                            let delta = new_members.len();
                            if delta > 0 {
                                new_members.append(&mut first.members);
                                first.members = new_members;
                                first_group_member_shift += delta;
                                added += delta;
                            }
                        } else if let Some(existing) =
                            groups.iter_mut().find(|g| g.work_id == group.work_id)
                        {
                            let mut new_members = Vec::new();
                            for member in group.members.drain(..) {
                                if !existing
                                    .members
                                    .iter()
                                    .any(|m| same_work_member(m, &member))
                                    && !new_members.iter().any(|m| same_work_member(m, &member))
                                {
                                    new_members.push(member);
                                }
                            }
                            let delta = new_members.len();
                            if delta > 0 {
                                new_members.append(&mut existing.members);
                                existing.members = new_members;
                                added += delta;
                            }
                        } else if let Some(existing) = prepend_groups
                            .iter_mut()
                            .find(|g| g.work_id == group.work_id)
                        {
                            for member in group.members.drain(..) {
                                if !existing
                                    .members
                                    .iter()
                                    .any(|m| same_work_member(m, &member))
                                {
                                    existing.members.push(member);
                                    added += 1;
                                }
                            }
                        } else {
                            group.members = dedup_work_members(group.members);
                            if !group.members.is_empty() {
                                added += group.members.len();
                                prepend_groups.push(group);
                            }
                        }
                    }
                    let group_shift = prepend_groups.len();
                    if group_shift > 0 {
                        prepend_groups.append(groups);
                        *groups = prepend_groups;
                    }
                    SequenceMergeOutcome {
                        added_entries: added,
                        group_shift,
                        first_group_member_shift,
                    }
                }
            },
            (
                Self::SimilarClusters { clusters },
                Self::SimilarClusters {
                    clusters: incoming_clusters,
                },
            ) => match direction {
                SequenceContinuationDirection::Next => {
                    let mut added = 0usize;
                    for mut cluster in incoming_clusters {
                        if cluster.members.is_empty() {
                            continue;
                        }
                        if let Some(last) = clusters.last_mut()
                            && last.cluster_id == cluster.cluster_id
                        {
                            for member in cluster.members {
                                if !last
                                    .members
                                    .iter()
                                    .any(|m| m.target.same_identity(&member.target))
                                {
                                    last.members.push(member);
                                    added += 1;
                                }
                            }
                        } else if !clusters.iter().any(|c| c.cluster_id == cluster.cluster_id) {
                            added += cluster.members.len();
                            clusters.push(cluster);
                        } else {
                            // Cluster already exists elsewhere; merge any missing members in place.
                            if let Some(existing) = clusters
                                .iter_mut()
                                .find(|c| c.cluster_id == cluster.cluster_id)
                            {
                                for member in cluster.members.drain(..) {
                                    if !existing
                                        .members
                                        .iter()
                                        .any(|m| m.target.same_identity(&member.target))
                                    {
                                        existing.members.push(member);
                                        added += 1;
                                    }
                                }
                            }
                        }
                    }
                    SequenceMergeOutcome {
                        added_entries: added,
                        group_shift: 0,
                        first_group_member_shift: 0,
                    }
                }
                SequenceContinuationDirection::Prev => {
                    let mut prepend_clusters = Vec::new();
                    let mut first_group_member_shift = 0usize;
                    let mut added = 0usize;
                    for cluster in incoming_clusters {
                        if cluster.members.is_empty() {
                            continue;
                        }
                        if let Some(first) = clusters.first_mut()
                            && first.cluster_id == cluster.cluster_id
                        {
                            let mut new_members = Vec::new();
                            for member in cluster.members {
                                if !first
                                    .members
                                    .iter()
                                    .any(|m| m.target.same_identity(&member.target))
                                {
                                    new_members.push(member);
                                }
                            }
                            let delta = new_members.len();
                            if delta > 0 {
                                new_members.append(&mut first.members);
                                first.members = new_members;
                                first_group_member_shift += delta;
                                added += delta;
                            }
                        } else if !clusters.iter().any(|c| c.cluster_id == cluster.cluster_id)
                            && !prepend_clusters.iter().any(|c: &SimilarClusterMediaGroup| {
                                c.cluster_id == cluster.cluster_id
                            })
                        {
                            added += cluster.members.len();
                            prepend_clusters.push(cluster);
                        }
                    }
                    let group_shift = prepend_clusters.len();
                    if group_shift > 0 {
                        prepend_clusters.append(clusters);
                        *clusters = prepend_clusters;
                    }
                    SequenceMergeOutcome {
                        added_entries: added,
                        group_shift,
                        first_group_member_shift,
                    }
                }
            },
            (
                Self::Flat { items },
                Self::Flat {
                    items: incoming_items,
                },
            ) => {
                let fresh: Vec<MediaOpenTarget> = incoming_items
                    .into_iter()
                    .filter(|cand| !items.iter().any(|existing| existing.same_identity(cand)))
                    .collect();
                let added = fresh.len();
                match direction {
                    SequenceContinuationDirection::Next => {
                        items.extend(fresh);
                        SequenceMergeOutcome {
                            added_entries: added,
                            group_shift: 0,
                            first_group_member_shift: 0,
                        }
                    }
                    SequenceContinuationDirection::Prev => {
                        let mut merged = fresh;
                        merged.append(items);
                        *items = merged;
                        SequenceMergeOutcome {
                            added_entries: added,
                            group_shift: 0,
                            first_group_member_shift: added,
                        }
                    }
                }
            }
            _ => SequenceMergeOutcome::default(),
        }
    }

    pub fn total_items(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Works { groups } => groups.iter().map(|g| g.members.len()).sum(),
            Self::SimilarClusters { clusters } => clusters.iter().map(|c| c.members.len()).sum(),
            Self::Flat { items } => items.len(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SequenceMergeOutcome {
    added_entries: usize,
    group_shift: usize,
    first_group_member_shift: usize,
}

/// Direction for fetching an adjacent sequence page at a resident window boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SequenceContinuationDirection {
    Prev,
    Next,
}

/// User navigation step deferred across a boundary page fetch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaNavigationStep {
    PrevWork,
    NextWork,
    PrevItem,
    NextItem,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum DirectNeighbors {
    #[default]
    Ready,
    Pending(Option<MediaNavigationStep>),
    Unavailable,
}

/// Rust-backed origin of a `MediaSequenceWindow` enabling continuous bidirectional
/// boundary continuation across view pages, search hits, directory mounts, similar clusters,
/// and batch results.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaSequenceSource {
    View {
        view_id: String,
        spec: Box<ViewSpec>,
        scope: ItemQueryScope,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_version: Option<ItemReadVersion>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        batch_member_ids: Vec<String>,
    },
    Search {
        query_text: String,
        scope: ItemQueryScope,
    },
    Directory {
        view_id: String,
        mount: Box<DirectoryMountContext>,
        directory_key: DirectoryKey,
        scope: ItemQueryScope,
    },
    SimilarCluster {
        cluster_id: String,
        scope: ItemQueryScope,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_version: Option<ItemReadVersion>,
    },
    Batch {
        context: Box<BatchViewOpenContext>,
        spec: Box<ViewSpec>,
        scope: ItemQueryScope,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_version: Option<ItemReadVersion>,
    },
}

/// A resident media sequence window together with its Rust continuation source and cursors.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaSequenceWindow {
    pub sequence: MediaSequence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Box<MediaSequenceSource>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(default)]
    pub has_prev_page: bool,
    #[serde(default)]
    pub has_next_page: bool,
}

impl MediaSequenceWindow {
    pub fn from_sequence(sequence: MediaSequence) -> Self {
        Self {
            sequence,
            source: None,
            prev_cursor: None,
            next_cursor: None,
            has_prev_page: false,
            has_next_page: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PendingBoundaryRequest {
    request_id: u64,
    direction: SequenceContinuationDirection,
    step: MediaNavigationStep,
    navigation_generation: u64,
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
    Ended,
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

/// Tolerance (ms) for confirming restored playback position before disarming transient-zero guard (Sink 8).
pub const RESTORE_POSITION_TOLERANCE_MS: u64 = 1_500;
/// Tolerance (ms) for confirming an explicit user seek before accepting subsequent position ticks (Sink 8).
pub const EXPLICIT_SEEK_TOLERANCE_MS: u64 = 1_500;

/// Pure tolerance check determining whether `observed_ms` has reached `target_ms` during restore (Sink 8).
pub const fn reached_restored_position(observed_ms: u64, target_ms: u64) -> bool {
    observed_ms.abs_diff(target_ms) <= RESTORE_POSITION_TOLERANCE_MS || observed_ms >= target_ms
}

/// Pure tolerance check determining whether `observed_ms` has settled near an explicit user seek (Sink 8).
pub const fn reached_explicit_seek_target(observed_ms: u64, target_ms: u64) -> bool {
    observed_ms.abs_diff(target_ms) <= EXPLICIT_SEEK_TOLERANCE_MS
}

/// Snapshot emitted by `MediaStageSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaStageSnapshot {
    pub pane_id: PaneId,
    /// Stable across relative steps, including deferred neighbors and page boundaries.
    pub open_id: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub media_generation: u64,
    /// A reader confirmed by MediaOpened and still attachable by this pane.
    #[serde(
        default,
        with = "crate::u64_decimal_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub active_media_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_target: Option<MediaOpenTarget>,
    /// Internal read plan only. Never expose an unopened target to the host.
    #[serde(skip)]
    pub next_image: Option<MediaOpenTarget>,
    #[serde(skip)]
    pub previous_image: Option<MediaOpenTarget>,
    /// The direct open can paint immediately while the view supplies its neighbors.
    #[serde(skip)]
    pub needs_sequence: bool,
    pub group_index: Option<usize>,
    pub member_index: Option<usize>,
    pub playback_state: PlaybackState,
    pub playback_intent: PlaybackIntent,
    pub position_ms: u64,
    /// Authoritative target position hosts must apply (explicit seek -> restore pending -> position, Sink 8).
    #[serde(default)]
    pub target_position_ms: u64,
    /// Non-zero restored target position still awaiting playback open + seek completion (B05).
    /// Protects saved pause positions from being overwritten by transient `0` observations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_pending_position_ms: Option<u64>,
    /// An explicit seek or validated reset makes zero authoritative for persistence.
    #[serde(default, skip_serializing_if = "is_false")]
    pub position_is_explicit: bool,
    /// Monotonic epoch bumped on every explicit seek so hosts never maintain local seek epochs (Sink 8).
    #[serde(default, with = "crate::u64_decimal_serde")]
    pub explicit_seek_epoch: u64,
    /// True once the first video/media frame for `media_generation` has been presented (Sink 8).
    #[serde(default, skip_serializing_if = "is_false")]
    pub first_frame_rendered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    pub volume: f32,
    pub user_muted: bool,
    /// True when this media pane owns exclusive workspace audio playback (Sink 8).
    #[serde(default = "default_true")]
    pub audio_owner: bool,
    /// Final mute state hosts MUST apply verbatim (`user_muted || !audio_owner || muted_by_coordinator`, Sink 8).
    #[serde(default, skip_serializing_if = "is_false")]
    pub effective_muted: bool,
    #[serde(default, with = "crate::u64_decimal_serde::option")]
    pub last_rendered_frame_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_notice: Option<BoundaryNotice>,
    #[serde(default)]
    pub has_prev_page: bool,
    #[serde(default)]
    pub has_next_page: bool,
    #[serde(default)]
    pub loading_boundary: bool,
    /// Re-readable until the page arrives or navigation invalidates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_request: Option<MediaStageFact>,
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
    /// Open a Rust-backed paged sequence window with bidirectional boundary continuation cursors.
    OpenPagedSequence {
        window: Box<MediaSequenceWindow>,
        group_index: usize,
        member_index: usize,
    },
    /// Open one explicit fixed-version target directly (starts Paused on first open).
    OpenTarget {
        target: MediaOpenTarget,
    },
    /// Restore a persisted target paused at `position_ms`, guarding against transient `0`
    /// overwrites until the restore seek completes or the user explicitly seeks (B05).
    RestoreTarget {
        target: MediaOpenTarget,
        position_ms: u64,
    },
    /// Restore a persisted sequence paused at `(group_index, member_index)` and `position_ms` (B05).
    RestoreSequence {
        sequence: MediaSequence,
        group_index: usize,
        member_index: usize,
        position_ms: u64,
    },
    /// Restore a persisted paged sequence paused at `(group_index, member_index)` and `position_ms` (B05).
    RestorePagedSequence {
        window: Box<MediaSequenceWindow>,
        group_index: usize,
        member_index: usize,
        position_ms: u64,
    },
    /// Arm a pending restore position before or right after opening a restored media item (B05).
    ArmRestorePosition {
        position_ms: u64,
    },
    /// Confirm that actual playback has reached/settled at the restored target position for
    /// `media_generation`, disarming the transient-zero restore guard (B05).
    RestorePositionSettled {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        position_ms: u64,
    },
    /// Refresh underlying sequence (e.g. after re-randomize or rating filter shift) WITHOUT
    /// interrupting the currently playing item or losing playback position (§07, G02)!
    UpdateSequence {
        sequence: MediaSequence,
    },
    /// Refresh underlying paged sequence window & continuation cursors without interrupting playback.
    UpdateSequenceWindow {
        window: Box<MediaSequenceWindow>,
    },
    /// Only the coordinator may attach neighbors to an already opened, verified file.
    AttachSequenceWindow {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        window: Box<MediaSequenceWindow>,
    },
    SequenceUnavailable {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
    },
    /// Apply a boundary page fetched by the Rust library driver and complete the pending step.
    ApplySequenceBoundary {
        #[serde(with = "crate::u64_decimal_serde")]
        request_id: u64,
        direction: SequenceContinuationDirection,
        page: MediaSequence,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prev_cursor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_cursor: Option<String>,
        has_more_in_direction: bool,
    },
    /// Report a failed boundary fetch without interrupting current playback or losing position.
    SequenceBoundaryFailed {
        #[serde(with = "crate::u64_decimal_serde")]
        request_id: u64,
        direction: SequenceContinuationDirection,
        error: UiError,
    },
    /// Up arrow: previous Work/cluster's first member (B03).
    NavigatePrevWork {
        expected_open_id: String,
    },
    /// Down arrow: next Work/cluster's first member (B03).
    NavigateNextWork {
        expected_open_id: String,
    },
    /// Left arrow: previous member within Work, wrapping to previous Work's last member (B03).
    NavigatePrevItem {
        expected_open_id: String,
    },
    /// Right arrow: next member within Work, wrapping to next Work's first member (B03).
    NavigateNextItem {
        expected_open_id: String,
    },
    Play,
    Pause,
    TogglePlayPause,
    /// A gesture may cross audio activation. Apply its original direction only to that item.
    SetPlaybackIntent {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        intent: PlaybackIntent,
    },
    Seek {
        target_ms: u64,
    },
    SetVolume {
        volume: f32,
    },
    SetUserMuted {
        muted: bool,
    },
    /// Coordinator-driven exclusive audio ownership update (Sink 8).
    /// Hosts strictly apply `snapshot.effective_muted` without local mute arbitration.
    SetAudioOwnership {
        is_owner: bool,
        #[serde(default)]
        muted_by_coordinator: bool,
    },
    /// Signal that the first frame for `media_generation` rendered, releasing any gated
    /// initial restore seek if not yet dispatched (Sink 8).
    FirstFrameRendered {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
    },
    /// Retry the exact same current target in place after a read error (never skips!).
    RetryCurrent,
    /// Frame presentation observation from backend; strictly rejected if `media_generation != current`!
    ObserveFrame {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        position_ms: u64,
    },
    /// Playback position tick; strictly rejected if `media_generation != current`!
    ObservePosition {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        position_ms: u64,
        duration_ms: Option<u64>,
    },
    /// Native reader selection and backend open have completed.
    ObserveBackendReady {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        duration_ms: Option<u64>,
    },
    /// A backend EOF, not a position tick. Seeking advances the backend generation
    /// without replacing the stage's media generation.
    ObserveEnded {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        #[serde(with = "crate::u64_decimal_serde")]
        backend_generation: u64,
        position_ms: u64,
        duration_ms: Option<u64>,
    },
    /// Async playback/read error observation; strictly rejected if `media_generation != current`!
    ObserveError {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        error: MediaStageError,
    },
    /// Initiate or coalesce onto the strict multi-phase idempotent close drain (§07).
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PendingMediaOpen {
    #[serde(with = "crate::u64_decimal_serde")]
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
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
    },
    StopAudio {
        pane_id: PaneId,
        /// Present for ordinary switch-time stops; `None` during close drain.
        #[serde(
            default,
            with = "crate::u64_decimal_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        media_generation: Option<u64>,
    },
    OpenMedia {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        target: Box<MediaOpenTarget>,
        auto_play: bool,
    },
    SetPlayback {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        playing: bool,
    },
    SeekMedia {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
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
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        duration_ms: Option<u64>,
    },
    MediaOpenFailed {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        error: MediaStageError,
    },
    SeekCompleted {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        position_ms: u64,
    },
    SeekFailed {
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        error: MediaStageError,
    },
    NativeMediaRetired {
        #[serde(with = "crate::u64_decimal_serde")]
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaStageFact {
    ItemSwitched {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        file_id: String,
        work_id: Option<String>,
        media_kind: MediaItemKind,
        preserved_intent: PlaybackIntent,
    },
    /// Emitted when navigation reaches the edge of the resident window and more pages exist
    /// in the backing Rust `MediaSequenceSource`.
    SequenceBoundaryRequested {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        request_id: u64,
        direction: SequenceContinuationDirection,
        source: Box<MediaSequenceSource>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    SequenceBoundaryLoadFailed {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        request_id: u64,
        direction: SequenceContinuationDirection,
        error: UiError,
    },
    StaleObservationRejected {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        observed_generation: u64,
        #[serde(with = "crate::u64_decimal_serde")]
        current_generation: u64,
    },
    /// Emitted once playback position passes Rust's restore & explicit-seek gates (Sink 8)
    /// so `WorkspaceSession` persists the authoritative settled position via `TroveUiCoordinator`.
    PlaybackPositionSettled {
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        position_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        is_playing: bool,
        position_is_explicit: bool,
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MediaStageSession {
    pane_id: PaneId,
    instance_id: String,
    open_serial: u64,
    open_id: String,
    sequence: MediaSequence,
    sequence_source: Option<Box<MediaSequenceSource>>,
    prev_page_cursor: Option<String>,
    next_page_cursor: Option<String>,
    has_prev_page: bool,
    has_next_page: bool,
    boundary_request_seq: u64,
    navigation_generation: u64,
    pending_boundary_request: Option<PendingBoundaryRequest>,
    #[serde(default)]
    direct_neighbors: DirectNeighbors,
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
    restore_pending_position_ms: Option<u64>,
    position_is_explicit: bool,
    explicit_seek_epoch: u64,
    pending_explicit_seek_target_ms: Option<u64>,
    first_frame_rendered: bool,
    restore_seek_dispatched_generation: Option<u64>,
    duration_ms: Option<u64>,
    volume: f32,
    user_muted: bool,
    audio_owner: bool,
    muted_by_coordinator: bool,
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
    play_after_seek: bool,
    last_ended_generation: Option<u64>,
    close_slot: Option<TaskId>,
    close_phase: MediaStageClosePhase,
    pending_close_report: MediaStageCloseReport,
}

impl MediaStageSession {
    pub fn new(pane_id: impl Into<String>) -> Self {
        let pane_id = pane_id.into();
        // The nonce belongs to the recorded initial state, never to a reducer invocation.
        let instance_id = uuid::Uuid::now_v7().to_string();
        Self {
            pane_id: pane_id.clone(),
            open_id: instance_id.clone(),
            instance_id,
            open_serial: 0,
            sequence: MediaSequence::Empty,
            sequence_source: None,
            prev_page_cursor: None,
            next_page_cursor: None,
            has_prev_page: false,
            has_next_page: false,
            boundary_request_seq: 0,
            navigation_generation: 0,
            pending_boundary_request: None,
            direct_neighbors: DirectNeighbors::Ready,
            current_target: None,
            group_index: None,
            member_index: None,
            detached_anchor: None,
            media_generation: 0,
            playback_state: PlaybackState::Paused,
            playback_intent: PlaybackIntent::Paused,
            position_ms: 0,
            restore_pending_position_ms: None,
            position_is_explicit: false,
            explicit_seek_epoch: 0,
            pending_explicit_seek_target_ms: None,
            first_frame_rendered: false,
            restore_seek_dispatched_generation: None,
            duration_ms: None,
            volume: 1.0,
            user_muted: false,
            audio_owner: true,
            muted_by_coordinator: false,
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
            play_after_seek: false,
            last_ended_generation: None,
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

    fn begin_open(&mut self) {
        self.open_serial += 1;
        self.open_id = format!("{}:{}", self.instance_id, self.open_serial);
    }

    pub fn media_generation(&self) -> u64 {
        self.media_generation
    }

    pub fn navigation_generation(&self) -> u64 {
        self.navigation_generation
    }

    fn invalidate_pending_boundary(&mut self) {
        self.direct_neighbors = DirectNeighbors::Ready;
        self.navigation_generation = self.navigation_generation.saturating_add(1);
        self.pending_boundary_request = None;
    }

    pub fn current_target(&self) -> Option<&MediaOpenTarget> {
        self.current_target.as_ref()
    }

    pub fn sequence(&self) -> &MediaSequence {
        &self.sequence
    }

    pub fn sequence_source(&self) -> Option<&MediaSequenceSource> {
        self.sequence_source.as_deref()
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

    fn reset_transport(&mut self, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        cx.cancel_slot(&mut self.seek_slot);
        self.play_after_seek = false;
        self.last_ended_generation = None;
    }

    fn set_playback(&self, playing: bool, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        cx.notify(MediaStageWork::SetPlayback {
            pane_id: self.pane_id.clone(),
            media_generation: self.media_generation,
            playing,
        });
    }

    fn play(&mut self, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        self.playback_intent = PlaybackIntent::Playing;
        if !self
            .current_target
            .as_ref()
            .is_some_and(|t| t.media_kind.supports_audio())
        {
            return;
        }
        // Play alone leaves the renderer at EOF. Wait for the seek command to advance
        // the backend generation before unpausing it.
        if self.playback_state == PlaybackState::Ended {
            self.seek(0, cx);
        }
        // A restored handle is initially paused. Its seek cannot run until the
        // native reader is ready, even if Play arrived before the handle existed.
        if self.seek_slot.is_some()
            || (self.restore_pending_position_ms.is_some()
                && self.restore_seek_dispatched_generation.is_none())
        {
            self.play_after_seek = true;
        } else {
            self.playback_state = PlaybackState::Playing;
            self.set_playback(true, cx);
        }
    }

    fn pause(&mut self, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        if self.playback_state != PlaybackState::Ended {
            self.play_after_seek = false;
            self.playback_intent = PlaybackIntent::Paused;
            self.playback_state = PlaybackState::Paused;
            self.set_playback(false, cx);
        }
    }

    fn seek(&mut self, target_ms: u64, cx: &mut Context<MediaStageWork, MediaStageFact>) {
        self.restore_pending_position_ms = None;
        self.restore_seek_dispatched_generation = None;
        self.position_is_explicit = true;
        self.explicit_seek_epoch = self.explicit_seek_epoch.saturating_add(1);
        self.pending_explicit_seek_target_ms = Some(target_ms);
        self.position_ms = target_ms;
        self.playback_state = PlaybackState::Seeking { target_ms };
        cx.run_latest(
            &mut self.seek_slot,
            MediaStageWork::SeekMedia {
                pane_id: self.pane_id.clone(),
                media_generation: self.media_generation,
                target_ms,
            },
        );
    }

    fn effective_muted(&self) -> bool {
        self.user_muted || !self.audio_owner || self.muted_by_coordinator
    }

    fn arm_restore_position(&mut self, position_ms: u64) {
        self.restore_pending_position_ms = (position_ms > 0).then_some(position_ms);
        self.restore_seek_dispatched_generation = None;
        self.position_is_explicit = false;
        if position_ms > 0 {
            self.position_ms = position_ms;
        }
    }

    fn target_position_ms(&self) -> u64 {
        self.pending_explicit_seek_target_ms
            .or(self.restore_pending_position_ms)
            .unwrap_or(self.position_ms)
    }

    fn switch_to_target(
        &mut self,
        target: MediaOpenTarget,
        group_index: Option<usize>,
        member_index: Option<usize>,
        is_first_open: bool,
        cx: &mut Context<MediaStageWork, MediaStageFact>,
    ) {
        let preserved_restore = if is_first_open {
            self.restore_pending_position_ms.filter(|&ms| ms > 0)
        } else {
            None
        };
        self.switch_to_target_with_restore(
            target,
            group_index,
            member_index,
            is_first_open,
            preserved_restore,
            cx,
        );
    }

    fn switch_to_target_with_restore(
        &mut self,
        target: MediaOpenTarget,
        group_index: Option<usize>,
        member_index: Option<usize>,
        is_first_open: bool,
        restore_position_ms: Option<u64>,
        cx: &mut Context<MediaStageWork, MediaStageFact>,
    ) {
        self.reset_transport(cx);
        self.invalidate_pending_boundary();
        self.media_generation = self.media_generation.saturating_add(1);
        self.boundary_notice = None;
        let pending_restore = restore_position_ms.filter(|&ms| ms > 0);
        self.restore_pending_position_ms = pending_restore;
        self.restore_seek_dispatched_generation = None;
        self.position_is_explicit = false;
        self.pending_explicit_seek_target_ms = None;
        self.first_frame_rendered = false;
        self.position_ms = pending_restore.unwrap_or(0);
        self.duration_ms = None;
        self.group_index = group_index;
        self.member_index = member_index;
        self.detached_anchor = None;

        // First open (and any restart restore) ALWAYS starts Paused; subsequent item switches
        // preserve `playback_intent` (§07)!
        if is_first_open || pending_restore.is_some() {
            self.playback_intent = PlaybackIntent::Paused;
        }
        let auto_play =
            self.playback_intent == PlaybackIntent::Playing && target.media_kind.supports_audio();
        self.playback_state = if auto_play {
            PlaybackState::Playing
        } else {
            PlaybackState::Paused
        };

        let file_id = target.file_id.clone();
        let work_id = target.work_id.clone();
        let media_kind = target.media_kind;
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
            media_kind,
            preserved_intent: self.playback_intent,
        });
    }

    fn effective_cursor(&self) -> Option<(usize, usize)> {
        match (self.group_index, self.member_index) {
            (Some(g), Some(m)) => Some((g, m)),
            _ => self.detached_anchor,
        }
    }

    fn boundary_request(&self) -> Option<MediaStageFact> {
        let pending = self.pending_boundary_request?;
        Some(MediaStageFact::SequenceBoundaryRequested {
            pane_id: self.pane_id.clone(),
            request_id: pending.request_id,
            direction: pending.direction,
            source: self.sequence_source.clone()?,
            cursor: match pending.direction {
                SequenceContinuationDirection::Next => self.next_page_cursor.clone(),
                SequenceContinuationDirection::Prev => self.prev_page_cursor.clone(),
            },
        })
    }

    fn request_boundary_or_hit(
        &mut self,
        direction: SequenceContinuationDirection,
        step: MediaNavigationStep,
        cx: &mut Context<MediaStageWork, MediaStageFact>,
    ) {
        match &mut self.direct_neighbors {
            DirectNeighbors::Pending(pending) => {
                *pending = Some(step);
                return;
            }
            DirectNeighbors::Unavailable => return,
            DirectNeighbors::Ready => {}
        }
        let has_page = match direction {
            SequenceContinuationDirection::Next => self.has_next_page,
            SequenceContinuationDirection::Prev => self.has_prev_page,
        };
        if has_page && self.sequence_source.is_some() {
            if let Some(pending) = self.pending_boundary_request
                && pending.direction == direction
                && pending.navigation_generation == self.navigation_generation
            {
                self.pending_boundary_request = Some(PendingBoundaryRequest {
                    request_id: pending.request_id,
                    direction,
                    step,
                    navigation_generation: self.navigation_generation,
                });
                return;
            }
            self.boundary_request_seq = self.boundary_request_seq.saturating_add(1);
            let request_id = self.boundary_request_seq;
            self.pending_boundary_request = Some(PendingBoundaryRequest {
                request_id,
                direction,
                step,
                navigation_generation: self.navigation_generation,
            });
            if let Some(request) = self.boundary_request() {
                cx.fact(request);
            }
            return;
        }
        let notice = match direction {
            SequenceContinuationDirection::Prev => BoundaryNotice::StartOfSequence,
            SequenceContinuationDirection::Next => BoundaryNotice::EndOfSequence,
        };
        self.boundary_notice = Some(notice);
        cx.fact(MediaStageFact::HitBoundary {
            pane_id: self.pane_id.clone(),
            notice,
        });
    }

    fn navigate_if_current(
        &mut self,
        expected_open_id: &str,
        step: MediaNavigationStep,
        cx: &mut Context<MediaStageWork, MediaStageFact>,
    ) {
        if expected_open_id == self.open_id {
            self.execute_navigation_step(step, cx);
        }
    }

    fn execute_navigation_step(
        &mut self,
        step: MediaNavigationStep,
        cx: &mut Context<MediaStageWork, MediaStageFact>,
    ) {
        match step {
            MediaNavigationStep::PrevWork => self.navigate_work(false, cx),
            MediaNavigationStep::NextWork => self.navigate_work(true, cx),
            MediaNavigationStep::PrevItem => self.navigate_item(false, cx),
            MediaNavigationStep::NextItem => self.navigate_item(true, cx),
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
            self.request_boundary_or_hit(
                SequenceContinuationDirection::Next,
                MediaNavigationStep::NextWork,
                cx,
            );
        } else {
            for prev_g in (0..cur_g).rev() {
                if let Some(target) = self.sequence.get(prev_g, 0).cloned() {
                    self.switch_to_target(target, Some(prev_g), Some(0), false, cx);
                    return;
                }
            }
            self.request_boundary_or_hit(
                SequenceContinuationDirection::Prev,
                MediaNavigationStep::PrevWork,
                cx,
            );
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
            if let Some((g, m)) = self.sequence.next_item(cur_g, cur_m)
                && let Some(target) = self.sequence.get(g, m).cloned()
            {
                self.switch_to_target(target, Some(g), Some(m), false, cx);
                return;
            }
            self.request_boundary_or_hit(
                SequenceContinuationDirection::Next,
                MediaNavigationStep::NextItem,
                cx,
            );
        } else {
            if let Some((g, m)) = self.sequence.previous_item(cur_g, cur_m)
                && let Some(target) = self.sequence.get(g, m).cloned()
            {
                self.switch_to_target(target, Some(g), Some(m), false, cx);
                return;
            }
            self.request_boundary_or_hit(
                SequenceContinuationDirection::Prev,
                MediaNavigationStep::PrevItem,
                cx,
            );
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaStageExpected {
    Open(u64),
    Seek(u64),
    Retire(u64),
    StopForSwitch,
    DrainReads,
    StopForClose,
    ReleaseSurfaces,
    Backend,
    Reader,
    Notification,
}
impl Feature for MediaStageSession {
    type ExpectedReply = MediaStageExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use MediaStageExpected as E;
        use MediaStageWork as W;
        match work {
            W::OpenMedia {
                media_generation, ..
            } => E::Open(*media_generation),
            W::SeekMedia {
                media_generation, ..
            } => E::Seek(*media_generation),
            W::RetireNativeMedia { generation, .. } => E::Retire(*generation),
            W::StopAudio {
                media_generation: Some(_),
                ..
            } => E::StopForSwitch,
            W::StopAudio {
                media_generation: None,
                ..
            } => E::StopForClose,
            W::DrainReads { .. } => E::DrainReads,
            W::ReleaseSurfaces { .. } => E::ReleaseSurfaces,
            W::AwaitBackendClose { .. } => E::Backend,
            W::CloseRustReader { .. } => E::Reader,
            W::SetPlayback { .. } | W::ApplyAudio { .. } => E::Notification,
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use MediaStageClosePhase as Phase;
        use MediaStageExpected as E;
        use MediaStageReply as R;
        match (expected, reply) {
            (
                E::Open(g),
                R::MediaOpened {
                    media_generation, ..
                }
                | R::MediaOpenFailed {
                    media_generation, ..
                },
            ) => self.open_slot == Some(id) && g == media_generation,
            (
                E::Seek(g),
                R::SeekCompleted {
                    media_generation, ..
                }
                | R::SeekFailed {
                    media_generation, ..
                },
            ) => self.seek_slot == Some(id) && g == media_generation,
            (E::Retire(g), R::NativeMediaRetired { generation, .. }) => {
                self.retire_slot == Some(id)
                    && self.retiring_generation == Some(*g)
                    && g == generation
            }
            (E::StopForSwitch, R::AudioStopped { .. }) => self.audio_stop_slot == Some(id),
            _ => {
                self.close_slot == Some(id)
                    && matches!(
                        (&self.close_phase, expected, reply),
                        (Phase::DrainingReads, E::DrainReads, R::ReadsDrained { .. })
                            | (
                                Phase::StoppingAudio,
                                E::StopForClose,
                                R::AudioStopped { .. }
                            )
                            | (
                                Phase::ReleasingSurfaces,
                                E::ReleaseSurfaces,
                                R::SurfacesReleased { .. }
                            )
                            | (
                                Phase::AwaitingBackendAck,
                                E::Backend,
                                R::BackendClosed { .. }
                            )
                            | (
                                Phase::AwaitingRustClose,
                                E::Reader,
                                R::RustReaderClosed { .. }
                            )
                    )
            }
        }
    }

    const SCHEMA: &'static str = "trove.ui.media_stage/v4";

    type Intent = MediaStageIntent;
    type Reply = MediaStageReply;
    type Work = MediaStageWork;
    type Fact = MediaStageFact;
    type View = MediaStageSnapshot;
    type Metric = MediaStageMetric;

    fn view(&self) -> Self::View {
        let cursor = self
            .current_target
            .as_ref()
            .filter(|current| current.media_kind == MediaItemKind::Image)
            .and_then(|_| self.effective_cursor());
        let adjacent_image = |position: Option<(usize, usize)>| {
            position
                .and_then(|(g, m)| self.sequence.get(g, m))
                .filter(|target| target.media_kind == MediaItemKind::Image)
                .cloned()
        };
        MediaStageSnapshot {
            pane_id: self.pane_id.clone(),
            open_id: self.open_id.clone(),
            media_generation: self.media_generation,
            // Native ownership is reserved before opening. The current reader
            // becomes attachable only after the matching open receipt.
            active_media_generation: self.active_native_generation.filter(|generation| {
                *generation == self.media_generation
                    && self.open_slot.is_none()
                    && self.retiring_generation.is_none()
            }),
            current_target: self.current_target.clone(),
            needs_sequence: matches!(self.direct_neighbors, DirectNeighbors::Pending(_)),
            next_image: cursor.and_then(|(g, m)| adjacent_image(self.sequence.next_item(g, m))),
            previous_image: cursor
                .and_then(|(g, m)| adjacent_image(self.sequence.previous_item(g, m))),
            group_index: self.group_index,
            member_index: self.member_index,
            playback_state: self.playback_state.clone(),
            playback_intent: self.playback_intent,
            position_ms: self.position_ms,
            target_position_ms: self.target_position_ms(),
            restore_pending_position_ms: self.restore_pending_position_ms,
            position_is_explicit: self.position_is_explicit,
            explicit_seek_epoch: self.explicit_seek_epoch,
            first_frame_rendered: self.first_frame_rendered,
            duration_ms: self.duration_ms,
            volume: self.volume,
            user_muted: self.user_muted,
            audio_owner: self.audio_owner,
            effective_muted: self.effective_muted(),
            last_rendered_frame_generation: self.last_rendered_frame_generation,
            boundary_notice: self.boundary_notice,
            has_prev_page: self.has_prev_page,
            has_next_page: self.has_next_page,
            loading_boundary: self.pending_boundary_request.is_some(),
            boundary_request: self.boundary_request(),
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
                reply:
                    MediaStageReply::MediaOpened {
                        media_generation, ..
                    },
                ..
            } if *media_generation == self.media_generation => out.push(MediaStageMetric::Opened),
            Input::Receive {
                reply:
                    MediaStageReply::MediaOpenFailed {
                        media_generation, ..
                    },
                ..
            } if *media_generation == self.media_generation => {
                out.push(MediaStageMetric::ReadFailed)
            }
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
                Input::Receive { reply, .. } => {
                    self.close_slot = None;
                    match (&self.close_phase, reply) {
                        (
                            MediaStageClosePhase::DrainingReads,
                            MediaStageReply::ReadsDrained { error },
                        ) => {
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
                        (
                            MediaStageClosePhase::StoppingAudio,
                            MediaStageReply::AudioStopped { error },
                        ) => {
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
                    self.begin_open();
                    let is_first = self.current_target.is_none();
                    self.sequence = sequence.clone();
                    self.sequence_source = None;
                    self.prev_page_cursor = None;
                    self.next_page_cursor = None;
                    self.has_prev_page = false;
                    self.has_next_page = false;
                    self.invalidate_pending_boundary();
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
                MediaStageIntent::OpenPagedSequence {
                    window,
                    group_index,
                    member_index,
                } => {
                    self.begin_open();
                    let is_first = self.current_target.is_none();
                    self.sequence = window.sequence.clone();
                    self.sequence_source = window.source.clone();
                    self.prev_page_cursor = window.prev_cursor.clone();
                    self.next_page_cursor = window.next_cursor.clone();
                    self.has_prev_page = window.has_prev_page;
                    self.has_next_page = window.has_next_page;
                    self.invalidate_pending_boundary();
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
                    self.begin_open();
                    let is_first = self.current_target.is_none();
                    if self.direct_neighbors == DirectNeighbors::Ready
                        && let Some((g, m)) = self.sequence.direct_anchor(target)
                    {
                        self.switch_to_target(target.clone(), Some(g), Some(m), is_first, cx);
                    } else {
                        self.sequence = MediaSequence::Flat {
                            items: vec![target.clone()],
                        };
                        self.sequence_source = None;
                        self.prev_page_cursor = None;
                        self.next_page_cursor = None;
                        self.has_prev_page = false;
                        self.has_next_page = false;
                        self.pending_boundary_request = None;
                        self.switch_to_target(target.clone(), Some(0), Some(0), is_first, cx);
                        self.direct_neighbors =
                            if target.session_id.is_empty() || target.query_generation == 0 {
                                DirectNeighbors::Unavailable
                            } else {
                                DirectNeighbors::Pending(None)
                            };
                    }
                }
                MediaStageIntent::RestoreTarget {
                    target,
                    position_ms,
                } => {
                    // A late workspace binding must not reopen a live target or
                    // replace its neighbors. Only the exact opening clip can
                    // still adopt its saved position before playback or a seek.
                    if let Some(current) = &self.current_target {
                        if current == target
                            && target.media_kind.supports_audio()
                            && *position_ms > 0
                            && self.position_ms == 0
                            && !self.position_is_explicit
                            && !self.first_frame_rendered
                            && self.playback_intent == PlaybackIntent::Paused
                        {
                            self.arm_restore_position(*position_ms);
                        }
                        return;
                    }
                    self.begin_open();
                    let restore_pos = (*position_ms > 0).then_some(*position_ms);
                    if let Some((g, m)) = self.sequence.locate(target) {
                        self.switch_to_target_with_restore(
                            target.clone(),
                            Some(g),
                            Some(m),
                            true,
                            restore_pos,
                            cx,
                        );
                    } else {
                        self.sequence = MediaSequence::Flat {
                            items: vec![target.clone()],
                        };
                        self.sequence_source = None;
                        self.prev_page_cursor = None;
                        self.next_page_cursor = None;
                        self.has_prev_page = false;
                        self.has_next_page = false;
                        self.pending_boundary_request = None;
                        self.switch_to_target_with_restore(
                            target.clone(),
                            Some(0),
                            Some(0),
                            true,
                            restore_pos,
                            cx,
                        );
                    }
                }
                MediaStageIntent::RestoreSequence {
                    sequence,
                    group_index,
                    member_index,
                    position_ms,
                } => {
                    self.begin_open();
                    let restore_pos = (*position_ms > 0).then_some(*position_ms);
                    self.sequence = sequence.clone();
                    self.sequence_source = None;
                    self.prev_page_cursor = None;
                    self.next_page_cursor = None;
                    self.has_prev_page = false;
                    self.has_next_page = false;
                    self.invalidate_pending_boundary();
                    if let Some(target) = self.sequence.get(*group_index, *member_index).cloned() {
                        self.switch_to_target_with_restore(
                            target,
                            Some(*group_index),
                            Some(*member_index),
                            true,
                            restore_pos,
                            cx,
                        );
                    }
                }
                MediaStageIntent::RestorePagedSequence {
                    window,
                    group_index,
                    member_index,
                    position_ms,
                } => {
                    self.begin_open();
                    let restore_pos = (*position_ms > 0).then_some(*position_ms);
                    self.sequence = window.sequence.clone();
                    self.sequence_source = window.source.clone();
                    self.prev_page_cursor = window.prev_cursor.clone();
                    self.next_page_cursor = window.next_cursor.clone();
                    self.has_prev_page = window.has_prev_page;
                    self.has_next_page = window.has_next_page;
                    self.invalidate_pending_boundary();
                    if let Some(target) = self.sequence.get(*group_index, *member_index).cloned() {
                        self.switch_to_target_with_restore(
                            target,
                            Some(*group_index),
                            Some(*member_index),
                            true,
                            restore_pos,
                            cx,
                        );
                    }
                }
                MediaStageIntent::ArmRestorePosition { position_ms } => {
                    self.arm_restore_position(*position_ms);
                }
                MediaStageIntent::RestorePositionSettled {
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
                    // If the restore guard was already disarmed (for example by an explicit user
                    // Seek(0) or an earlier settlement), treat any late RestorePositionSettled as
                    // a stale no-op so it can NEVER overwrite the explicit user position!
                    if self.restore_pending_position_ms.is_none() {
                        return;
                    }
                    self.restore_pending_position_ms = None;
                    self.restore_seek_dispatched_generation = None;
                    self.position_ms = *position_ms;
                }
                MediaStageIntent::UpdateSequence { sequence } => {
                    self.begin_open();
                    // Retain current media, `media_generation`, `position_ms`, and `playback_state`!
                    // Re-resolve cursor indices by stable identity for future successor navigation.
                    let prev_cursor = self.effective_cursor();
                    self.sequence = sequence.clone();
                    self.invalidate_pending_boundary();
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
                MediaStageIntent::SequenceUnavailable { media_generation } => {
                    if *media_generation == self.media_generation
                        && matches!(self.direct_neighbors, DirectNeighbors::Pending(_))
                    {
                        self.direct_neighbors = DirectNeighbors::Unavailable;
                    }
                }
                MediaStageIntent::UpdateSequenceWindow { window }
                | MediaStageIntent::AttachSequenceWindow { window, .. } => {
                    let (cursor, deferred) = if let MediaStageIntent::AttachSequenceWindow {
                        media_generation,
                        ..
                    } = intent
                    {
                        let DirectNeighbors::Pending(step) = self.direct_neighbors else {
                            return;
                        };
                        if *media_generation != self.media_generation {
                            return;
                        }
                        let cursor = self
                            .current_target
                            .as_ref()
                            .and_then(|target| window.sequence.direct_anchor(target));
                        if cursor.is_none() {
                            self.direct_neighbors = DirectNeighbors::Unavailable;
                            return;
                        }
                        (cursor, step)
                    } else {
                        self.begin_open();
                        (
                            self.current_target
                                .as_ref()
                                .and_then(|target| window.sequence.locate(target)),
                            None,
                        )
                    };
                    let prev_cursor = self.effective_cursor();
                    self.sequence = window.sequence.clone();
                    self.sequence_source = window.source.clone();
                    self.prev_page_cursor = window.prev_cursor.clone();
                    self.next_page_cursor = window.next_cursor.clone();
                    self.has_prev_page = window.has_prev_page;
                    self.has_next_page = window.has_next_page;
                    self.invalidate_pending_boundary();
                    if self.current_target.is_some() {
                        if let Some((g, m)) = cursor {
                            self.group_index = Some(g);
                            self.member_index = Some(m);
                            self.detached_anchor = None;
                        } else {
                            self.group_index = None;
                            self.member_index = None;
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
                    if let Some(step) = deferred {
                        self.execute_navigation_step(step, cx);
                    }
                }
                MediaStageIntent::ApplySequenceBoundary {
                    request_id,
                    direction,
                    page,
                    prev_cursor,
                    next_cursor,
                    has_more_in_direction,
                } => {
                    let Some(pending) = self.pending_boundary_request else {
                        return;
                    };
                    if pending.request_id != *request_id
                        || pending.direction != *direction
                        || pending.navigation_generation != self.navigation_generation
                    {
                        return;
                    }
                    self.pending_boundary_request = None;
                    let outcome = self.sequence.merge_boundary(*direction, page.clone());
                    match direction {
                        SequenceContinuationDirection::Prev => {
                            self.prev_page_cursor = prev_cursor.clone();
                            self.has_prev_page = *has_more_in_direction;
                            if let Some(cur) = &self.current_target
                                && let Some((g, m)) = self.sequence.locate(cur)
                            {
                                self.group_index = Some(g);
                                self.member_index = Some(m);
                                self.detached_anchor = None;
                            } else if let Some(g) = &mut self.group_index {
                                if *g == 0
                                    && outcome.first_group_member_shift > 0
                                    && let Some(m) = &mut self.member_index
                                {
                                    *m = m.saturating_add(outcome.first_group_member_shift);
                                }
                                *g = g.saturating_add(outcome.group_shift);
                            } else if let Some((g, m)) = &mut self.detached_anchor {
                                if *g == 0 && outcome.first_group_member_shift > 0 {
                                    *m = m.saturating_add(outcome.first_group_member_shift);
                                }
                                *g = g.saturating_add(outcome.group_shift);
                            }
                        }
                        SequenceContinuationDirection::Next => {
                            self.next_page_cursor = next_cursor.clone();
                            self.has_next_page = *has_more_in_direction;
                            if let Some(cur) = &self.current_target
                                && let Some((g, m)) = self.sequence.locate(cur)
                            {
                                self.group_index = Some(g);
                                self.member_index = Some(m);
                                self.detached_anchor = None;
                            }
                        }
                    }
                    if outcome.added_entries > 0 {
                        self.execute_navigation_step(pending.step, cx);
                    } else if *has_more_in_direction {
                        self.request_boundary_or_hit(*direction, pending.step, cx);
                    } else {
                        let notice = match direction {
                            SequenceContinuationDirection::Prev => BoundaryNotice::StartOfSequence,
                            SequenceContinuationDirection::Next => BoundaryNotice::EndOfSequence,
                        };
                        self.boundary_notice = Some(notice);
                        cx.fact(MediaStageFact::HitBoundary {
                            pane_id: self.pane_id.clone(),
                            notice,
                        });
                    }
                }
                MediaStageIntent::SequenceBoundaryFailed {
                    request_id,
                    direction,
                    error,
                } => {
                    if self.pending_boundary_request.is_none_or(|p| {
                        p.request_id != *request_id
                            || p.direction != *direction
                            || p.navigation_generation != self.navigation_generation
                    }) {
                        return;
                    }
                    self.pending_boundary_request = None;
                    cx.fact(MediaStageFact::SequenceBoundaryLoadFailed {
                        pane_id: self.pane_id.clone(),
                        request_id: *request_id,
                        direction: *direction,
                        error: error.clone(),
                    });
                }
                MediaStageIntent::NavigatePrevWork { expected_open_id } => {
                    self.navigate_if_current(expected_open_id, MediaNavigationStep::PrevWork, cx);
                }
                MediaStageIntent::NavigateNextWork { expected_open_id } => {
                    self.navigate_if_current(expected_open_id, MediaNavigationStep::NextWork, cx);
                }
                MediaStageIntent::NavigatePrevItem { expected_open_id } => {
                    self.navigate_if_current(expected_open_id, MediaNavigationStep::PrevItem, cx);
                }
                MediaStageIntent::NavigateNextItem { expected_open_id } => {
                    self.navigate_if_current(expected_open_id, MediaNavigationStep::NextItem, cx);
                }
                MediaStageIntent::Play => self.play(cx),
                MediaStageIntent::Pause => self.pause(cx),
                MediaStageIntent::TogglePlayPause => match self.playback_intent {
                    PlaybackIntent::Playing => self.pause(cx),
                    PlaybackIntent::Paused => self.play(cx),
                },
                MediaStageIntent::SetPlaybackIntent {
                    media_generation,
                    intent,
                } => {
                    if *media_generation == self.media_generation && *intent != self.playback_intent
                    {
                        match intent {
                            PlaybackIntent::Playing => self.play(cx),
                            PlaybackIntent::Paused => self.pause(cx),
                        }
                    }
                }
                MediaStageIntent::Seek { target_ms } => {
                    if self.current_target.is_some() {
                        self.seek(*target_ms, cx);
                    }
                }
                MediaStageIntent::SetVolume { volume } => {
                    if volume.is_finite() {
                        self.volume = volume.clamp(0.0, 1.0);
                        cx.notify(MediaStageWork::ApplyAudio {
                            pane_id: self.pane_id.clone(),
                            volume: self.volume,
                            user_muted: self.effective_muted(),
                        });
                    }
                }
                MediaStageIntent::SetUserMuted { muted } => {
                    self.user_muted = *muted;
                    cx.notify(MediaStageWork::ApplyAudio {
                        pane_id: self.pane_id.clone(),
                        volume: self.volume,
                        user_muted: self.effective_muted(),
                    });
                }
                MediaStageIntent::SetAudioOwnership {
                    is_owner,
                    muted_by_coordinator,
                } => {
                    self.audio_owner = *is_owner;
                    self.muted_by_coordinator = *muted_by_coordinator;
                    cx.notify(MediaStageWork::ApplyAudio {
                        pane_id: self.pane_id.clone(),
                        volume: self.volume,
                        user_muted: self.effective_muted(),
                    });
                }
                MediaStageIntent::FirstFrameRendered { media_generation } => {
                    if *media_generation != self.media_generation {
                        cx.fact(MediaStageFact::StaleObservationRejected {
                            pane_id: self.pane_id.clone(),
                            observed_generation: *media_generation,
                            current_generation: self.media_generation,
                        });
                        return;
                    }
                    self.first_frame_rendered = true;
                    self.last_rendered_frame_generation = Some(*media_generation);
                    if let Some(restore_ms) = self.restore_pending_position_ms
                        && restore_ms > 0
                        && self.restore_seek_dispatched_generation != Some(*media_generation)
                        && !matches!(self.playback_state, PlaybackState::Error { .. })
                    {
                        if self
                            .duration_ms
                            .is_some_and(|duration| restore_ms >= duration)
                        {
                            self.restore_pending_position_ms = None;
                            self.position_ms = 0;
                            self.position_is_explicit = true;
                            self.play_after_seek = false;
                            if self.playback_intent == PlaybackIntent::Playing {
                                self.play(cx);
                            }
                        } else {
                            self.play_after_seek = self.playback_intent == PlaybackIntent::Playing;
                            self.restore_seek_dispatched_generation = Some(*media_generation);
                            cx.run_latest(
                                &mut self.seek_slot,
                                MediaStageWork::SeekMedia {
                                    pane_id: self.pane_id.clone(),
                                    media_generation: *media_generation,
                                    target_ms: restore_ms,
                                },
                            );
                        }
                    }
                }
                MediaStageIntent::RetryCurrent => {
                    let Some(target) = self.current_target.clone() else {
                        return;
                    };
                    self.reset_transport(cx);
                    self.duration_ms = None;
                    self.media_generation = self.media_generation.saturating_add(1);
                    self.restore_seek_dispatched_generation = None;
                    let auto_play = self.playback_intent == PlaybackIntent::Playing
                        && self.restore_pending_position_ms.is_none()
                        && target.media_kind.supports_audio();
                    self.playback_state = if auto_play {
                        PlaybackState::Playing
                    } else {
                        PlaybackState::Paused
                    };
                    self.schedule_open_with_native_retirement(target, auto_play, cx);
                }
                MediaStageIntent::ObserveBackendReady {
                    media_generation,
                    duration_ms,
                } => {
                    if *media_generation != self.media_generation
                        || matches!(self.playback_state, PlaybackState::Error { .. })
                    {
                        return;
                    }
                    self.duration_ms = duration_ms.or(self.duration_ms);
                    if let Some(restore_ms) = self.restore_pending_position_ms
                        && self.restore_seek_dispatched_generation != Some(*media_generation)
                    {
                        // A saved endpoint has no remaining timeline to resume.
                        // Keep the freshly opened first frame without seeking to EOF.
                        if self
                            .duration_ms
                            .is_some_and(|duration| restore_ms >= duration)
                        {
                            self.restore_pending_position_ms = None;
                            self.position_ms = 0;
                            self.position_is_explicit = true;
                            self.play_after_seek = false;
                            if self.playback_intent == PlaybackIntent::Playing {
                                self.play(cx);
                            }
                            return;
                        }
                        self.play_after_seek = self.playback_intent == PlaybackIntent::Playing;
                        self.restore_seek_dispatched_generation = Some(*media_generation);
                        cx.run_latest(
                            &mut self.seek_slot,
                            MediaStageWork::SeekMedia {
                                pane_id: self.pane_id.clone(),
                                media_generation: *media_generation,
                                target_ms: restore_ms,
                            },
                        );
                    }
                }
                MediaStageIntent::ObserveEnded {
                    media_generation,
                    backend_generation,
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
                    if !self
                        .current_target
                        .as_ref()
                        .is_some_and(|t| t.media_kind.supports_audio())
                        || matches!(self.playback_state, PlaybackState::Error { .. })
                        || self
                            .last_ended_generation
                            .is_some_and(|last| *backend_generation <= last)
                    {
                        return;
                    }
                    self.last_ended_generation = Some(*backend_generation);
                    self.position_ms = *position_ms;
                    self.duration_ms = duration_ms.or(self.duration_ms);
                    self.restore_pending_position_ms = None;
                    self.restore_seek_dispatched_generation = None;
                    self.play_after_seek = false;
                    self.playback_state = PlaybackState::Ended;
                    if self.playback_intent == PlaybackIntent::Playing {
                        self.playback_intent = PlaybackIntent::Paused;
                        self.set_playback(false, cx);
                    }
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
                    self.first_frame_rendered = true;
                    self.last_rendered_frame_generation = Some(*media_generation);
                    if self.playback_state == PlaybackState::Ended {
                        return;
                    }
                    if let Some(explicit_target) = self.pending_explicit_seek_target_ms {
                        if !reached_explicit_seek_target(*position_ms, explicit_target) {
                            return;
                        }
                        self.pending_explicit_seek_target_ms = None;
                    }
                    if let Some(restore_ms) = self.restore_pending_position_ms
                        && restore_ms > 0
                        && !self.position_is_explicit
                    {
                        if *position_ms > 0 && reached_restored_position(*position_ms, restore_ms) {
                            self.restore_pending_position_ms = None;
                            self.restore_seek_dispatched_generation = None;
                            self.position_ms = *position_ms;
                            cx.fact(MediaStageFact::PlaybackPositionSettled {
                                pane_id: self.pane_id.clone(),
                                media_generation: *media_generation,
                                position_ms: *position_ms,
                                duration_ms: self.duration_ms,
                                is_playing: matches!(self.playback_state, PlaybackState::Playing),
                                position_is_explicit: self.position_is_explicit,
                            });
                        }
                    } else {
                        self.position_ms = *position_ms;
                    }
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
                    if self.playback_state == PlaybackState::Ended {
                        return;
                    }
                    if duration_ms.is_some() {
                        self.duration_ms = *duration_ms;
                    }
                    // Gate 1 (Sink 8): discard stale pre-seek observations after an explicit seek.
                    if let Some(explicit_target) = self.pending_explicit_seek_target_ms {
                        if !reached_explicit_seek_target(*position_ms, explicit_target) {
                            return;
                        }
                        self.pending_explicit_seek_target_ms = None;
                    }
                    // Gate 2 (Sink 8): while restore protection is armed, ignore transient 0 /
                    // pre-seek observations until playback reaches `restore_ms` within tolerance.
                    if let Some(restore_ms) = self.restore_pending_position_ms
                        && restore_ms > 0
                        && !self.position_is_explicit
                    {
                        if *position_ms == 0 || !reached_restored_position(*position_ms, restore_ms)
                        {
                            return;
                        }
                        self.restore_pending_position_ms = None;
                        self.restore_seek_dispatched_generation = None;
                    }
                    self.position_ms = *position_ms;
                    cx.fact(MediaStageFact::PlaybackPositionSettled {
                        pane_id: self.pane_id.clone(),
                        media_generation: *media_generation,
                        position_ms: *position_ms,
                        duration_ms: self.duration_ms,
                        is_playing: matches!(self.playback_state, PlaybackState::Playing),
                        position_is_explicit: self.position_is_explicit,
                    });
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
                    self.invalidate_pending_boundary();
                    // Once the last frame is gone, the close snapshot must expose
                    // the same resume position as the live Ended projection.
                    if self.playback_state == PlaybackState::Ended {
                        self.position_ms = 0;
                        self.position_is_explicit = true;
                    }
                    self.play_after_seek = false;
                    self.playback_intent = PlaybackIntent::Paused;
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
                if matches!(
                    reply,
                    MediaStageReply::SeekCompleted { .. } | MediaStageReply::SeekFailed { .. }
                ) {
                    if self.seek_slot != Some(*id) {
                        return;
                    }
                    self.seek_slot = None;
                    if matches!(
                        self.playback_state,
                        PlaybackState::Ended | PlaybackState::Error { .. }
                    ) {
                        self.play_after_seek = false;
                        return;
                    }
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
                        // Opening the library handle precedes native reader selection.
                        // A seek here would leave Opening before select_reader can run.
                        self.duration_ms = self.duration_ms.or(*duration_ms);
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
                        if matches!(self.direct_neighbors, DirectNeighbors::Pending(_)) {
                            self.direct_neighbors = DirectNeighbors::Unavailable;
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
                        if let Some(restore_ms) = self.restore_pending_position_ms {
                            // Keep `restore_pending_position_ms` armed across seek-command
                            // acknowledgement until actual playback confirms the restored position
                            // (via `ObservePosition`/`ObserveFrame` > 0 or `RestorePositionSettled`)
                            // or the user issues an explicit `Seek` (B05).
                            if *position_ms > 0 {
                                self.position_ms = *position_ms;
                            } else {
                                self.position_ms = restore_ms;
                            }
                        } else {
                            self.position_ms = *position_ms;
                            self.pending_explicit_seek_target_ms = None;
                            self.restore_seek_dispatched_generation = None;
                        }
                        if std::mem::take(&mut self.play_after_seek) {
                            self.set_playback(true, cx);
                        }
                        self.playback_state = match self.playback_intent {
                            PlaybackIntent::Playing => PlaybackState::Playing,
                            PlaybackIntent::Paused => PlaybackState::Paused,
                        };
                    }
                    MediaStageReply::SeekFailed {
                        media_generation,
                        error,
                    } => {
                        self.play_after_seek = false;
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
                    MediaStageReply::AudioStopped { error } => {
                        if let Some(error) = error {
                            self.pending_close_report.cleanup_errors.push(error.clone());
                        }
                        self.audio_stop_slot = None;
                        self.active_native_audio = false;
                        self.maybe_start_pending_open(cx);
                    }
                    MediaStageReply::NativeMediaRetired { error, .. } => {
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
        let initial_view = MediaStageSnapshot {
            pane_id: "media-ts".into(),
            open_id: initial.open_id.clone(),
            media_generation: 0,
            active_media_generation: None,
            current_target: None,
            next_image: None,
            previous_image: None,
            needs_sequence: false,
            group_index: None,
            member_index: None,
            playback_state: PlaybackState::Paused,
            playback_intent: PlaybackIntent::Paused,
            position_ms: 0,
            target_position_ms: 0,
            restore_pending_position_ms: None,
            position_is_explicit: false,
            explicit_seek_epoch: 0,
            first_frame_rendered: false,
            duration_ms: None,
            volume: 1.0,
            user_muted: false,
            audio_owner: true,
            effective_muted: false,
            last_rendered_frame_generation: None,
            boundary_notice: None,
            has_prev_page: false,
            has_next_page: false,
            loading_boundary: false,
            boundary_request: None,
            close_phase: MediaStageClosePhase::Idle,
        };
        let mut s = TestStore::new(initial, initial_view);

        let drain_id = s.send(MediaStageIntent::Close, |e| {
            e.state.navigation_generation = 1;
            e.state.close_phase = MediaStageClosePhase::DrainingReads;
            e.state.playback_state = PlaybackState::Paused;
            let id = e.run_latest(
                |st| &mut st.close_slot,
                MediaStageWork::DrainReads {
                    pane_id: "media-ts".into(),
                },
            );
            e.view.close_phase = MediaStageClosePhase::DrainingReads;
            id
        });

        s.send(MediaStageIntent::Close, |e| {
            e.state.pending_close_report.coalesced_close_requests = 1;
            e.fact(MediaStageFact::CloseCoalesced {
                pane_id: "media-ts".into(),
                coalesced_count: 1,
            });
        });

        let stop_id = s.receive(
            drain_id,
            MediaStageReply::ReadsDrained { error: None },
            |e| {
                e.state.close_slot = None;
                e.state.close_phase = MediaStageClosePhase::StoppingAudio;
                let id = e.run_latest(
                    |st| &mut st.close_slot,
                    MediaStageWork::StopAudio {
                        pane_id: "media-ts".into(),
                        media_generation: None,
                    },
                );
                e.view.close_phase = MediaStageClosePhase::StoppingAudio;
                id
            },
        );

        let surf_id = s.receive(
            stop_id,
            MediaStageReply::AudioStopped { error: None },
            |e| {
                e.state.close_slot = None;
                e.state.close_phase = MediaStageClosePhase::ReleasingSurfaces;
                let id = e.run_latest(
                    |st| &mut st.close_slot,
                    MediaStageWork::ReleaseSurfaces {
                        pane_id: "media-ts".into(),
                    },
                );
                e.view.close_phase = MediaStageClosePhase::ReleasingSurfaces;
                id
            },
        );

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
                e.view.close_phase = MediaStageClosePhase::AwaitingBackendAck;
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
                e.view.close_phase = MediaStageClosePhase::AwaitingRustClose;
                id
            },
        );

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
                e.view.close_phase = MediaStageClosePhase::Closed {
                    report: Box::new(MediaStageCloseReport {
                        pane_id: "media-ts".into(),
                        coalesced_close_requests: 1,
                        ..Default::default()
                    }),
                };
            },
        );

        s.finish();
    }

    #[test]
    fn late_restore_position_settled_never_overwrites_explicit_user_seek_zero() {
        use rust_state::Store;

        let mut store = Store::new(MediaStageSession::new("pane-restore-seek"));
        let target = MediaOpenTarget {
            session_id: "view-1".into(),
            query_generation: 1,
            row_id: "row-1".into(),
            title: "clip.mp4".into(),
            work_id: Some("work-1".into()),
            artifact_id: None,
            binding_id: None,
            file_id: "file-1".into(),
            expected_hash: "hash-1".into(),
            expected_size: 4096,
            alias_occurrence: None,
            media_kind: MediaItemKind::Video,
        };
        let tx_restore = store.send(MediaStageIntent::RestoreTarget {
            target,
            position_ms: 83_000,
        });
        let media_gen = tx_restore.view.media_generation;
        assert_eq!(tx_restore.view.restore_pending_position_ms, Some(83_000));
        assert_eq!(tx_restore.view.position_ms, 83_000);
        assert!(!tx_restore.view.position_is_explicit);

        // User explicitly seeks to 0 BEFORE restore settles -> disarms restore guard!
        let tx_seek = store.send(MediaStageIntent::Seek { target_ms: 0 });
        assert_eq!(tx_seek.view.restore_pending_position_ms, None);
        assert_eq!(tx_seek.view.position_ms, 0);
        assert!(tx_seek.view.position_is_explicit);

        // Late RestorePositionSettled for the same media_generation MUST be ignored as a no-op!
        let tx_late = store.send(MediaStageIntent::RestorePositionSettled {
            media_generation: media_gen,
            position_ms: 83_000,
        });
        assert_eq!(tx_late.view.position_ms, 0);
        assert!(tx_late.view.position_is_explicit);
        assert_eq!(tx_late.view.restore_pending_position_ms, None);
    }
}
