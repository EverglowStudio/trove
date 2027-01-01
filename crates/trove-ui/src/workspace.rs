//! Workspace tabs, 3-state sidebar pinning, pane-tree operations, exact layout solver,
//! progressive narrow degradation, tab recovery, and dual-playback audio ownership.

use crate::{
    error::{MediaItemKind, PaneId, SplitId, TabId, UiDebounceDeadline, UiError, ViewSessionId},
    media_stage::{MediaOpenTarget, MediaStageSnapshot, PlaybackState},
    view_session::{BatchViewOpenContext, ViewReference},
};
use rust_state::{Context, Feature, Input};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use trove_core::library::views::{SidebarPinState, ViewAnchor, ViewLayout};

/// Default preferred ratio for a view + media player horizontal split (35% / 65%).
pub const DEFAULT_VIEW_PLAYER_RATIO: f64 = 0.35;
/// Default equal split ratio (50% / 50%).
pub const DEFAULT_EQUAL_RATIO: f64 = 0.5;
/// Default minimum width for a library view pane in logical points.
pub const DEFAULT_MIN_VIEW_WIDTH: f64 = 300.0;
/// Default minimum width for a media stage pane in logical points.
pub const DEFAULT_MIN_MEDIA_WIDTH: f64 = 360.0;
/// Default minimum height for any pane in logical points.
pub const DEFAULT_MIN_PANE_HEIGHT: f64 = 200.0;
/// Default trailing-edge logical-clock debounce delay (ms) for split divider persistence (R4).
pub const DEFAULT_DIVIDER_DEBOUNCE_MS: u64 = 250;
/// Default trailing-edge logical-clock debounce delay (ms) for pane zoom persistence (R4).
pub const DEFAULT_ZOOM_DEBOUNCE_MS: u64 = 200;

/// Logical-clock debounce slot kind owned by `WorkspaceSession` (R4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceDebounceSlot {
    Divider,
    Zoom,
}

/// Built-in sidebar tab IDs matching §02 & A01 (strictly excluding `_objects` and `date-type`).
pub const TAB_SUBSCRIPTIONS: &str = "subscriptions";
pub const TAB_RECENT_IMPORTS: &str = "recent_imports";
pub const TAB_RATED: &str = "rated";
pub const TAB_NATIVE: &str = "native";
pub const TAB_IMPORTED_FILE: &str = "imported-file";
pub const TAB_STASH: &str = "stash";
pub const TAB_SIMILAR: &str = "similar";

/// Fixed bottom sidebar destinations that never participate in 3-state pin sorting.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FixedBottomEntryKind {
    Routes,
    Jobs,
}

/// Badge state shown on the fixed bottom `Jobs` entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobsBadge {
    pub active_count: u64,
    pub has_error: bool,
}

/// Fixed bottom sidebar entry descriptor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixedBottomEntry {
    pub kind: FixedBottomEntryKind,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobs_badge: Option<JobsBadge>,
}

/// Split orientation inside a `PaneNode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SplitAxis {
    Horizontal,
    Vertical,
}

/// Target edge for drag-to-split pane reorganization.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DropEdge {
    Left,
    Right,
    Top,
    Bottom,
}

/// Lightweight inspector target pinned inside one source view pane on single-click.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaneInspectorSelection {
    pub row_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
}

/// Saved view context copied when spawning a split tab from an independent view (B01).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewPaneContext {
    pub view_id: String,
    pub layout: Option<ViewLayout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_override_json: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<ViewAnchor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_query: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_context: Option<BatchViewOpenContext>,
}

impl ViewPaneContext {
    /// Parse this view pane's `view_id` into an explicit typed `ViewReference`
    /// (`PersistedItem` UUID vs `BuiltinAlias` vs `Batch`) without ever probing UUID item
    /// storage with a built-in alias string.
    pub fn view_reference(&self) -> Result<ViewReference, UiError> {
        ViewReference::parse(&self.view_id)
    }
}

/// State of a library view leaf pane.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewPaneState {
    pub session_id: ViewSessionId,
    pub context: ViewPaneContext,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inspector: Option<PaneInspectorSelection>,
    #[serde(default)]
    pub search_input_expanded: bool,
    /// Optional minimum width required by all wide list columns before compact collapse.
    #[serde(default)]
    pub list_columns_min_width: Option<u32>,
    /// Depth of active column navigator path (used for narrow ancestor collapse reporting).
    #[serde(default)]
    pub column_depth: usize,
}

/// Durable reference to the media currently loaded in a media pane.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaPaneBinding {
    pub title: String,
    pub row_id: String,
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

impl From<&MediaOpenTarget> for MediaPaneBinding {
    fn from(target: &MediaOpenTarget) -> Self {
        Self {
            title: target.title.clone(),
            row_id: target.row_id.clone(),
            work_id: target.work_id.clone(),
            artifact_id: target.artifact_id.clone(),
            binding_id: target.binding_id.clone(),
            file_id: target.file_id.clone(),
            expected_hash: target.expected_hash.clone(),
            expected_size: target.expected_size,
            alias_occurrence: target.alias_occurrence.clone(),
            media_kind: target.media_kind,
        }
    }
}

impl MediaStageSnapshot {
    /// Build a `WorkspaceIntent::UpdateMediaStageState` bridging this stage snapshot's
    /// active binding, `media_kind`, position, and playback state into `WorkspaceSession` (B04/B05).
    pub fn to_workspace_stage_update(
        &self,
        tab_id: impl Into<String>,
        activate_audio: bool,
    ) -> Option<WorkspaceIntent> {
        let target = self.current_target.as_ref()?;
        // Hold the final frame in the live stage, but reopen completed media at the start.
        let ended = self.playback_state == PlaybackState::Ended;
        Some(WorkspaceIntent::UpdateMediaStageState {
            tab_id: tab_id.into(),
            pane_id: self.pane_id.clone(),
            media_generation: self.media_generation,
            binding: Some(MediaPaneBinding::from(target)),
            media_kind: target.media_kind,
            position_ms: if ended {
                0
            } else {
                self.restore_pending_position_ms.unwrap_or(self.position_ms)
            },
            is_playing: matches!(self.playback_state, PlaybackState::Playing),
            activate_audio,
            position_is_explicit: ended || self.position_is_explicit,
            restore_pending: self.restore_pending_position_ms.is_some(),
        })
    }
}

/// State of a media player leaf pane.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaPaneState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<MediaPaneBinding>,
    /// A reused player still publishes its old stage until the requested target opens.
    #[serde(skip)]
    pub awaiting_stage_open: bool,
    /// Last accepted generation in this live stage. Zero means no target has been observed.
    #[serde(skip)]
    pub stage_generation: u64,
    pub position_ms: u64,
    pub is_playing: bool,
    pub was_playing_before_leave: bool,
    /// Independent from sidebar `SidebarPinState` (B07): controls reuse on double-click.
    pub player_pinned: bool,
    pub volume: f32,
    /// Manual mute ALWAYS takes precedence over focus/active-audio switching (B04).
    pub user_muted: bool,
}

impl MediaPaneState {
    pub fn paused(binding: MediaPaneBinding) -> Self {
        Self {
            binding: Some(binding),
            awaiting_stage_open: false,
            stage_generation: 0,
            position_ms: 0,
            is_playing: false,
            was_playing_before_leave: false,
            player_pinned: false,
            volume: 1.0,
            user_muted: false,
        }
    }

    pub fn accepts_stage_update(
        &self,
        generation: u64,
        incoming: Option<&MediaPaneBinding>,
    ) -> bool {
        if generation == 0 || generation < self.stage_generation {
            return false;
        }
        // A burst may return to the already displayed item without a new generation.
        if self.awaiting_stage_open {
            return incoming.is_some_and(|next| self.matches_target(next));
        }
        generation > self.stage_generation || incoming.is_none_or(|next| self.matches_target(next))
    }

    pub fn matches_target(&self, next: &MediaPaneBinding) -> bool {
        let Some(current) = &self.binding else {
            return false;
        };
        current.file_id == next.file_id
            && current.expected_hash == next.expected_hash
            && current.expected_size == next.expected_size
            && current.row_id == next.row_id
            && current.work_id == next.work_id
            && current.artifact_id == next.artifact_id
            && current.binding_id == next.binding_id
            && current.alias_occurrence == next.alias_occurrence
    }

    pub fn media_kind(&self) -> MediaItemKind {
        self.binding
            .as_ref()
            .map_or(MediaItemKind::Other, |b| b.media_kind)
    }
}

/// Discriminant for a leaf pane in the pane tree.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PaneKind {
    View(ViewPaneState),
    Media(MediaPaneState),
}

/// One leaf pane with a stable `pane_id`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pane {
    pub pane_id: PaneId,
    pub kind: PaneKind,
}

impl Pane {
    pub fn is_view(&self) -> bool {
        matches!(self.kind, PaneKind::View(_))
    }

    pub fn is_media(&self) -> bool {
        matches!(self.kind, PaneKind::Media(_))
    }

    pub fn as_view(&self) -> Option<&ViewPaneState> {
        match &self.kind {
            PaneKind::View(v) => Some(v),
            PaneKind::Media(_) => None,
        }
    }

    pub fn as_view_mut(&mut self) -> Option<&mut ViewPaneState> {
        match &mut self.kind {
            PaneKind::View(v) => Some(v),
            PaneKind::Media(_) => None,
        }
    }

    pub fn as_media(&self) -> Option<&MediaPaneState> {
        match &self.kind {
            PaneKind::Media(m) => Some(m),
            PaneKind::View(_) => None,
        }
    }

    pub fn as_media_mut(&mut self) -> Option<&mut MediaPaneState> {
        match &mut self.kind {
            PaneKind::Media(m) => Some(m),
            PaneKind::View(_) => None,
        }
    }
}

/// Binary split tree representing one workspace tab's content layout.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "node", rename_all = "snake_case", deny_unknown_fields)]
#[allow(clippy::large_enum_variant)]
pub enum PaneNode {
    Leaf(Pane),
    Split {
        id: SplitId,
        axis: SplitAxis,
        /// User-persisted preferred split ratio in `(0.0, 1.0)`.
        /// NEVER overwritten by automatic narrow degradation.
        ratio: f64,
        first: Box<PaneNode>,
        second: Box<PaneNode>,
    },
}

impl PaneNode {
    /// Two views side-by-side at default 50% / 50% split (§02 & B02).
    pub fn two_views(split_id: impl Into<String>, first: Pane, second: Pane) -> Self {
        Self::Split {
            id: split_id.into(),
            axis: SplitAxis::Horizontal,
            ratio: DEFAULT_EQUAL_RATIO,
            first: Box::new(Self::Leaf(first)),
            second: Box::new(Self::Leaf(second)),
        }
    }

    /// One view + one media player side-by-side at default 35% / 65% split (§02 & B02).
    pub fn view_and_player(split_id: impl Into<String>, view: Pane, player: Pane) -> Self {
        Self::Split {
            id: split_id.into(),
            axis: SplitAxis::Horizontal,
            ratio: DEFAULT_VIEW_PLAYER_RATIO,
            first: Box::new(Self::Leaf(view)),
            second: Box::new(Self::Leaf(player)),
        }
    }

    /// Two `(view + player)` pairs stacked in two rows, each row left-view right-media (§02 & B02).
    #[allow(clippy::too_many_arguments)]
    pub fn two_view_player_pairs(
        outer_split_id: impl Into<String>,
        top_split_id: impl Into<String>,
        bottom_split_id: impl Into<String>,
        top_view: Pane,
        top_player: Pane,
        bottom_view: Pane,
        bottom_player: Pane,
    ) -> Self {
        Self::Split {
            id: outer_split_id.into(),
            axis: SplitAxis::Vertical,
            ratio: DEFAULT_EQUAL_RATIO,
            first: Box::new(Self::view_and_player(top_split_id, top_view, top_player)),
            second: Box::new(Self::view_and_player(
                bottom_split_id,
                bottom_view,
                bottom_player,
            )),
        }
    }

    pub fn pane_count(&self) -> usize {
        match self {
            Self::Leaf(_) => 1,
            Self::Split { first, second, .. } => first.pane_count() + second.pane_count(),
        }
    }

    pub fn is_split(&self) -> bool {
        matches!(self, Self::Split { .. })
    }

    pub fn collect_pane_ids(&self, out: &mut Vec<PaneId>) {
        match self {
            Self::Leaf(pane) => out.push(pane.pane_id.clone()),
            Self::Split { first, second, .. } => {
                first.collect_pane_ids(out);
                second.collect_pane_ids(out);
            }
        }
    }

    pub fn find_pane(&self, pane_id: &str) -> Option<&Pane> {
        match self {
            Self::Leaf(pane) => (pane.pane_id == pane_id).then_some(pane),
            Self::Split { first, second, .. } => first
                .find_pane(pane_id)
                .or_else(|| second.find_pane(pane_id)),
        }
    }

    fn split_contains_pane(&self, split_id: &str, pane_id: &str) -> bool {
        let Self::Split {
            id, first, second, ..
        } = self
        else {
            return false;
        };
        if id == split_id {
            return self.find_pane(pane_id).is_some();
        }
        first.split_contains_pane(split_id, pane_id)
            || second.split_contains_pane(split_id, pane_id)
    }

    pub fn find_pane_mut(&mut self, pane_id: &str) -> Option<&mut Pane> {
        match self {
            Self::Leaf(pane) => (pane.pane_id == pane_id).then_some(pane),
            Self::Split { first, second, .. } => first
                .find_pane_mut(pane_id)
                .or_else(|| second.find_pane_mut(pane_id)),
        }
    }

    pub fn for_each_pane_mut(&mut self, f: &mut impl FnMut(&mut Pane)) {
        match self {
            Self::Leaf(pane) => f(pane),
            Self::Split { first, second, .. } => {
                first.for_each_pane_mut(f);
                second.for_each_pane_mut(f);
            }
        }
    }

    pub fn for_each_pane(&self, f: &mut impl FnMut(&Pane)) {
        match self {
            Self::Leaf(pane) => f(pane),
            Self::Split { first, second, .. } => {
                first.for_each_pane(f);
                second.for_each_pane(f);
            }
        }
    }

    fn contains_id(&self, candidate: &str) -> bool {
        match self {
            Self::Leaf(pane) => {
                pane.pane_id == candidate
                    || pane.as_view().is_some_and(|v| v.session_id == candidate)
            }
            Self::Split {
                id, first, second, ..
            } => id == candidate || first.contains_id(candidate) || second.contains_id(candidate),
        }
    }

    fn max_numeric_id_suffix(&self) -> u64 {
        match self {
            Self::Leaf(pane) => {
                let mut best = parse_trailing_numeric_suffix(&pane.pane_id);
                if let Some(view) = pane.as_view() {
                    best = best.max(parse_trailing_numeric_suffix(&view.session_id));
                }
                best
            }
            Self::Split {
                id, first, second, ..
            } => parse_trailing_numeric_suffix(id)
                .max(first.max_numeric_id_suffix())
                .max(second.max_numeric_id_suffix()),
        }
    }

    fn split_ratio_exists(&self, split_id: &str) -> bool {
        match self {
            Self::Leaf(_) => false,
            Self::Split {
                id, first, second, ..
            } => {
                id == split_id
                    || first.split_ratio_exists(split_id)
                    || second.split_ratio_exists(split_id)
            }
        }
    }

    fn split_ratio_mut(&mut self, split_id: &str) -> Option<&mut f64> {
        match self {
            Self::Leaf(_) => None,
            Self::Split { id, ratio, .. } if id == split_id => Some(ratio),
            Self::Split { first, second, .. } => first
                .split_ratio_mut(split_id)
                .or_else(|| second.split_ratio_mut(split_id)),
        }
    }

    pub fn set_split_ratio(&mut self, split_id: &str, ratio: f64) -> bool {
        if ratio.is_finite()
            && let Some(current) = self.split_ratio_mut(split_id)
        {
            *current = ratio.clamp(0.1, 0.9);
            return true;
        }
        false
    }

    pub fn equalize(&mut self) {
        if let Self::Split {
            ratio,
            first,
            second,
            ..
        } = self
        {
            *ratio = DEFAULT_EQUAL_RATIO;
            first.equalize();
            second.equalize();
        }
    }

    /// Remove a pane by `pane_id`, returning `(removed_pane, surviving_subtree)`.
    pub fn remove_pane(self, pane_id: &str) -> (Option<Pane>, Option<Self>) {
        match self {
            Self::Leaf(pane) => {
                if pane.pane_id == pane_id {
                    (Some(pane), None)
                } else {
                    (None, Some(Self::Leaf(pane)))
                }
            }
            Self::Split {
                id,
                axis,
                ratio,
                first,
                second,
            } => {
                let (removed_first, remaining_first) = first.remove_pane(pane_id);
                if let Some(removed) = removed_first {
                    return match remaining_first {
                        Some(rem) => (
                            Some(removed),
                            Some(Self::Split {
                                id,
                                axis,
                                ratio,
                                first: Box::new(rem),
                                second,
                            }),
                        ),
                        None => (Some(removed), Some(*second)),
                    };
                }
                let (removed_second, remaining_second) = second.remove_pane(pane_id);
                if let Some(removed) = removed_second {
                    return match remaining_second {
                        Some(rem) => (
                            Some(removed),
                            Some(Self::Split {
                                id,
                                axis,
                                ratio,
                                first: remaining_first.map(Box::new).expect("first intact"),
                                second: Box::new(rem),
                            }),
                        ),
                        None => (Some(removed), remaining_first),
                    };
                }
                (
                    None,
                    Some(Self::Split {
                        id,
                        axis,
                        ratio,
                        first: Box::new(remaining_first.expect("first intact")),
                        second: Box::new(remaining_second.expect("second intact")),
                    }),
                )
            }
        }
    }

    /// Insert `incoming` split relative to `target_pane_id` along `edge`, preserving all `pane_id`s.
    pub fn split_at_edge(
        self,
        target_pane_id: &str,
        incoming: Pane,
        edge: DropEdge,
        new_split_id: SplitId,
    ) -> (Self, bool) {
        match self {
            Self::Leaf(target) => {
                if target.pane_id != target_pane_id {
                    return (Self::Leaf(target), false);
                }
                let axis = match edge {
                    DropEdge::Left | DropEdge::Right => SplitAxis::Horizontal,
                    DropEdge::Top | DropEdge::Bottom => SplitAxis::Vertical,
                };
                let (first, second) = match edge {
                    DropEdge::Left | DropEdge::Top => (incoming, target),
                    DropEdge::Right | DropEdge::Bottom => (target, incoming),
                };
                let ratio = if axis == SplitAxis::Horizontal && first.is_view() && second.is_media()
                {
                    DEFAULT_VIEW_PLAYER_RATIO
                } else if axis == SplitAxis::Horizontal && first.is_media() && second.is_view() {
                    1.0 - DEFAULT_VIEW_PLAYER_RATIO
                } else {
                    DEFAULT_EQUAL_RATIO
                };
                (
                    Self::Split {
                        id: new_split_id,
                        axis,
                        ratio,
                        first: Box::new(Self::Leaf(first)),
                        second: Box::new(Self::Leaf(second)),
                    },
                    true,
                )
            }
            Self::Split {
                id,
                axis,
                ratio,
                first,
                second,
            } => {
                let (new_first, inserted) = first.split_at_edge(
                    target_pane_id,
                    incoming.clone(),
                    edge,
                    new_split_id.clone(),
                );
                if inserted {
                    return (
                        Self::Split {
                            id,
                            axis,
                            ratio,
                            first: Box::new(new_first),
                            second,
                        },
                        true,
                    );
                }
                let (new_second, inserted) =
                    second.split_at_edge(target_pane_id, incoming, edge, new_split_id);
                (
                    Self::Split {
                        id,
                        axis,
                        ratio,
                        first: Box::new(new_first),
                        second: Box::new(new_second),
                    },
                    inserted,
                )
            }
        }
    }
}

/// 2D rectangle in logical points.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rect {
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
}

impl Rect {
    pub const fn new(x: f64, y: f64, width: f64, height: f64) -> Self {
        Self {
            x,
            y,
            width,
            height,
        }
    }
}

/// Layout chrome dimensions and minimum pane budgets.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LayoutChrome {
    pub sidebar_width: f64,
    pub divider_thickness: f64,
    pub outer_padding: f64,
    pub pane_border: f64,
    pub toolbar_height: f64,
    pub section_header_height: f64,
    pub list_row_height: f64,
    pub min_view_width: f64,
    pub min_media_width: f64,
    pub min_pane_height: f64,
    /// Width threshold below which search input and secondary toolbar actions collapse.
    pub search_collapse_width: f64,
    /// Width threshold below which distant ancestor columns collapse in Column mode.
    pub column_ancestor_collapse_width: f64,
}

impl Default for LayoutChrome {
    fn default() -> Self {
        Self::mac_default()
    }
}

impl LayoutChrome {
    /// Standard Mac Catalyst workspace chrome metrics.
    pub const fn mac_default() -> Self {
        Self {
            sidebar_width: 220.0,
            divider_thickness: 1.0,
            outer_padding: 0.0,
            pane_border: 0.0,
            toolbar_height: 36.0,
            section_header_height: 24.0,
            list_row_height: 36.0,
            min_view_width: DEFAULT_MIN_VIEW_WIDTH,
            min_media_width: DEFAULT_MIN_MEDIA_WIDTH,
            min_pane_height: DEFAULT_MIN_PANE_HEIGHT,
            search_collapse_width: 460.0,
            column_ancestor_collapse_width: 560.0,
        }
    }

    /// Zero-chrome metrics for evaluating pure net content bounds directly.
    pub const fn net() -> Self {
        Self {
            sidebar_width: 0.0,
            divider_thickness: 0.0,
            outer_padding: 0.0,
            pane_border: 0.0,
            toolbar_height: 36.0,
            section_header_height: 24.0,
            list_row_height: 36.0,
            min_view_width: DEFAULT_MIN_VIEW_WIDTH,
            min_media_width: DEFAULT_MIN_MEDIA_WIDTH,
            min_pane_height: DEFAULT_MIN_PANE_HEIGHT,
            search_collapse_width: 460.0,
            column_ancestor_collapse_width: 560.0,
        }
    }
}

/// Non-destructive narrow degradation flags applied during layout computation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaneDegradation {
    pub collapsed_search_and_secondary_tools: bool,
    pub collapsed_secondary_list_columns: bool,
    pub collapsed_distant_ancestor_columns: bool,
    pub stacked_hidden: bool,
}

/// Temporary stacked fallback for a split subtree that cannot satisfy minimum child sizes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StackedSubtree {
    pub split_id: SplitId,
    pub pane_ids: Vec<PaneId>,
    pub active_pane_id: PaneId,
}

/// Computed layout geometry for a single leaf pane.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComputedPaneLayout {
    pub pane_id: PaneId,
    pub frame: Rect,
    /// Inner content rect below the single-row toolbar for View panes, or full frame for Media panes.
    pub content_frame: Rect,
    pub degradation: PaneDegradation,
}

/// Computed divider line geometry for an unstacked split.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComputedDivider {
    pub split_id: SplitId,
    pub axis: SplitAxis,
    pub frame: Rect,
}

/// Aggregate degradation report across the computed layout tree.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DegradationState {
    pub any_search_collapsed: bool,
    pub any_list_columns_collapsed: bool,
    pub any_ancestor_columns_collapsed: bool,
    pub stacked_subtrees: Vec<StackedSubtree>,
}

/// Output of the deterministic workspace layout solver.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComputedLayout {
    pub content_bounds: Rect,
    pub panes: BTreeMap<PaneId, ComputedPaneLayout>,
    pub dividers: Vec<ComputedDivider>,
    pub degradation: DegradationState,
}

impl ComputedLayout {
    /// Estimate the number of complete visible rows in a single-day List view pane (B02: >= 14 at 1024x600).
    pub fn visible_list_rows(&self, pane_id: &str, chrome: LayoutChrome) -> usize {
        let Some(pane) = self.panes.get(pane_id) else {
            return 0;
        };
        if chrome.list_row_height <= 0.0 {
            return 0;
        }
        let usable = (pane.content_frame.height - chrome.section_header_height).max(0.0);
        (usable / chrome.list_row_height).floor() as usize
    }
}

#[derive(Clone, Copy, Debug)]
struct MinSize {
    width: f64,
    height: f64,
}

fn subtree_min_size(node: &PaneNode, chrome: LayoutChrome) -> MinSize {
    match node {
        PaneNode::Leaf(pane) => {
            let w = match pane.kind {
                PaneKind::View(_) => chrome.min_view_width,
                PaneKind::Media(_) => chrome.min_media_width,
            };
            MinSize {
                width: w + chrome.pane_border * 2.0,
                height: chrome.min_pane_height + chrome.pane_border * 2.0,
            }
        }
        PaneNode::Split {
            axis,
            first,
            second,
            ..
        } => {
            let a = subtree_min_size(first, chrome);
            let b = subtree_min_size(second, chrome);
            match axis {
                SplitAxis::Horizontal => MinSize {
                    width: a.width + b.width + chrome.divider_thickness,
                    height: a.height.max(b.height),
                },
                SplitAxis::Vertical => MinSize {
                    width: a.width.max(b.width),
                    height: a.height + b.height + chrome.divider_thickness,
                },
            }
        }
    }
}

fn evaluate_pane_degradation(pane: &Pane, frame: Rect, chrome: LayoutChrome) -> PaneDegradation {
    let mut deg = PaneDegradation::default();
    if let PaneKind::View(view) = &pane.kind {
        if frame.width < chrome.search_collapse_width {
            deg.collapsed_search_and_secondary_tools = true;
        }
        let min_cols = f64::from(view.list_columns_min_width.unwrap_or(520));
        if frame.width < min_cols {
            deg.collapsed_secondary_list_columns = true;
        }
        if view.column_depth > 2 && frame.width < chrome.column_ancestor_collapse_width {
            deg.collapsed_distant_ancestor_columns = true;
        }
    }
    deg
}

fn insert_leaf_layout(
    pane: &Pane,
    frame: Rect,
    chrome: LayoutChrome,
    stacked_hidden: bool,
    out: &mut ComputedLayout,
) {
    let mut deg = evaluate_pane_degradation(pane, frame, chrome);
    deg.stacked_hidden = stacked_hidden;
    if deg.collapsed_search_and_secondary_tools {
        out.degradation.any_search_collapsed = true;
    }
    if deg.collapsed_secondary_list_columns {
        out.degradation.any_list_columns_collapsed = true;
    }
    if deg.collapsed_distant_ancestor_columns {
        out.degradation.any_ancestor_columns_collapsed = true;
    }

    // View panes have a single-row toolbar stopping at their own divider;
    // Media panes begin flush at their top edge with floating controls (§02).
    let content_frame = match pane.kind {
        PaneKind::View(_) => Rect {
            x: frame.x + chrome.pane_border,
            y: frame.y + chrome.pane_border + chrome.toolbar_height,
            width: (frame.width - chrome.pane_border * 2.0).max(0.0),
            height: (frame.height - chrome.pane_border * 2.0 - chrome.toolbar_height).max(0.0),
        },
        PaneKind::Media(_) => Rect {
            x: frame.x + chrome.pane_border,
            y: frame.y + chrome.pane_border,
            width: (frame.width - chrome.pane_border * 2.0).max(0.0),
            height: (frame.height - chrome.pane_border * 2.0).max(0.0),
        },
    };
    out.panes.insert(
        pane.pane_id.clone(),
        ComputedPaneLayout {
            pane_id: pane.pane_id.clone(),
            frame,
            content_frame,
            degradation: deg,
        },
    );
}

fn allocate_node(
    node: &PaneNode,
    frame: Rect,
    chrome: LayoutChrome,
    stacked_selections: &BTreeMap<SplitId, PaneId>,
    out: &mut ComputedLayout,
) {
    match node {
        PaneNode::Leaf(pane) => insert_leaf_layout(pane, frame, chrome, false, out),
        PaneNode::Split {
            id,
            axis,
            ratio,
            first,
            second,
        } => {
            let min_first = subtree_min_size(first, chrome);
            let min_second = subtree_min_size(second, chrome);
            let safe_ratio = if ratio.is_finite() {
                ratio.clamp(0.05, 0.95)
            } else {
                DEFAULT_EQUAL_RATIO
            };

            match axis {
                SplitAxis::Horizontal => {
                    let net_w = (frame.width - chrome.divider_thickness).max(0.0);
                    let required = min_first.width + min_second.width;
                    if net_w + 1e-6 >= required {
                        let first_w = (net_w * safe_ratio).clamp(
                            min_first.width,
                            (net_w - min_second.width).max(min_first.width),
                        );
                        let second_w = (net_w - first_w).max(0.0);
                        let first_rect = Rect::new(frame.x, frame.y, first_w, frame.height);
                        let div_rect = Rect::new(
                            frame.x + first_w,
                            frame.y,
                            chrome.divider_thickness,
                            frame.height,
                        );
                        let second_rect = Rect::new(
                            frame.x + first_w + chrome.divider_thickness,
                            frame.y,
                            second_w,
                            frame.height,
                        );
                        out.dividers.push(ComputedDivider {
                            split_id: id.clone(),
                            axis: *axis,
                            frame: div_rect,
                        });
                        allocate_node(first, first_rect, chrome, stacked_selections, out);
                        allocate_node(second, second_rect, chrome, stacked_selections, out);
                    } else {
                        degrade_to_stack(id, node, frame, chrome, stacked_selections, out);
                    }
                }
                SplitAxis::Vertical => {
                    let net_h = (frame.height - chrome.divider_thickness).max(0.0);
                    let required = min_first.height + min_second.height;
                    if net_h + 1e-6 >= required {
                        let first_h = (net_h * safe_ratio).clamp(
                            min_first.height,
                            (net_h - min_second.height).max(min_first.height),
                        );
                        let second_h = (net_h - first_h).max(0.0);
                        let first_rect = Rect::new(frame.x, frame.y, frame.width, first_h);
                        let div_rect = Rect::new(
                            frame.x,
                            frame.y + first_h,
                            frame.width,
                            chrome.divider_thickness,
                        );
                        let second_rect = Rect::new(
                            frame.x,
                            frame.y + first_h + chrome.divider_thickness,
                            frame.width,
                            second_h,
                        );
                        out.dividers.push(ComputedDivider {
                            split_id: id.clone(),
                            axis: *axis,
                            frame: div_rect,
                        });
                        allocate_node(first, first_rect, chrome, stacked_selections, out);
                        allocate_node(second, second_rect, chrome, stacked_selections, out);
                    } else {
                        degrade_to_stack(id, node, frame, chrome, stacked_selections, out);
                    }
                }
            }
        }
    }
}

fn degrade_to_stack(
    split_id: &SplitId,
    node: &PaneNode,
    frame: Rect,
    chrome: LayoutChrome,
    stacked_selections: &BTreeMap<SplitId, PaneId>,
    out: &mut ComputedLayout,
) {
    let mut pane_ids = Vec::new();
    node.collect_pane_ids(&mut pane_ids);
    let active_pane_id = stacked_selections
        .get(split_id)
        .filter(|chosen| pane_ids.contains(*chosen))
        .cloned()
        .or_else(|| pane_ids.first().cloned())
        .unwrap_or_default();

    out.degradation.stacked_subtrees.push(StackedSubtree {
        split_id: split_id.clone(),
        pane_ids,
        active_pane_id: active_pane_id.clone(),
    });

    node.for_each_pane(&mut |pane| {
        let hidden = pane.pane_id != active_pane_id;
        insert_leaf_layout(pane, frame, chrome, hidden, out);
    });
}

/// Compute exact pane frames, divider rects, and non-destructive narrow degradation
/// for `tree` inside `bounds` (subtracting sidebar and outer padding from `chrome`).
///
/// For a horizontal View + Media split with net width `W >= 660.0`:
/// `view_width = (W * ratio).clamp(300.0, W - 360.0)`
/// yielding `350.0 / 650.0` at `W = 1000.0` and `300.0 / 540.0` at `W = 840.0`.
pub fn compute_layout(tree: &PaneNode, bounds: Rect, chrome: LayoutChrome) -> ComputedLayout {
    compute_layout_with_stacks(tree, bounds, chrome, &BTreeMap::new(), None)
}

/// Compute exact layout honoring any maximized pane override or active stacked-subtree switcher.
pub fn compute_layout_with_stacks(
    tree: &PaneNode,
    bounds: Rect,
    chrome: LayoutChrome,
    stacked_selections: &BTreeMap<SplitId, PaneId>,
    maximized_pane_id: Option<&str>,
) -> ComputedLayout {
    let content_x = bounds.x + chrome.sidebar_width + chrome.outer_padding;
    let content_y = bounds.y + chrome.outer_padding;
    let content_w = (bounds.width - chrome.sidebar_width - chrome.outer_padding * 2.0).max(0.0);
    let content_h = (bounds.height - chrome.outer_padding * 2.0).max(0.0);
    let content_bounds = Rect::new(content_x, content_y, content_w, content_h);

    let mut out = ComputedLayout {
        content_bounds,
        panes: BTreeMap::new(),
        dividers: Vec::new(),
        degradation: DegradationState::default(),
    };

    if let Some(max_id) = maximized_pane_id
        && let Some(max_pane) = tree.find_pane(max_id)
    {
        insert_leaf_layout(max_pane, content_bounds, chrome, false, &mut out);
        tree.for_each_pane(&mut |pane| {
            if pane.pane_id != max_id {
                insert_leaf_layout(pane, content_bounds, chrome, true, &mut out);
            }
        });
        return out;
    }

    allocate_node(tree, content_bounds, chrome, stacked_selections, &mut out);
    out
}

/// Semantic tab origin distinguishing independent views from spawned split groups.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TabKind {
    Independent {
        view_id: String,
    },
    Split {
        source_tab_id: TabId,
        source_view_id: String,
    },
}

/// One workspace tab entry in the sidebar.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceTab {
    pub tab_id: TabId,
    pub title: String,
    pub pin_state: SidebarPinState,
    pub kind: TabKind,
    pub root: PaneNode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximized_pane_id: Option<PaneId>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub stacked_selections: BTreeMap<SplitId, PaneId>,
    #[serde(skip)]
    committed_ratio: Option<(SplitId, f64)>,
}

impl WorkspaceTab {
    fn discard_preview(&mut self) {
        if let Some((split_id, ratio)) = self.committed_ratio.take()
            && let Some(current) = self.root.split_ratio_mut(&split_id)
        {
            *current = ratio;
        }
    }

    pub fn is_split_tab(&self) -> bool {
        matches!(self.kind, TabKind::Split { .. }) || self.root.is_split()
    }
}

/// Serializable snapshot of the workspace suitable for both UI rendering and local persistence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceSnapshot {
    pub workspace_id: String,
    pub active_tab_id: TabId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_fixed_entry: Option<FixedBottomEntryKind>,
    pub focused_pane_id: Option<PaneId>,
    pub active_audio_pane_id: Option<PaneId>,
    pub icon_only_tabs: Vec<TabId>,
    pub normal_tabs: Vec<TabId>,
    pub unpinned_tabs: Vec<TabId>,
    pub fixed_bottom: Vec<FixedBottomEntry>,
    #[serde(serialize_with = "serialize_committed_tabs")]
    pub tabs: BTreeMap<TabId, WorkspaceTab>,
    /// Per-pane persisted zoom factors (`0.1..=16.0`) debounced via R4 `DebounceSlot`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pane_zooms: BTreeMap<PaneId, f64>,
    /// Monotonic persisted sequence watermark preventing post-restart tab/pane/split ID collisions (B01/B05/B07).
    #[serde(
        default,
        with = "crate::u64_decimal_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub next_seq: Option<u64>,
    pub closed: bool,
}

// FFI reads the live view directly for layout, but also serializes it for persist_json.
// Only the in-memory layout may see a drag preview.
fn serialize_committed_tabs<S: serde::Serializer>(
    tabs: &BTreeMap<TabId, WorkspaceTab>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(tabs.iter().map(|(id, tab)| {
        let mut saved = std::borrow::Cow::Borrowed(tab);
        if tab.committed_ratio.is_some() {
            saved.to_mut().discard_preview();
        }
        (id, saved)
    }))
}

fn parse_trailing_numeric_suffix(id: &str) -> u64 {
    id.rsplit_once('-')
        .and_then(|(_, suffix)| suffix.parse::<u64>().ok())
        .unwrap_or(0)
}

fn max_numeric_id_suffix_in_tabs(tabs: &BTreeMap<TabId, WorkspaceTab>) -> u64 {
    let mut max_id = 0u64;
    for (tab_id, tab) in tabs {
        max_id = max_id
            .max(parse_trailing_numeric_suffix(tab_id))
            .max(parse_trailing_numeric_suffix(&tab.tab_id))
            .max(tab.root.max_numeric_id_suffix());
    }
    max_id
}

impl WorkspaceSnapshot {
    /// Prepare a persisted snapshot for process restart recovery (B02, B05):
    /// retains tabs, pin states, pane trees, user split ratios, media bindings,
    /// and saved playback positions, while forcing EVERY media pane to stay paused!
    pub fn for_restart_recovery(&self) -> Self {
        let mut recovered = self.clone();
        recovered.closed = false;
        recovered.active_audio_pane_id = None;
        for tab in recovered.tabs.values_mut() {
            tab.discard_preview();
            tab.root.for_each_pane_mut(&mut |pane| {
                if let Some(media) = pane.as_media_mut() {
                    media.awaiting_stage_open = false;
                    media.stage_generation = 0;
                    media.is_playing = false;
                    media.was_playing_before_leave = false;
                }
            });
        }
        recovered
    }
}

/// Intents accepted by `WorkspaceSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceIntent {
    /// Select a sidebar tab (pausing playing media in leaving tab; restoring only
    /// `was_playing_before_leave == true` in entering tab).
    SelectTab { tab_id: TabId },
    /// Open one of the fixed bottom management pages (`Routes` or `Jobs`).
    SelectFixedBottom { entry: FixedBottomEntryKind },
    /// Update badge counts on the fixed bottom `Jobs` entry.
    UpdateJobsBadge { badge: JobsBadge },
    /// Add a newly created or Save-As view as an `Unpinned` independent tab and optionally select it.
    AddViewTab {
        tab_id: TabId,
        view_id: String,
        title: String,
        layout: Option<ViewLayout>,
        select: bool,
    },
    /// Move a tab across 3-state pin sections (`IconOnly | Normal | Unpinned`) or reorder within a section.
    /// Preserves pane tree, session IDs, selection, playback progress, and `player_pinned`.
    SetTabPinState {
        tab_id: TabId,
        pin_state: SidebarPinState,
        target_index: Option<usize>,
    },
    /// Reorder a tab inside its current pin section.
    ReorderTabInSection { tab_id: TabId, target_index: usize },
    /// Single-click in a view pane: updates ONLY that pane's local inspector selection.
    /// Never changes sidebar, active path, playing media, or `active_audio_pane_id`.
    SingleClickRow {
        tab_id: TabId,
        pane_id: PaneId,
        selection: PaneInspectorSelection,
    },
    /// Update a view pane's current browsing context (query/mode/column path/selection/anchor).
    UpdateViewContext {
        tab_id: TabId,
        pane_id: PaneId,
        context: ViewPaneContext,
    },
    /// Double-click media from any view pane (B01, B07):
    /// - Independent tab -> spawns ONE `Unpinned` split tab cloning view context into a new session.
    /// - Split tab -> reuses unpinned player, or spawns a new `Unpinned` split tab if pinned.
    DoubleClickMedia {
        tab_id: TabId,
        pane_id: PaneId,
        media: MediaPaneBinding,
    },
    /// View resolution retains the complete, transient target until the player is chosen.
    OpenResolvedMedia {
        tab_id: TabId,
        pane_id: PaneId,
        target: Box<MediaOpenTarget>,
    },
    /// Coordinator-routed media open (`TroveUiCoordinator::open_media_from_view`): spawns or
    /// reuses the target media pane WITHOUT emitting a duplicate host `OpenMediaInPane` work
    /// item or a duplicate `MediaOpenRequested` bridge fact, so the coordinator opens the
    /// backing `MediaStageSession` strictly once.
    OpenCoordinatorMedia {
        tab_id: TabId,
        pane_id: PaneId,
        media: MediaPaneBinding,
    },
    /// Toggle a media pane's independent `player_pinned` flag (orthogonal to tab `SidebarPinState`).
    SetPlayerPinned {
        tab_id: TabId,
        pane_id: PaneId,
        pinned: bool,
    },
    /// Record latest media playback progress and state reported by a `MediaStageSession`.
    UpdateMediaPlayback {
        tab_id: TabId,
        pane_id: PaneId,
        position_ms: u64,
        is_playing: bool,
    },
    /// Update media kind inside a media pane; switching to Image/non-audio immediately stops audio!
    UpdateMediaKind {
        tab_id: TabId,
        pane_id: PaneId,
        media_kind: MediaItemKind,
    },
    /// Synchronize full media stage state (binding, `media_kind`, position, playback, and optional
    /// audio activation) whenever `MediaStageSession` steps between items (e.g. `Image <-> Video`)
    /// or pauses/resumes, updating audio ownership and persisting video binding + pause position (B04/B05).
    UpdateMediaStageState {
        tab_id: TabId,
        pane_id: PaneId,
        #[serde(with = "crate::u64_decimal_serde")]
        media_generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binding: Option<MediaPaneBinding>,
        media_kind: MediaItemKind,
        position_ms: u64,
        is_playing: bool,
        #[serde(default)]
        activate_audio: bool,
        /// True when `position_ms` reflects an explicit user seek (including to `0`),
        /// clearing any pending restart-restore zero-position guard (B05).
        #[serde(default)]
        position_is_explicit: bool,
        /// True while the stage is still awaiting player confirmation of a restored pause
        /// position, keeping workspace zero-position protection armed across snapshots (B05).
        #[serde(default)]
        restore_pending: bool,
    },
    /// Focus a pane. Focusing a list/view pane NEVER transfers `active_audio_pane_id`.
    FocusPane { tab_id: TabId, pane_id: PaneId },
    /// User interacted with a media pane to own audio (B04):
    /// strictly emits `MuteAudioPane(old)` BEFORE `ApplyAudioState(new)` and respects `user_muted`.
    ActivateAudioPane { tab_id: TabId, pane_id: PaneId },
    /// Set volume for a specific media pane.
    SetMediaVolume {
        tab_id: TabId,
        pane_id: PaneId,
        volume: f32,
    },
    /// Toggle manual mute on a specific media pane (manual mute always wins over focus).
    SetMediaUserMuted {
        tab_id: TabId,
        pane_id: PaneId,
        muted: bool,
    },
    /// Drag a pane to the center of another pane/tab to merge them into one group, keeping stable `pane_id`s.
    MergePaneToCenter {
        source_tab_id: TabId,
        source_pane_id: PaneId,
        target_tab_id: TabId,
        target_pane_id: PaneId,
    },
    /// Drag a pane to one of the 4 edges of a target pane, keeping stable `pane_id`s.
    SplitPaneAtEdge {
        source_tab_id: TabId,
        source_pane_id: PaneId,
        target_tab_id: TabId,
        target_pane_id: PaneId,
        edge: DropEdge,
    },
    /// Resize a split divider. Persists workspace ONLY when `commit == true` (divider release).
    ResizeSplit {
        tab_id: TabId,
        split_id: SplitId,
        ratio: f64,
        commit: bool,
    },
    /// Preview a split divider resize immediately and debounce durable persistence via R4 `DebounceSlot`.
    ResizeSplitDebounced {
        tab_id: TabId,
        split_id: SplitId,
        ratio: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delay_ms: Option<u64>,
    },
    /// Update a pane's zoom factor immediately and debounce durable persistence via R4 `DebounceSlot`.
    SetPaneZoomDebounced {
        pane_id: PaneId,
        zoom: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delay_ms: Option<u64>,
    },
    /// Immediately flush any pending debounced divider/zoom commits into `PersistWorkspace`.
    FlushDebouncedCommits,
    /// Equalize all splits in a tab to 50/50 while keeping stable `pane_id`s.
    EqualizeSplits { tab_id: TabId },
    /// Maximize one pane without altering the underlying `PaneNode` tree or `pane_id`s.
    MaximizePane { tab_id: TabId, pane_id: PaneId },
    /// Restore from maximized pane back to the exact saved `PaneNode` tree.
    RestoreMaximizedPane { tab_id: TabId },
    /// Switch visible pane inside a narrow-degraded stacked subtree without altering persisted ratios.
    SelectStackedPane {
        tab_id: TabId,
        split_id: SplitId,
        pane_id: PaneId,
    },
    /// Close a tab (`×`), draining its resources and applying B06 focus rules.
    CloseTab { tab_id: TabId },
    /// Graceful window exit / Cmd+Q: persist workspace and drain all child sessions.
    CloseWorkspace,
}

/// Asynchronous / host-directed work emitted by `WorkspaceSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceWork {
    /// Persist workspace snapshot (emitted on committed layout/tab/pin changes and exit).
    PersistWorkspace { snapshot: Box<WorkspaceSnapshot> },
    /// Clone view session state into a brand-new independent session for a spawned split tab.
    CloneViewSession {
        from_session_id: ViewSessionId,
        to_session_id: ViewSessionId,
        context: ViewPaneContext,
    },
    /// Open or reuse media in a specific stable `pane_id`.
    OpenMediaInPane {
        tab_id: TabId,
        pane_id: PaneId,
        media: MediaPaneBinding,
    },
    /// Pause a playing media pane when leaving its tab.
    PauseMediaPane { pane_id: PaneId },
    /// Resume a media pane that was playing before leaving its tab.
    ResumeMediaPane { pane_id: PaneId, position_ms: u64 },
    /// Mute the previously active audio pane (ALWAYS emitted BEFORE unmuting the next pane!).
    MuteAudioPane { pane_id: PaneId },
    /// Apply volume & effective mute state to a media pane (`effective_muted` respects `user_muted`).
    ApplyAudioState {
        pane_id: PaneId,
        volume: f32,
        effective_muted: bool,
    },
    /// Immediately stop audio track when a media pane switches to an Image or closes.
    StopAudioTrack { pane_id: PaneId },
    /// Drain all view sessions, media stages, and readers owned by a closed tab.
    DrainTabResources {
        tab_id: TabId,
        pane_ids: Vec<PaneId>,
        view_session_ids: Vec<ViewSessionId>,
        media_pane_ids: Vec<PaneId>,
    },
    /// Drain all workspace child sessions before releasing the shared connection.
    DrainAllSessions {
        pane_ids: Vec<PaneId>,
        view_session_ids: Vec<ViewSessionId>,
        media_pane_ids: Vec<PaneId>,
    },
    /// Logical-clock debounce timer emitted by R4 `DebounceSlot` for divider/zoom commit.
    DebounceTimer {
        slot: WorkspaceDebounceSlot,
        deadline: UiDebounceDeadline,
    },
}

/// Replies returned to `WorkspaceSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceReply {
    DirectiveCompleted {
        #[serde(rename = "directive_kind")]
        kind: DirectiveKind,
        target: String,
        error: Option<UiError>,
    },
    Persisted,
    PersistFailed {
        error: String,
    },
    TabDrained {
        tab_id: TabId,
    },
    AllSessionsDrained,
    /// Logical-clock debounce timer fired for `slot` (R4).
    DebounceTimerFired {
        slot: WorkspaceDebounceSlot,
    },
}

/// Facts emitted by `WorkspaceSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceFact {
    TabSelected {
        tab_id: TabId,
    },
    DirectiveFailed {
        #[serde(rename = "directive_kind")]
        kind: DirectiveKind,
        target: String,
        error: UiError,
    },
    SplitTabSpawned {
        tab_id: TabId,
        source_tab_id: TabId,
        view_pane_id: PaneId,
        media_pane_id: PaneId,
        reused_existing_player: bool,
    },
    MediaOpenRequested {
        media_pane_id: PaneId,
        target: Box<MediaOpenTarget>,
    },
    PlayerReused {
        tab_id: TabId,
        media_pane_id: PaneId,
    },
    TabClosed {
        closed_tab_id: TabId,
        next_active_tab_id: TabId,
        reopened_source_view: bool,
    },
    AudioOwnerChanged {
        previous_pane_id: Option<PaneId>,
        active_pane_id: Option<PaneId>,
    },
    PaneTreeReorganized {
        tab_id: TabId,
        preserved_pane_ids: Vec<PaneId>,
    },
    WorkspacePersisted,
    WorkspacePersistFailed {
        error: String,
    },
    WorkspaceClosed,
}

/// Allowlisted metric categories for `WorkspaceSession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceMetric {
    TabSelected,
    SplitTabCreated,
    TabClosed,
    AudioSwitched,
    LayoutCommitted,
}

/// Portable `rust-state` feature owning workspace tabs, sidebar 3-state pinning,
/// pane trees, recovery state, and dual-playback audio ownership.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceSession {
    workspace_id: String,
    active_tab_id: TabId,
    active_fixed_entry: Option<FixedBottomEntryKind>,
    focused_pane_id: Option<PaneId>,
    active_audio_pane_id: Option<PaneId>,
    icon_only_tabs: Vec<TabId>,
    normal_tabs: Vec<TabId>,
    unpinned_tabs: Vec<TabId>,
    jobs_badge: JobsBadge,
    tabs: BTreeMap<TabId, WorkspaceTab>,
    pane_zooms: BTreeMap<PaneId, f64>,
    split_preview: Option<(TabId, SplitId, f64)>,
    divider_debounce: rust_state::DebounceSlot<(TabId, SplitId, f64)>,
    zoom_debounce: rust_state::DebounceSlot<(PaneId, f64)>,
    /// Restored non-zero pause positions awaiting seek settle (`pane_id -> (file_id, position_ms)`),
    /// guarding against transient `0` writes during delayed/failed media open on restart (B05).
    restored_pending_positions: BTreeMap<PaneId, (String, u64)>,
    next_seq: u64,
    children: WorkspaceChildren,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_persist_task: Option<rust_state::TaskId>,
    closed: bool,
}

/// Only work that can start playback or install a child belongs to a scope.
/// Pause, mute, stop and resource drains must survive removal of their owner.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceChildren {
    resumes: rust_state::Scope<TabId>,
    audible: rust_state::Scope<PaneId>,
    openings: BTreeMap<String, rust_state::Scope<String>>,
}

impl WorkspaceChildren {
    fn leave(&mut self, cx: &mut Context<WorkspaceWork, WorkspaceFact>) {
        self.resumes.transition(None, cx);
        self.audible.transition(None, cx);
    }

    fn open(
        &mut self,
        target: &str,
        identity: &str,
        work: WorkspaceWork,
        cx: &mut Context<WorkspaceWork, WorkspaceFact>,
    ) {
        let scope = self.openings.entry(target.to_owned()).or_default();
        scope.transition(Some(identity.to_owned()), cx);
        scope.track(cx.run(work));
    }

    fn remove(&mut self, target: &str, cx: &mut Context<WorkspaceWork, WorkspaceFact>) {
        if let Some(mut scope) = self.openings.remove(target) {
            scope.transition(None, cx);
        }
        if self.audible.key().is_some_and(|id| id == target) {
            self.audible.transition(None, cx);
        }
    }

    fn apply_audio(
        &mut self,
        pane_id: &str,
        volume: f32,
        effective_muted: bool,
        cx: &mut Context<WorkspaceWork, WorkspaceFact>,
    ) {
        if self.audible.key().is_some_and(|id| id == pane_id) {
            self.audible.transition(None, cx);
        }
        let id = cx.run(WorkspaceWork::ApplyAudioState {
            pane_id: pane_id.to_owned(),
            volume,
            effective_muted,
        });
        if !effective_muted {
            self.audible.transition(Some(pane_id.to_owned()), cx);
            self.audible.track(id);
        }
    }
}

impl Default for WorkspaceSession {
    fn default() -> Self {
        Self::new("default")
    }
}

impl WorkspaceSession {
    /// A tab change may pause every player on the old tab and restore every
    /// player on the next one. A new split can also clone a view, open a player,
    /// stop or mute an old track and apply the new audio settings.
    pub fn host_slots(&self, intent: &WorkspaceIntent) -> usize {
        match intent {
            WorkspaceIntent::SelectTab { tab_id } => {
                let count = |id: &TabId| self.tabs.get(id).map_or(0, |tab| tab.root.pane_count());
                count(&self.active_tab_id)
                    .saturating_add(count(tab_id))
                    .saturating_add(2)
            }
            WorkspaceIntent::SelectFixedBottom { .. }
            | WorkspaceIntent::DoubleClickMedia { .. }
            | WorkspaceIntent::OpenResolvedMedia { .. }
            | WorkspaceIntent::OpenCoordinatorMedia { .. }
            | WorkspaceIntent::AddViewTab { .. } => self
                .tabs
                .get(&self.active_tab_id)
                .map_or(0, |tab| tab.root.pane_count())
                .saturating_add(4),
            WorkspaceIntent::CloseTab { .. } => self
                .tabs
                .values()
                .map(|tab| tab.root.pane_count())
                .max()
                .unwrap_or_default()
                .saturating_add(3),
            WorkspaceIntent::CloseWorkspace => 2,
            WorkspaceIntent::UpdateJobsBadge { .. }
            | WorkspaceIntent::SingleClickRow { .. }
            | WorkspaceIntent::UpdateViewContext { .. }
            | WorkspaceIntent::UpdateMediaPlayback { .. } => 0,
            _ => 4,
        }
    }

    /// Construct a fresh workspace with the exact §02 & A01 default sidebar layout.
    pub fn new(workspace_id: impl Into<String>) -> Self {
        let workspace_id = workspace_id.into();
        let mut session = Self {
            workspace_id,
            active_tab_id: TAB_RECENT_IMPORTS.into(),
            active_fixed_entry: None,
            focused_pane_id: None,
            active_audio_pane_id: None,
            icon_only_tabs: Vec::new(),
            normal_tabs: Vec::new(),
            unpinned_tabs: Vec::new(),
            jobs_badge: JobsBadge::default(),
            tabs: BTreeMap::new(),
            pane_zooms: BTreeMap::new(),
            split_preview: None,
            divider_debounce: rust_state::DebounceSlot::new(DEFAULT_DIVIDER_DEBOUNCE_MS),
            zoom_debounce: rust_state::DebounceSlot::new(DEFAULT_ZOOM_DEBOUNCE_MS),
            restored_pending_positions: BTreeMap::new(),
            next_seq: 1,
            children: WorkspaceChildren::default(),
            active_persist_task: None,
            closed: false,
        };

        let defaults: &[(&str, &str, SidebarPinState, ViewLayout)] = &[
            (
                TAB_SUBSCRIPTIONS,
                "Subscriptions",
                SidebarPinState::IconOnly,
                ViewLayout::List,
            ),
            (
                TAB_RECENT_IMPORTS,
                "Recent Imports",
                SidebarPinState::IconOnly,
                ViewLayout::List,
            ),
            (
                TAB_RATED,
                "Rated",
                SidebarPinState::IconOnly,
                ViewLayout::List,
            ),
            (
                TAB_NATIVE,
                "native",
                SidebarPinState::Normal,
                ViewLayout::Column,
            ),
            (
                TAB_IMPORTED_FILE,
                "imported-file",
                SidebarPinState::Normal,
                ViewLayout::Column,
            ),
            (
                TAB_STASH,
                "stash",
                SidebarPinState::Normal,
                ViewLayout::Column,
            ),
            (
                TAB_SIMILAR,
                "similar",
                SidebarPinState::Normal,
                ViewLayout::List,
            ),
        ];

        for &(id, title, pin_state, layout) in defaults {
            let pane_id = session
                .try_alloc_id("pane")
                .expect("fresh workspace pane id");
            let session_id = session
                .try_alloc_id("vs")
                .expect("fresh workspace session id");
            let pane = Pane {
                pane_id: pane_id.clone(),
                kind: PaneKind::View(ViewPaneState {
                    session_id,
                    context: ViewPaneContext {
                        view_id: id.into(),
                        layout: Some(layout),
                        ..ViewPaneContext::default()
                    },
                    inspector: None,
                    search_input_expanded: false,
                    list_columns_min_width: None,
                    column_depth: 0,
                }),
            };
            let tab = WorkspaceTab {
                tab_id: id.into(),
                title: title.into(),
                pin_state,
                kind: TabKind::Independent { view_id: id.into() },
                root: PaneNode::Leaf(pane),
                maximized_pane_id: None,
                stacked_selections: BTreeMap::new(),
                committed_ratio: None,
            };
            if id == TAB_RECENT_IMPORTS {
                session.focused_pane_id = Some(pane_id);
            }
            session
                .try_insert_tab_record(tab, None)
                .expect("fresh workspace tab id");
        }

        session
    }

    /// Restore a workspace from a persisted `WorkspaceSnapshot`, enforcing that every
    /// restored media pane starts paused (`is_playing = false`, `was_playing_before_leave = false`).
    pub fn from_persisted_snapshot(snapshot: WorkspaceSnapshot) -> Self {
        let recovered = snapshot.for_restart_recovery();
        let jobs_badge = recovered
            .fixed_bottom
            .iter()
            .find_map(|entry| entry.jobs_badge)
            .unwrap_or_default();
        let max_existing = max_numeric_id_suffix_in_tabs(&recovered.tabs);
        let computed_min = max_existing.saturating_add(1).max(100);
        let next_seq = recovered.next_seq.unwrap_or(0).max(computed_min);
        let mut restored_pending_positions = BTreeMap::new();
        for tab in recovered.tabs.values() {
            tab.root.for_each_pane(&mut |pane| {
                if let Some(media) = pane.as_media()
                    && media.position_ms > 0
                    && let Some(binding) = &media.binding
                {
                    restored_pending_positions.insert(
                        pane.pane_id.clone(),
                        (binding.file_id.clone(), media.position_ms),
                    );
                }
            });
        }
        Self {
            workspace_id: recovered.workspace_id,
            active_tab_id: recovered.active_tab_id,
            active_fixed_entry: recovered.active_fixed_entry,
            focused_pane_id: recovered.focused_pane_id,
            active_audio_pane_id: None,
            icon_only_tabs: recovered.icon_only_tabs,
            normal_tabs: recovered.normal_tabs,
            unpinned_tabs: recovered.unpinned_tabs,
            jobs_badge,
            tabs: recovered.tabs,
            pane_zooms: recovered.pane_zooms,
            split_preview: None,
            divider_debounce: rust_state::DebounceSlot::new(DEFAULT_DIVIDER_DEBOUNCE_MS),
            zoom_debounce: rust_state::DebounceSlot::new(DEFAULT_ZOOM_DEBOUNCE_MS),
            restored_pending_positions,
            next_seq,
            children: WorkspaceChildren::default(),
            active_persist_task: None,
            closed: false,
        }
    }

    pub fn active_tab(&self) -> Option<&WorkspaceTab> {
        self.tabs.get(&self.active_tab_id)
    }

    pub fn tab(&self, tab_id: &str) -> Option<&WorkspaceTab> {
        self.tabs.get(tab_id)
    }

    /// Parse the primary view reference of `tab_id` into an explicit typed `ViewReference`.
    pub fn view_reference_for_tab(&self, tab_id: &str) -> Option<Result<ViewReference, UiError>> {
        let tab = self.tabs.get(tab_id)?;
        let raw_view_id = match &tab.kind {
            TabKind::Independent { view_id } => view_id.as_str(),
            TabKind::Split { source_view_id, .. } => source_view_id.as_str(),
        };
        Some(ViewReference::parse(raw_view_id))
    }

    pub fn active_audio_pane_id(&self) -> Option<&str> {
        self.active_audio_pane_id.as_deref()
    }

    /// Discard any active transient split-divider drag preview without altering committed ratios.
    pub fn discard_preview(&mut self) {
        self.split_preview = None;
        for tab in self.tabs.values_mut() {
            tab.discard_preview();
        }
    }

    /// Compute layout for the currently active tab inside `bounds`.
    pub fn compute_active_layout(
        &self,
        bounds: Rect,
        chrome: LayoutChrome,
    ) -> Option<ComputedLayout> {
        let mut tab = std::borrow::Cow::Borrowed(self.active_tab()?);
        if self.split_preview.is_some() {
            self.apply_split_preview(tab.to_mut());
        }
        Some(compute_layout_with_stacks(
            &tab.root,
            bounds,
            chrome,
            &tab.stacked_selections,
            tab.maximized_pane_id.as_deref(),
        ))
    }

    fn id_in_use(&self, candidate: &str) -> bool {
        if self.tabs.contains_key(candidate) {
            return true;
        }
        self.tabs
            .values()
            .any(|tab| tab.tab_id == candidate || tab.root.contains_id(candidate))
    }

    fn try_alloc_id(&mut self, prefix: &str) -> Option<String> {
        loop {
            let n = self.next_seq;
            if n >= u64::MAX / 2 {
                return None;
            }
            let next = n.checked_add(1)?;
            if next >= u64::MAX / 2 {
                return None;
            }
            self.next_seq = next;
            let candidate = format!("{prefix}-{n}");
            if !self.id_in_use(&candidate) {
                return Some(candidate);
            }
        }
    }

    fn split_exists(&self, tab_id: &str, split_id: &str) -> bool {
        self.tabs
            .get(tab_id)
            .is_some_and(|tab| tab.root.split_ratio_exists(split_id))
    }

    fn reconcile_split_preview(&mut self, cx: &mut Context<WorkspaceWork, WorkspaceFact>) {
        if let Some((tab_id, split_id, _)) = &self.split_preview
            && (tab_id != &self.active_tab_id || !self.split_exists(tab_id, split_id))
        {
            self.split_preview = None;
        }
        if let Some((tab_id, split_id, _)) = self.divider_debounce.pending()
            && !self.split_exists(tab_id, split_id)
        {
            self.divider_debounce.cancel(cx);
        }
    }

    fn section_vec_mut(&mut self, pin_state: SidebarPinState) -> &mut Vec<TabId> {
        match pin_state {
            SidebarPinState::IconOnly => &mut self.icon_only_tabs,
            SidebarPinState::Normal => &mut self.normal_tabs,
            SidebarPinState::Unpinned => &mut self.unpinned_tabs,
        }
    }

    fn remove_from_sections(&mut self, tab_id: &str) {
        self.icon_only_tabs.retain(|id| id != tab_id);
        self.normal_tabs.retain(|id| id != tab_id);
        self.unpinned_tabs.retain(|id| id != tab_id);
    }

    fn remove_from_sections_with_slot(&mut self, tab_id: &str) -> Option<(SidebarPinState, usize)> {
        for (pin_state, list) in [
            (SidebarPinState::IconOnly, &mut self.icon_only_tabs),
            (SidebarPinState::Normal, &mut self.normal_tabs),
            (SidebarPinState::Unpinned, &mut self.unpinned_tabs),
        ] {
            if let Some(pos) = list.iter().position(|id| id == tab_id) {
                list.remove(pos);
                return Some((pin_state, pos));
            }
        }
        None
    }

    fn try_insert_tab_record(
        &mut self,
        mut tab: WorkspaceTab,
        target_index: Option<usize>,
    ) -> Option<TabId> {
        // Guard against ever silently overwriting an existing tab record (B01/B05/B07).
        if self.tabs.contains_key(&tab.tab_id) {
            let prefix = tab
                .tab_id
                .split_once('-')
                .map(|(p, _)| p)
                .filter(|p| !p.is_empty())
                .unwrap_or("tab");
            tab.tab_id = self.try_alloc_id(prefix)?;
        }
        let tab_id = tab.tab_id.clone();
        let pin_state = tab.pin_state;
        self.remove_from_sections(&tab_id);
        self.tabs.insert(tab_id.clone(), tab);
        let section = self.section_vec_mut(pin_state);
        match target_index {
            Some(idx) => {
                let clamped = idx.min(section.len());
                section.insert(clamped, tab_id.clone());
            }
            None => section.push(tab_id.clone()),
        }
        Some(tab_id)
    }

    fn find_pane_global(&self, pane_id: &str) -> Option<(&TabId, &Pane)> {
        for (tab_id, tab) in &self.tabs {
            if let Some(pane) = tab.root.find_pane(pane_id) {
                return Some((tab_id, pane));
            }
        }
        None
    }

    fn leave_tab(&mut self, leaving_tab_id: &str, cx: &mut Context<WorkspaceWork, WorkspaceFact>) {
        self.split_preview = None;
        self.children.leave(cx);
        let mut to_pause = Vec::new();
        if let Some(tab) = self.tabs.get_mut(leaving_tab_id) {
            tab.root.for_each_pane_mut(&mut |pane| {
                if let Some(media) = pane.as_media_mut() {
                    media.was_playing_before_leave = media.is_playing;
                    if media.is_playing {
                        media.is_playing = false;
                        to_pause.push(pane.pane_id.clone());
                    }
                }
            });
        }
        for pane_id in to_pause {
            cx.run(WorkspaceWork::PauseMediaPane { pane_id });
        }
    }

    fn enter_tab(&mut self, entering_tab_id: &str, cx: &mut Context<WorkspaceWork, WorkspaceFact>) {
        let mut to_resume = Vec::new();
        let mut first_pane = None;
        if let Some(tab) = self.tabs.get_mut(entering_tab_id) {
            tab.root.for_each_pane_mut(&mut |pane| {
                if first_pane.is_none() {
                    first_pane = Some(pane.pane_id.clone());
                }
                if let Some(media) = pane.as_media_mut()
                    && media.was_playing_before_leave
                {
                    media.is_playing = true;
                    media.was_playing_before_leave = false;
                    let pos = media.position_ms;
                    to_resume.push((pane.pane_id.clone(), pos));
                }
            });
        }
        self.active_tab_id = entering_tab_id.to_owned();
        self.active_fixed_entry = None;
        self.focused_pane_id = first_pane;
        self.children
            .resumes
            .transition(Some(entering_tab_id.to_owned()), cx);
        for (pane_id, position_ms) in to_resume {
            let id = cx.run(WorkspaceWork::ResumeMediaPane {
                pane_id,
                position_ms,
            });
            self.children.resumes.track(id);
        }
    }

    fn activate_audio_inner(
        &mut self,
        tab_id: &str,
        pane_id: &str,
        cx: &mut Context<WorkspaceWork, WorkspaceFact>,
    ) {
        if self.active_fixed_entry.is_some() || self.active_tab_id != tab_id {
            return;
        }
        let Some(media) = self
            .tabs
            .get(tab_id)
            .and_then(|t| t.root.find_pane(pane_id))
            .and_then(Pane::as_media)
            .cloned()
        else {
            return;
        };

        if !media.media_kind().supports_audio() {
            cx.run(WorkspaceWork::StopAudioTrack {
                pane_id: pane_id.to_owned(),
            });
            if self.active_audio_pane_id.as_deref() == Some(pane_id) {
                let prev = self.active_audio_pane_id.take();
                cx.fact(WorkspaceFact::AudioOwnerChanged {
                    previous_pane_id: prev,
                    active_pane_id: None,
                });
            }
            return;
        }

        let previous = self.active_audio_pane_id.clone();
        if previous.as_deref() != Some(pane_id) {
            self.children.audible.transition(None, cx);
            // Strict ordering (B04): ALWAYS mute old audio pane BEFORE applying audio to new pane.
            if let Some(old_pane_id) = &previous {
                cx.run(WorkspaceWork::MuteAudioPane {
                    pane_id: old_pane_id.clone(),
                });
            }
            self.active_audio_pane_id = Some(pane_id.to_owned());
            cx.fact(WorkspaceFact::AudioOwnerChanged {
                previous_pane_id: previous,
                active_pane_id: Some(pane_id.to_owned()),
            });
        }

        // Manual mute ALWAYS wins over focus!
        self.children
            .apply_audio(pane_id, media.volume, media.user_muted, cx);
    }

    fn apply_split_preview(&self, tab: &mut WorkspaceTab) {
        if let Some((tab_id, split_id, ratio)) = &self.split_preview
            && tab_id == &tab.tab_id
            && let Some(current) = tab.root.split_ratio_mut(split_id)
        {
            tab.committed_ratio = Some((split_id.clone(), std::mem::replace(current, *ratio)));
        }
    }

    fn persist_snapshot(&mut self, cx: &mut Context<WorkspaceWork, WorkspaceFact>) {
        if let Some(prev) = self.active_persist_task.take() {
            cx.cancel(prev);
        }
        let task_id = cx.run(WorkspaceWork::PersistWorkspace {
            snapshot: Box::new(self.committed_snapshot()),
        });
        self.active_persist_task = Some(task_id);
    }

    fn collect_tab_resources(tab: &WorkspaceTab) -> (Vec<PaneId>, Vec<ViewSessionId>, Vec<PaneId>) {
        let mut pane_ids = Vec::new();
        let mut view_session_ids = Vec::new();
        let mut media_pane_ids = Vec::new();
        tab.root.for_each_pane(&mut |pane| {
            pane_ids.push(pane.pane_id.clone());
            match &pane.kind {
                PaneKind::View(v) => view_session_ids.push(v.session_id.clone()),
                PaneKind::Media(_) => media_pane_ids.push(pane.pane_id.clone()),
            }
        });
        (pane_ids, view_session_ids, media_pane_ids)
    }

    fn try_reopen_independent_tab(&mut self, view_id: &str) -> Option<TabId> {
        let saved_seq = self.next_seq;
        let title = match view_id {
            TAB_SUBSCRIPTIONS => "Subscriptions",
            TAB_RECENT_IMPORTS => "Recent Imports",
            TAB_RATED => "Rated",
            TAB_NATIVE => "native",
            TAB_IMPORTED_FILE => "imported-file",
            TAB_STASH => "stash",
            TAB_SIMILAR => "similar",
            other => other,
        };
        let layout = match view_id {
            TAB_NATIVE | TAB_IMPORTED_FILE | TAB_STASH => ViewLayout::Column,
            _ => ViewLayout::List,
        };
        let tab_id = if self.tabs.contains_key(view_id) {
            let Some(id) = self.try_alloc_id("tab") else {
                self.next_seq = saved_seq;
                return None;
            };
            id
        } else {
            view_id.to_owned()
        };
        let Some(pane_id) = self.try_alloc_id("pane") else {
            self.next_seq = saved_seq;
            return None;
        };
        let Some(session_id) = self.try_alloc_id("vs") else {
            self.next_seq = saved_seq;
            return None;
        };
        let tab = WorkspaceTab {
            tab_id: tab_id.clone(),
            title: title.into(),
            pin_state: SidebarPinState::Unpinned,
            kind: TabKind::Independent {
                view_id: view_id.to_owned(),
            },
            root: PaneNode::Leaf(Pane {
                pane_id,
                kind: PaneKind::View(ViewPaneState {
                    session_id,
                    context: ViewPaneContext {
                        view_id: view_id.to_owned(),
                        layout: Some(layout),
                        ..ViewPaneContext::default()
                    },
                    inspector: None,
                    search_input_expanded: false,
                    list_columns_min_width: None,
                    column_depth: 0,
                }),
            }),
            maximized_pane_id: None,
            stacked_selections: BTreeMap::new(),
            committed_ratio: None,
        };
        self.try_insert_tab_record(tab, None)?;
        Some(tab_id)
    }

    fn first_available_tab_id(&self) -> Option<TabId> {
        self.icon_only_tabs
            .first()
            .or_else(|| self.normal_tabs.first())
            .or_else(|| self.unpinned_tabs.first())
            .cloned()
    }

    fn committed_snapshot(&self) -> WorkspaceSnapshot {
        WorkspaceSnapshot {
            workspace_id: self.workspace_id.clone(),
            active_tab_id: self.active_tab_id.clone(),
            active_fixed_entry: self.active_fixed_entry,
            focused_pane_id: self.focused_pane_id.clone(),
            active_audio_pane_id: self.active_audio_pane_id.clone(),
            icon_only_tabs: self.icon_only_tabs.clone(),
            normal_tabs: self.normal_tabs.clone(),
            unpinned_tabs: self.unpinned_tabs.clone(),
            fixed_bottom: vec![
                FixedBottomEntry {
                    kind: FixedBottomEntryKind::Routes,
                    title: "Routes".into(),
                    jobs_badge: None,
                },
                FixedBottomEntry {
                    kind: FixedBottomEntryKind::Jobs,
                    title: "Jobs".into(),
                    jobs_badge: Some(self.jobs_badge),
                },
            ],
            tabs: self.tabs.clone(),
            pane_zooms: self.pane_zooms.clone(),
            next_seq: Some(self.next_seq),
            closed: self.closed,
        }
    }
}

/// Host operations are ordered and acknowledged, including when they fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectiveKind {
    CloneViewSession,
    OpenMediaInPane,
    PauseMediaPane,
    ResumeMediaPane,
    MuteAudioPane,
    ApplyAudioState,
    StopAudioTrack,
}

impl WorkspaceWork {
    pub fn directive(&self) -> Option<(DirectiveKind, &str)> {
        use DirectiveKind as D;
        Some(match self {
            Self::PersistWorkspace { .. }
            | Self::DrainTabResources { .. }
            | Self::DrainAllSessions { .. }
            | Self::DebounceTimer { .. } => return None,
            Self::CloneViewSession { to_session_id, .. } => (D::CloneViewSession, to_session_id),
            Self::OpenMediaInPane { pane_id, .. } => (D::OpenMediaInPane, pane_id),
            Self::PauseMediaPane { pane_id } => (D::PauseMediaPane, pane_id),
            Self::ResumeMediaPane { pane_id, .. } => (D::ResumeMediaPane, pane_id),
            Self::MuteAudioPane { pane_id } => (D::MuteAudioPane, pane_id),
            Self::ApplyAudioState { pane_id, .. } => (D::ApplyAudioState, pane_id),
            Self::StopAudioTrack { pane_id } => (D::StopAudioTrack, pane_id),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkspaceExpected {
    Persist,
    Tab(TabId),
    All,
    Debounce(WorkspaceDebounceSlot),
    Directive(DirectiveKind, String),
}
impl Feature for WorkspaceSession {
    type ExpectedReply = WorkspaceExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use WorkspaceExpected as E;
        use WorkspaceWork as W;
        match work {
            W::PersistWorkspace { .. } => E::Persist,
            W::DrainTabResources { tab_id, .. } => E::Tab(tab_id.clone()),
            W::DrainAllSessions { .. } => E::All,
            W::DebounceTimer { slot, .. } => E::Debounce(*slot),
            directive => {
                let (kind, target) = directive
                    .directive()
                    .expect("all other workspace commands require host acknowledgement");
                E::Directive(kind, target.to_owned())
            }
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use WorkspaceExpected as E;
        use WorkspaceReply as R;
        match (expected, reply) {
            (E::Persist, R::Persisted | R::PersistFailed { .. })
            | (E::All, R::AllSessionsDrained) => true,
            (E::Tab(expected), R::TabDrained { tab_id }) => expected == tab_id,
            (E::Debounce(expected_slot), R::DebounceTimerFired { slot }) => {
                expected_slot == slot
                    && match slot {
                        WorkspaceDebounceSlot::Divider => self.divider_debounce.is_active(id),
                        WorkspaceDebounceSlot::Zoom => self.zoom_debounce.is_active(id),
                    }
            }
            (E::Directive(k, t), R::DirectiveCompleted { kind, target, .. }) => {
                k == kind && t == target
            }
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.workspace/v2";

    fn check(&self) -> Result<(), &'static str> {
        if self.next_seq >= u64::MAX / 2 {
            return Err("workspace.next_seq_exhausted");
        }
        if self.tabs.values().any(|tab| tab.committed_ratio.is_some()) {
            return Err("workspace.committed_ratio_leaked");
        }
        if let Some((tab_id, split_id, ratio)) = &self.split_preview {
            if !ratio.is_finite() || !(0.1..=0.9).contains(ratio) {
                return Err("workspace.split_preview_ratio");
            }
            if !self.split_exists(tab_id, split_id) {
                return Err("workspace.split_preview_target");
            }
        }
        Ok(())
    }

    type Intent = WorkspaceIntent;
    type Reply = WorkspaceReply;
    type Work = WorkspaceWork;
    type Fact = WorkspaceFact;
    type View = WorkspaceSnapshot;
    type Metric = WorkspaceMetric;

    fn view(&self) -> Self::View {
        let mut view = self.committed_snapshot();
        if let Some(tab) = view.tabs.get_mut(&self.active_tab_id) {
            self.apply_split_preview(tab);
        }
        view
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Send(WorkspaceIntent::SelectTab { .. })
                if step
                    .facts
                    .iter()
                    .any(|f| matches!(f, WorkspaceFact::TabSelected { .. })) =>
            {
                vec![WorkspaceMetric::TabSelected]
            }
            Input::Send(
                WorkspaceIntent::DoubleClickMedia { .. }
                | WorkspaceIntent::OpenResolvedMedia { .. }
                | WorkspaceIntent::OpenCoordinatorMedia { .. },
            ) if step
                .facts
                .iter()
                .any(|f| matches!(f, WorkspaceFact::SplitTabSpawned { .. })) =>
            {
                vec![WorkspaceMetric::SplitTabCreated]
            }
            Input::Send(WorkspaceIntent::CloseTab { .. })
                if step
                    .facts
                    .iter()
                    .any(|f| matches!(f, WorkspaceFact::TabClosed { .. })) =>
            {
                vec![WorkspaceMetric::TabClosed]
            }
            Input::Send(WorkspaceIntent::ActivateAudioPane { .. })
                if step
                    .facts
                    .iter()
                    .any(|f| matches!(f, WorkspaceFact::AudioOwnerChanged { .. })) =>
            {
                vec![WorkspaceMetric::AudioSwitched]
            }
            Input::Send(WorkspaceIntent::ResizeSplit { commit: true, .. })
                if step.effects.iter().any(|e| {
                    matches!(
                        e,
                        rust_state::Effect::Run {
                            work: WorkspaceWork::PersistWorkspace { .. },
                            ..
                        }
                    )
                }) =>
            {
                vec![WorkspaceMetric::LayoutCommitted]
            }
            _ => Vec::new(),
        }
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
                WorkspaceIntent::SelectTab { tab_id } => {
                    if !self.tabs.contains_key(tab_id) {
                        return;
                    }
                    if self.active_tab_id == *tab_id && self.active_fixed_entry.is_none() {
                        return;
                    }
                    let prev = self.active_tab_id.clone();
                    if self.active_fixed_entry.is_none() && prev != *tab_id {
                        self.leave_tab(&prev, cx);
                    }
                    self.enter_tab(tab_id, cx);
                    cx.fact(WorkspaceFact::TabSelected {
                        tab_id: tab_id.clone(),
                    });
                }
                WorkspaceIntent::SelectFixedBottom { entry } => {
                    if self.active_fixed_entry.is_none() {
                        let prev = self.active_tab_id.clone();
                        self.leave_tab(&prev, cx);
                    }
                    self.active_fixed_entry = Some(*entry);
                }
                WorkspaceIntent::UpdateJobsBadge { badge } => {
                    self.jobs_badge = *badge;
                }
                WorkspaceIntent::AddViewTab {
                    tab_id,
                    view_id,
                    title,
                    layout,
                    select,
                } => {
                    let effective_tab_id = if self.tabs.contains_key(tab_id) {
                        let existing_same_view = self.tabs.get(tab_id).is_some_and(|t| {
                            matches!(&t.kind, TabKind::Independent { view_id: v } if v == view_id)
                        });
                        if existing_same_view {
                            tab_id.clone()
                        } else {
                            let saved_seq = self.next_seq;
                            let (Some(pane_id), Some(session_id), Some(fresh_id)) = (
                                self.try_alloc_id("pane"),
                                self.try_alloc_id("vs"),
                                self.try_alloc_id("tab"),
                            ) else {
                                self.next_seq = saved_seq;
                                return;
                            };
                            let tab = WorkspaceTab {
                                tab_id: fresh_id,
                                title: title.clone(),
                                pin_state: SidebarPinState::Unpinned,
                                kind: TabKind::Independent {
                                    view_id: view_id.clone(),
                                },
                                root: PaneNode::Leaf(Pane {
                                    pane_id,
                                    kind: PaneKind::View(ViewPaneState {
                                        session_id,
                                        context: ViewPaneContext {
                                            view_id: view_id.clone(),
                                            layout: *layout,
                                            ..ViewPaneContext::default()
                                        },
                                        inspector: None,
                                        search_input_expanded: false,
                                        list_columns_min_width: None,
                                        column_depth: 0,
                                    }),
                                }),
                                maximized_pane_id: None,
                                stacked_selections: BTreeMap::new(),
                                committed_ratio: None,
                            };
                            let Some(inserted) = self.try_insert_tab_record(tab, None) else {
                                self.next_seq = saved_seq;
                                return;
                            };
                            inserted
                        }
                    } else {
                        let saved_seq = self.next_seq;
                        let (Some(pane_id), Some(session_id)) =
                            (self.try_alloc_id("pane"), self.try_alloc_id("vs"))
                        else {
                            self.next_seq = saved_seq;
                            return;
                        };
                        let tab = WorkspaceTab {
                            tab_id: tab_id.clone(),
                            title: title.clone(),
                            pin_state: SidebarPinState::Unpinned,
                            kind: TabKind::Independent {
                                view_id: view_id.clone(),
                            },
                            root: PaneNode::Leaf(Pane {
                                pane_id,
                                kind: PaneKind::View(ViewPaneState {
                                    session_id,
                                    context: ViewPaneContext {
                                        view_id: view_id.clone(),
                                        layout: *layout,
                                        ..ViewPaneContext::default()
                                    },
                                    inspector: None,
                                    search_input_expanded: false,
                                    list_columns_min_width: None,
                                    column_depth: 0,
                                }),
                            }),
                            maximized_pane_id: None,
                            stacked_selections: BTreeMap::new(),
                            committed_ratio: None,
                        };
                        let Some(inserted) = self.try_insert_tab_record(tab, None) else {
                            self.next_seq = saved_seq;
                            return;
                        };
                        inserted
                    };
                    if *select {
                        let prev = self.active_tab_id.clone();
                        if self.active_fixed_entry.is_none() && prev != effective_tab_id {
                            self.leave_tab(&prev, cx);
                        }
                        self.enter_tab(&effective_tab_id, cx);
                    }
                    self.persist_snapshot(cx);
                }
                WorkspaceIntent::SetTabPinState {
                    tab_id,
                    pin_state,
                    target_index,
                } => {
                    let Some(mut tab) = self.tabs.remove(tab_id) else {
                        return;
                    };
                    // Preserves tab pane tree, session IDs, selection, playback progress, and `player_pinned`!
                    tab.pin_state = *pin_state;
                    self.try_insert_tab_record(tab, *target_index)
                        .expect("removed tab id stays unique");
                    self.persist_snapshot(cx);
                }
                WorkspaceIntent::ReorderTabInSection {
                    tab_id,
                    target_index,
                } => {
                    let Some(pin_state) = self.tabs.get(tab_id).map(|t| t.pin_state) else {
                        return;
                    };
                    let section = self.section_vec_mut(pin_state);
                    let Some(pos) = section.iter().position(|id| id == tab_id) else {
                        return;
                    };
                    let id = section.remove(pos);
                    let clamped = (*target_index).min(section.len());
                    section.insert(clamped, id);
                    self.persist_snapshot(cx);
                }
                WorkspaceIntent::SingleClickRow {
                    tab_id,
                    pane_id,
                    selection,
                } => {
                    // Single-click updates ONLY that source view pane's inspector selection.
                    // Sidebar, path, playing media, and `active_audio_pane_id` stay untouched!
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && let Some(view) =
                            tab.root.find_pane_mut(pane_id).and_then(Pane::as_view_mut)
                    {
                        view.inspector = Some(selection.clone());
                        view.context.selection = Some(selection.row_id.clone());
                    }
                }
                WorkspaceIntent::UpdateViewContext {
                    tab_id,
                    pane_id,
                    context,
                } => {
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && let Some(view) =
                            tab.root.find_pane_mut(pane_id).and_then(Pane::as_view_mut)
                    {
                        if view.inspector.as_ref().map(|s| &s.row_id) != context.selection.as_ref()
                        {
                            view.inspector = None;
                        }
                        view.column_depth = context.column_path.len();
                        view.context = context.clone();
                    }
                }
                WorkspaceIntent::DoubleClickMedia {
                    tab_id, pane_id, ..
                }
                | WorkspaceIntent::OpenResolvedMedia {
                    tab_id, pane_id, ..
                }
                | WorkspaceIntent::OpenCoordinatorMedia {
                    tab_id, pane_id, ..
                } => {
                    let Some(source_tab) = self.tabs.get(tab_id).cloned() else {
                        return;
                    };
                    let Some(source_view) = source_tab
                        .root
                        .find_pane(pane_id)
                        .and_then(Pane::as_view)
                        .cloned()
                    else {
                        return;
                    };

                    let resolved;
                    let emit_host_open_work =
                        matches!(intent, WorkspaceIntent::DoubleClickMedia { .. });
                    let media = match intent {
                        WorkspaceIntent::DoubleClickMedia { media, .. }
                        | WorkspaceIntent::OpenCoordinatorMedia { media, .. } => media,
                        WorkspaceIntent::OpenResolvedMedia { target, .. } => {
                            if source_view.session_id != target.session_id {
                                return;
                            }
                            resolved = MediaPaneBinding::from(target.as_ref());
                            &resolved
                        }
                        _ => unreachable!(),
                    };
                    let request_open =
                        |media_pane_id: &PaneId, cx: &mut Context<Self::Work, Self::Fact>| {
                            if let WorkspaceIntent::OpenResolvedMedia { target, .. } = intent {
                                cx.fact(WorkspaceFact::MediaOpenRequested {
                                    media_pane_id: media_pane_id.clone(),
                                    target: target.clone(),
                                });
                            }
                        };

                    // Case B: inside an existing split tab -> reuse an unpinned player if available.
                    if source_tab.is_split_tab() {
                        let mut reusable_media_pane_id: Option<PaneId> = None;
                        source_tab.root.for_each_pane(&mut |pane| {
                            if reusable_media_pane_id.is_none()
                                && let Some(m) = pane.as_media()
                                && !m.player_pinned
                            {
                                reusable_media_pane_id = Some(pane.pane_id.clone());
                            }
                        });

                        if let Some(target_media_pane_id) = reusable_media_pane_id {
                            let source_prefix = match &source_tab.kind {
                                TabKind::Split { source_tab_id, .. } => self
                                    .tabs
                                    .get(source_tab_id)
                                    .map(|t| t.title.clone())
                                    .unwrap_or_else(|| source_tab.title.clone()),
                                TabKind::Independent { .. } => source_tab.title.clone(),
                            };
                            let mut already_open = false;
                            if let Some(tab) = self.tabs.get_mut(tab_id) {
                                tab.title = format!("{source_prefix} + {}", media.title);
                                if let Some(m) = tab
                                    .root
                                    .find_pane_mut(&target_media_pane_id)
                                    .and_then(Pane::as_media_mut)
                                {
                                    let changed = !m.matches_target(media);
                                    already_open = emit_host_open_work
                                        && !changed
                                        && !m.awaiting_stage_open
                                        && m.stage_generation != 0;
                                    if changed {
                                        m.awaiting_stage_open = true;
                                        m.is_playing = false;
                                        m.was_playing_before_leave = false;
                                    }
                                    if changed || !emit_host_open_work {
                                        m.position_ms = 0;
                                        self.restored_pending_positions
                                            .remove(&target_media_pane_id);
                                    }
                                    m.binding = Some(media.clone());
                                }
                            }
                            if !already_open && !media.media_kind.supports_audio() {
                                cx.run(WorkspaceWork::StopAudioTrack {
                                    pane_id: target_media_pane_id.clone(),
                                });
                                if self.active_audio_pane_id.as_deref()
                                    == Some(target_media_pane_id.as_str())
                                {
                                    let prev = self.active_audio_pane_id.take();
                                    cx.fact(WorkspaceFact::AudioOwnerChanged {
                                        previous_pane_id: prev,
                                        active_pane_id: None,
                                    });
                                }
                            }
                            if !already_open {
                                self.children.remove(&target_media_pane_id, cx);
                            }
                            if emit_host_open_work && !already_open {
                                self.children.open(
                                    &target_media_pane_id,
                                    &media.file_id,
                                    WorkspaceWork::OpenMediaInPane {
                                        tab_id: tab_id.clone(),
                                        pane_id: target_media_pane_id.clone(),
                                        media: media.clone(),
                                    },
                                    cx,
                                );
                            }
                            request_open(&target_media_pane_id, cx);
                            cx.fact(WorkspaceFact::PlayerReused {
                                tab_id: tab_id.clone(),
                                media_pane_id: target_media_pane_id,
                            });
                            self.persist_snapshot(cx);
                            return;
                        }
                    }

                    // Case A (independent tab) OR split tab whose player is pinned ->
                    // spawn ONE new Unpinned split tab copying view context into a new ViewSessionId!
                    let (origin_tab_id, origin_view_id, origin_title) = match &source_tab.kind {
                        TabKind::Independent { view_id } => (
                            source_tab.tab_id.clone(),
                            view_id.clone(),
                            source_tab.title.clone(),
                        ),
                        TabKind::Split {
                            source_tab_id,
                            source_view_id,
                        } => {
                            let title = self
                                .tabs
                                .get(source_tab_id)
                                .map(|t| t.title.clone())
                                .unwrap_or_else(|| source_view_id.clone());
                            (source_tab_id.clone(), source_view_id.clone(), title)
                        }
                    };

                    let saved_seq = self.next_seq;
                    let (
                        Some(new_tab_id),
                        Some(new_split_id),
                        Some(new_view_pane_id),
                        Some(new_media_pane_id),
                        Some(new_session_id),
                    ) = (
                        self.try_alloc_id("split"),
                        self.try_alloc_id("sp"),
                        self.try_alloc_id("pane"),
                        self.try_alloc_id("pane"),
                        self.try_alloc_id("vs"),
                    )
                    else {
                        self.next_seq = saved_seq;
                        return;
                    };

                    let left_view_pane = Pane {
                        pane_id: new_view_pane_id.clone(),
                        kind: PaneKind::View(ViewPaneState {
                            session_id: new_session_id.clone(),
                            context: source_view.context.clone(),
                            inspector: None,
                            search_input_expanded: false,
                            list_columns_min_width: source_view.list_columns_min_width,
                            column_depth: source_view.column_depth,
                        }),
                    };
                    let right_media_pane = Pane {
                        pane_id: new_media_pane_id.clone(),
                        kind: PaneKind::Media(MediaPaneState::paused(media.clone())),
                    };
                    let new_tab = WorkspaceTab {
                        tab_id: new_tab_id.clone(),
                        title: format!("{origin_title} + {}", media.title),
                        pin_state: SidebarPinState::Unpinned,
                        kind: TabKind::Split {
                            source_tab_id: origin_tab_id.clone(),
                            source_view_id: origin_view_id,
                        },
                        root: PaneNode::view_and_player(
                            new_split_id,
                            left_view_pane,
                            right_media_pane,
                        ),
                        maximized_pane_id: None,
                        stacked_selections: BTreeMap::new(),
                        committed_ratio: None,
                    };

                    let leaving = self.active_tab_id.clone();
                    if self.active_fixed_entry.is_none() {
                        self.leave_tab(&leaving, cx);
                    }
                    let Some(inserted_tab_id) = self.try_insert_tab_record(new_tab, None) else {
                        self.next_seq = saved_seq;
                        return;
                    };
                    self.active_tab_id = inserted_tab_id.clone();
                    self.active_fixed_entry = None;
                    self.focused_pane_id = Some(new_media_pane_id.clone());

                    self.children.open(
                        &new_session_id,
                        &source_view.session_id,
                        WorkspaceWork::CloneViewSession {
                            from_session_id: source_view.session_id.clone(),
                            to_session_id: new_session_id.clone(),
                            context: source_view.context,
                        },
                        cx,
                    );
                    if emit_host_open_work {
                        self.children.open(
                            &new_media_pane_id,
                            &media.file_id,
                            WorkspaceWork::OpenMediaInPane {
                                tab_id: inserted_tab_id.clone(),
                                pane_id: new_media_pane_id.clone(),
                                media: media.clone(),
                            },
                            cx,
                        );
                    }
                    request_open(&new_media_pane_id, cx);
                    cx.fact(WorkspaceFact::SplitTabSpawned {
                        tab_id: inserted_tab_id,
                        source_tab_id: origin_tab_id,
                        view_pane_id: new_view_pane_id,
                        media_pane_id: new_media_pane_id,
                        reused_existing_player: false,
                    });
                    self.persist_snapshot(cx);
                }
                WorkspaceIntent::SetPlayerPinned {
                    tab_id,
                    pane_id,
                    pinned,
                } => {
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && let Some(media) =
                            tab.root.find_pane_mut(pane_id).and_then(Pane::as_media_mut)
                    {
                        media.player_pinned = *pinned;
                        self.persist_snapshot(cx);
                    }
                }
                WorkspaceIntent::UpdateMediaPlayback {
                    tab_id,
                    pane_id,
                    position_ms,
                    is_playing,
                } => {
                    let mut became_playing_audio = false;
                    let mut became_paused = false;
                    let guard_pos = self
                        .restored_pending_positions
                        .get(pane_id)
                        .map(|(_, pos)| *pos);
                    let effective_position_ms = if let Some(restored_pos) = guard_pos {
                        if *position_ms == 0 && !*is_playing {
                            restored_pos
                        } else if *is_playing || (*position_ms > 0 && *position_ms != restored_pos)
                        {
                            self.restored_pending_positions.remove(pane_id);
                            *position_ms
                        } else {
                            // Identical paused restore-position echo keeps protection armed until
                            // playback actually settles or resumes (B05).
                            restored_pos
                        }
                    } else {
                        *position_ms
                    };
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && let Some(media) =
                            tab.root.find_pane_mut(pane_id).and_then(Pane::as_media_mut)
                    {
                        let was_playing = media.is_playing;
                        let supports_audio = media.media_kind().supports_audio();
                        media.position_ms = effective_position_ms;
                        media.is_playing = *is_playing && supports_audio;
                        became_playing_audio = !was_playing && media.is_playing && supports_audio;
                        became_paused = was_playing && !media.is_playing;
                    }
                    if became_playing_audio {
                        self.activate_audio_inner(tab_id, pane_id, cx);
                    }
                    if became_paused {
                        self.persist_snapshot(cx);
                    }
                }
                WorkspaceIntent::UpdateMediaKind {
                    tab_id,
                    pane_id,
                    media_kind,
                } => {
                    let mut changed = false;
                    let mut playing_audio = false;
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && let Some(media) =
                            tab.root.find_pane_mut(pane_id).and_then(Pane::as_media_mut)
                    {
                        if let Some(binding) = &mut media.binding {
                            changed = binding.media_kind != *media_kind;
                            binding.media_kind = *media_kind;
                        }
                        if !media_kind.supports_audio() {
                            media.is_playing = false;
                            media.was_playing_before_leave = false;
                        } else {
                            playing_audio = media.is_playing;
                        }
                    }
                    if !media_kind.supports_audio() {
                        cx.run(WorkspaceWork::StopAudioTrack {
                            pane_id: pane_id.clone(),
                        });
                        if self.active_audio_pane_id.as_deref() == Some(pane_id.as_str()) {
                            let prev = self.active_audio_pane_id.take();
                            cx.fact(WorkspaceFact::AudioOwnerChanged {
                                previous_pane_id: prev,
                                active_pane_id: None,
                            });
                        }
                    } else if playing_audio {
                        self.activate_audio_inner(tab_id, pane_id, cx);
                    }
                    if changed {
                        self.persist_snapshot(cx);
                    }
                }
                WorkspaceIntent::UpdateMediaStageState {
                    tab_id,
                    pane_id,
                    media_generation,
                    binding,
                    media_kind,
                    position_ms,
                    is_playing,
                    activate_audio,
                    position_is_explicit,
                    restore_pending,
                } => {
                    let Some(tab) = self.tabs.get_mut(tab_id) else {
                        return;
                    };
                    let Some(media) = tab.root.find_pane_mut(pane_id).and_then(Pane::as_media_mut)
                    else {
                        return;
                    };
                    if !media.accepts_stage_update(*media_generation, binding.as_ref()) {
                        return;
                    }
                    media.stage_generation = *media_generation;
                    media.awaiting_stage_open = false;
                    let effective_position_ms = if let Some((restored_file_id, restored_pos)) =
                        self.restored_pending_positions.get(pane_id).cloned()
                    {
                        let same_binding = binding
                            .as_ref()
                            .is_none_or(|next| next.file_id == restored_file_id);
                        if !same_binding {
                            self.restored_pending_positions.remove(pane_id);
                            if *restore_pending
                                && *position_ms > 0
                                && let Some(next_binding) = binding
                            {
                                self.restored_pending_positions.insert(
                                    pane_id.clone(),
                                    (next_binding.file_id.clone(), *position_ms),
                                );
                            }
                            *position_ms
                        } else if *position_is_explicit {
                            self.restored_pending_positions.remove(pane_id);
                            *position_ms
                        } else if *position_ms == 0 && !*is_playing {
                            // Protect restored pause position against transient `0` while restore
                            // is still pending (B05).
                            restored_pos
                        } else if *restore_pending {
                            // Syncing the restored snapshot itself MUST NOT disarm protection!
                            let kept = (*position_ms).max(restored_pos);
                            self.restored_pending_positions
                                .insert(pane_id.clone(), (restored_file_id, kept));
                            kept
                        } else {
                            self.restored_pending_positions.remove(pane_id);
                            *position_ms
                        }
                    } else {
                        if *restore_pending
                            && *position_ms > 0
                            && !*position_is_explicit
                            && let Some(next_binding) = binding
                        {
                            self.restored_pending_positions.insert(
                                pane_id.clone(),
                                (next_binding.file_id.clone(), *position_ms),
                            );
                        }
                        *position_ms
                    };
                    let prev_kind = media.media_kind();
                    let prev_playing = media.is_playing;
                    let prev_position = media.position_ms;
                    // The workspace owns title changes while an open stage reports progress.
                    let binding_changed = if let Some(next) = binding
                        && !media.matches_target(next)
                    {
                        if matches!(tab.kind, TabKind::Split { .. }) {
                            tab.title.clone_from(&next.title);
                        }
                        media.binding = Some(next.clone());
                        true
                    } else {
                        false
                    };
                    if let Some(current) = &mut media.binding {
                        current.media_kind = *media_kind;
                    }
                    let kind_changed = prev_kind != *media_kind;
                    media.position_ms = effective_position_ms;
                    let became_playing = if media_kind.supports_audio() {
                        media.is_playing = *is_playing;
                        !prev_playing && *is_playing
                    } else {
                        media.is_playing = false;
                        media.was_playing_before_leave = false;
                        false
                    };
                    let paused_position_changed = !media.is_playing
                        && (prev_playing || prev_position != effective_position_ms);
                    let should_persist = binding_changed || kind_changed || paused_position_changed;
                    if !media_kind.supports_audio() {
                        cx.run(WorkspaceWork::StopAudioTrack {
                            pane_id: pane_id.clone(),
                        });
                        if self.active_audio_pane_id.as_deref() == Some(pane_id.as_str()) {
                            let prev = self.active_audio_pane_id.take();
                            cx.fact(WorkspaceFact::AudioOwnerChanged {
                                previous_pane_id: prev,
                                active_pane_id: None,
                            });
                        }
                    } else if *activate_audio || became_playing || (*is_playing && kind_changed) {
                        self.activate_audio_inner(tab_id, pane_id, cx);
                    }
                    if should_persist {
                        self.persist_snapshot(cx);
                    }
                }
                WorkspaceIntent::FocusPane { tab_id, pane_id } => {
                    // Focusing a pane NEVER changes `active_audio_pane_id` (§02 & B04)!
                    // A queued interaction can arrive after its pane has left the foreground.
                    if self.active_fixed_entry.is_none()
                        && self.active_tab_id == *tab_id
                        && let Some(tab) = self.tabs.get(tab_id)
                        && tab.root.find_pane(pane_id).is_some()
                    {
                        self.focused_pane_id = Some(pane_id.clone());
                    }
                }
                WorkspaceIntent::ActivateAudioPane { tab_id, pane_id } => {
                    self.activate_audio_inner(tab_id, pane_id, cx);
                }
                WorkspaceIntent::SetMediaVolume {
                    tab_id,
                    pane_id,
                    volume,
                } => {
                    let clamped = if volume.is_finite() {
                        volume.clamp(0.0, 1.0)
                    } else {
                        1.0
                    };
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && let Some(media) =
                            tab.root.find_pane_mut(pane_id).and_then(Pane::as_media_mut)
                    {
                        media.volume = clamped;
                        let effective_muted = media.user_muted
                            || self.active_audio_pane_id.as_deref() != Some(pane_id.as_str());
                        self.children.apply_audio(
                            pane_id,
                            clamped,
                            effective_muted
                                || self.active_fixed_entry.is_some()
                                || self.active_tab_id != *tab_id,
                            cx,
                        );
                    }
                }
                WorkspaceIntent::SetMediaUserMuted {
                    tab_id,
                    pane_id,
                    muted,
                } => {
                    let mut found = None;
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && let Some(media) =
                            tab.root.find_pane_mut(pane_id).and_then(Pane::as_media_mut)
                    {
                        media.user_muted = *muted;
                        found = Some((media.volume, media.media_kind()));
                    }
                    let Some((volume, kind)) = found else {
                        return;
                    };
                    if *muted {
                        self.children.apply_audio(pane_id, volume, true, cx);
                    } else if kind.supports_audio() {
                        self.activate_audio_inner(tab_id, pane_id, cx);
                    }
                }
                WorkspaceIntent::MergePaneToCenter {
                    source_tab_id,
                    source_pane_id,
                    target_tab_id,
                    target_pane_id,
                } => {
                    if source_pane_id == target_pane_id {
                        return;
                    }
                    if self.find_pane_global(source_pane_id).is_none()
                        || self.find_pane_global(target_pane_id).is_none()
                    {
                        return;
                    }
                    let Some(split_id) = self.try_alloc_id("sp") else {
                        return;
                    };
                    let Some(mut source_tab) = self.tabs.remove(source_tab_id) else {
                        return;
                    };
                    let (removed, remaining) = source_tab.root.remove_pane(source_pane_id);
                    let Some(moving_pane) = removed else {
                        if let Some(restored) = remaining {
                            source_tab.root = restored;
                            self.tabs.insert(source_tab_id.clone(), source_tab);
                        }
                        return;
                    };
                    if let Some(rem_root) = remaining {
                        source_tab.root = rem_root;
                        self.tabs.insert(source_tab_id.clone(), source_tab);
                    } else {
                        self.remove_from_sections(source_tab_id);
                    }

                    if let Some(mut target_tab) = self.tabs.remove(target_tab_id) {
                        let (new_root, inserted) = target_tab.root.split_at_edge(
                            target_pane_id,
                            moving_pane,
                            DropEdge::Right,
                            split_id,
                        );
                        target_tab.root = new_root;
                        let mut preserved = Vec::new();
                        target_tab.root.collect_pane_ids(&mut preserved);
                        self.tabs.insert(target_tab_id.clone(), target_tab);
                        if inserted {
                            self.active_tab_id = target_tab_id.clone();
                            self.reconcile_split_preview(cx);
                            cx.fact(WorkspaceFact::PaneTreeReorganized {
                                tab_id: target_tab_id.clone(),
                                preserved_pane_ids: preserved,
                            });
                            self.persist_snapshot(cx);
                        } else {
                            self.reconcile_split_preview(cx);
                        }
                    } else {
                        self.reconcile_split_preview(cx);
                    }
                }
                WorkspaceIntent::SplitPaneAtEdge {
                    source_tab_id,
                    source_pane_id,
                    target_tab_id,
                    target_pane_id,
                    edge,
                } => {
                    if source_pane_id == target_pane_id {
                        return;
                    }
                    if self.find_pane_global(source_pane_id).is_none()
                        || self.find_pane_global(target_pane_id).is_none()
                    {
                        return;
                    }
                    let Some(split_id) = self.try_alloc_id("sp") else {
                        return;
                    };
                    if source_tab_id == target_tab_id {
                        let Some(mut tab) = self.tabs.remove(source_tab_id) else {
                            return;
                        };
                        let (removed, remaining) = tab.root.remove_pane(source_pane_id);
                        let (Some(moving_pane), Some(rem_root)) = (removed, remaining) else {
                            return;
                        };
                        let (new_root, _) =
                            rem_root.split_at_edge(target_pane_id, moving_pane, *edge, split_id);
                        tab.root = new_root;
                        let mut preserved = Vec::new();
                        tab.root.collect_pane_ids(&mut preserved);
                        self.tabs.insert(source_tab_id.clone(), tab);
                        self.reconcile_split_preview(cx);
                        cx.fact(WorkspaceFact::PaneTreeReorganized {
                            tab_id: source_tab_id.clone(),
                            preserved_pane_ids: preserved,
                        });
                        self.persist_snapshot(cx);
                    } else {
                        let Some(mut source_tab) = self.tabs.remove(source_tab_id) else {
                            return;
                        };
                        let (removed, remaining) = source_tab.root.remove_pane(source_pane_id);
                        let Some(moving_pane) = removed else {
                            if let Some(restored) = remaining {
                                source_tab.root = restored;
                                self.tabs.insert(source_tab_id.clone(), source_tab);
                            }
                            return;
                        };
                        if let Some(rem_root) = remaining {
                            source_tab.root = rem_root;
                            self.tabs.insert(source_tab_id.clone(), source_tab);
                        } else {
                            self.remove_from_sections(source_tab_id);
                        }
                        if let Some(mut target_tab) = self.tabs.remove(target_tab_id) {
                            let (new_root, _) = target_tab.root.split_at_edge(
                                target_pane_id,
                                moving_pane,
                                *edge,
                                split_id,
                            );
                            target_tab.root = new_root;
                            let mut preserved = Vec::new();
                            target_tab.root.collect_pane_ids(&mut preserved);
                            self.tabs.insert(target_tab_id.clone(), target_tab);
                            self.active_tab_id = target_tab_id.clone();
                            self.reconcile_split_preview(cx);
                            cx.fact(WorkspaceFact::PaneTreeReorganized {
                                tab_id: target_tab_id.clone(),
                                preserved_pane_ids: preserved,
                            });
                            self.persist_snapshot(cx);
                        } else {
                            self.reconcile_split_preview(cx);
                        }
                    }
                }
                WorkspaceIntent::ResizeSplit {
                    tab_id,
                    split_id,
                    ratio,
                    commit,
                } => {
                    let Some(tab) = self.tabs.get_mut(tab_id) else {
                        return;
                    };
                    let Some(current) = tab.root.split_ratio_mut(split_id) else {
                        return;
                    };
                    if !ratio.is_finite() {
                        return;
                    }
                    let ratio = ratio.clamp(0.1, 0.9);
                    if *commit {
                        self.divider_debounce.cancel(cx);
                        self.split_preview = None;
                        *current = ratio;
                        self.persist_snapshot(cx);
                    } else if self.active_tab_id == *tab_id {
                        // Returning to the committed ratio cancels the drag without saving.
                        self.split_preview =
                            (ratio != *current).then(|| (tab_id.clone(), split_id.clone(), ratio));
                    }
                }
                WorkspaceIntent::ResizeSplitDebounced {
                    tab_id,
                    split_id,
                    ratio,
                    delay_ms,
                } => {
                    if !ratio.is_finite() {
                        return;
                    }
                    let Some(tab) = self.tabs.get_mut(tab_id) else {
                        return;
                    };
                    if tab.root.split_ratio_mut(split_id).is_none() {
                        return;
                    }
                    let clamped = ratio.clamp(0.1, 0.9);
                    if self.active_tab_id == *tab_id {
                        self.split_preview = Some((tab_id.clone(), split_id.clone(), clamped));
                    }
                    if let Some(delay) = delay_ms {
                        self.divider_debounce.set_delay_ms(*delay);
                    }
                    self.divider_debounce.schedule(
                        (tab_id.clone(), split_id.clone(), clamped),
                        cx,
                        |deadline| WorkspaceWork::DebounceTimer {
                            slot: WorkspaceDebounceSlot::Divider,
                            deadline: deadline.into(),
                        },
                    );
                }
                WorkspaceIntent::SetPaneZoomDebounced {
                    pane_id,
                    zoom,
                    delay_ms,
                } => {
                    if !zoom.is_finite() {
                        return;
                    }
                    let clamped = zoom.clamp(0.1, 16.0);
                    self.pane_zooms.insert(pane_id.clone(), clamped);
                    if let Some(delay) = delay_ms {
                        self.zoom_debounce.set_delay_ms(*delay);
                    }
                    self.zoom_debounce
                        .schedule((pane_id.clone(), clamped), cx, |deadline| {
                            WorkspaceWork::DebounceTimer {
                                slot: WorkspaceDebounceSlot::Zoom,
                                deadline: deadline.into(),
                            }
                        });
                }
                WorkspaceIntent::FlushDebouncedCommits => {
                    let mut dirty = false;
                    if let Some((tab_id, split_id, ratio)) = self.divider_debounce.flush(cx) {
                        self.split_preview = None;
                        if let Some(tab) = self.tabs.get_mut(&tab_id)
                            && let Some(current) = tab.root.split_ratio_mut(&split_id)
                        {
                            *current = ratio;
                            dirty = true;
                        }
                    }
                    if let Some((pane_id, zoom)) = self.zoom_debounce.flush(cx) {
                        self.pane_zooms.insert(pane_id, zoom);
                        dirty = true;
                    }
                    if dirty {
                        self.persist_snapshot(cx);
                    }
                }
                WorkspaceIntent::EqualizeSplits { tab_id } => {
                    if let Some(tab) = self.tabs.get_mut(tab_id) {
                        self.split_preview = None;
                        tab.root.equalize();
                        if self
                            .divider_debounce
                            .pending()
                            .is_some_and(|(pending_tab, _, _)| pending_tab == tab_id)
                        {
                            self.divider_debounce.cancel(cx);
                        }
                        let mut preserved = Vec::new();
                        tab.root.collect_pane_ids(&mut preserved);
                        cx.fact(WorkspaceFact::PaneTreeReorganized {
                            tab_id: tab_id.clone(),
                            preserved_pane_ids: preserved,
                        });
                        self.persist_snapshot(cx);
                    }
                }
                WorkspaceIntent::MaximizePane { tab_id, pane_id } => {
                    if let Some(tab) = self.tabs.get_mut(tab_id)
                        && tab.root.find_pane(pane_id).is_some()
                    {
                        tab.maximized_pane_id = Some(pane_id.clone());
                    }
                }
                WorkspaceIntent::RestoreMaximizedPane { tab_id } => {
                    if let Some(tab) = self.tabs.get_mut(tab_id) {
                        tab.maximized_pane_id = None;
                    }
                }
                WorkspaceIntent::SelectStackedPane {
                    tab_id,
                    split_id,
                    pane_id,
                } => {
                    if self.active_fixed_entry.is_none()
                        && self.active_tab_id == *tab_id
                        && let Some(tab) = self.tabs.get_mut(tab_id)
                        && tab.maximized_pane_id.is_none()
                        && tab.root.split_contains_pane(split_id, pane_id)
                    {
                        tab.stacked_selections
                            .insert(split_id.clone(), pane_id.clone());
                        self.focused_pane_id = Some(pane_id.clone());
                    }
                }
                WorkspaceIntent::CloseTab { tab_id } => {
                    let Some(removed_tab) = self.tabs.remove(tab_id) else {
                        return;
                    };
                    let removed_slot = self.remove_from_sections_with_slot(tab_id);
                    let was_active =
                        self.active_tab_id == *tab_id && self.active_fixed_entry.is_none();
                    let mut reopened_source_view = false;
                    let replacement_tab_id = if was_active {
                        match &removed_tab.kind {
                            TabKind::Split {
                                source_tab_id,
                                source_view_id,
                            } => {
                                if self.tabs.contains_key(source_tab_id) {
                                    Some(source_tab_id.clone())
                                } else {
                                    reopened_source_view = true;
                                    self.try_reopen_independent_tab(source_view_id)
                                }
                            }
                            TabKind::Independent { .. } => self
                                .first_available_tab_id()
                                .or_else(|| self.try_reopen_independent_tab(TAB_RECENT_IMPORTS)),
                        }
                    } else {
                        Some(self.active_tab_id.clone())
                    };
                    let Some(next_active_tab_id) = replacement_tab_id else {
                        if let Some((pin_state, pos)) = removed_slot {
                            let section = self.section_vec_mut(pin_state);
                            let idx = pos.min(section.len());
                            section.insert(idx, tab_id.clone());
                        }
                        self.tabs.insert(tab_id.clone(), removed_tab);
                        return;
                    };
                    let (pane_ids, view_session_ids, media_pane_ids) =
                        Self::collect_tab_resources(&removed_tab);
                    for id in media_pane_ids.iter().chain(&view_session_ids) {
                        self.children.remove(id, cx);
                    }
                    if self.active_tab_id == *tab_id {
                        self.children.leave(cx);
                    }
                    for pid in &media_pane_ids {
                        self.restored_pending_positions.remove(pid);
                    }

                    if let Some(audio_id) = &self.active_audio_pane_id
                        && media_pane_ids.contains(audio_id)
                    {
                        let prev = self.active_audio_pane_id.take();
                        cx.run(WorkspaceWork::StopAudioTrack {
                            pane_id: prev.clone().expect("some"),
                        });
                        cx.fact(WorkspaceFact::AudioOwnerChanged {
                            previous_pane_id: prev,
                            active_pane_id: None,
                        });
                    }

                    cx.run(WorkspaceWork::DrainTabResources {
                        tab_id: tab_id.clone(),
                        pane_ids,
                        view_session_ids,
                        media_pane_ids,
                    });

                    if was_active {
                        self.enter_tab(&next_active_tab_id, cx);
                    }
                    self.reconcile_split_preview(cx);

                    cx.fact(WorkspaceFact::TabClosed {
                        closed_tab_id: tab_id.clone(),
                        next_active_tab_id,
                        reopened_source_view,
                    });
                    self.persist_snapshot(cx);
                }
                WorkspaceIntent::CloseWorkspace => {
                    if let Some((tab_id, split_id, ratio)) = self.divider_debounce.flush(cx)
                        && let Some(tab) = self.tabs.get_mut(&tab_id)
                        && let Some(current) = tab.root.split_ratio_mut(&split_id)
                    {
                        *current = ratio;
                    }
                    if let Some((pane_id, zoom)) = self.zoom_debounce.flush(cx) {
                        self.pane_zooms.insert(pane_id, zoom);
                    }
                    self.split_preview = None;
                    // Save workspace first (with players paused on restart recovery), then drain all child sessions!
                    self.persist_snapshot(cx);
                    let mut all_panes = Vec::new();
                    let mut all_views = Vec::new();
                    let mut all_media = Vec::new();
                    for tab in self.tabs.values() {
                        let (p, v, m) = Self::collect_tab_resources(tab);
                        all_panes.extend(p);
                        all_views.extend(v);
                        all_media.extend(m);
                    }
                    self.children.leave(cx);
                    for (_, mut child) in std::mem::take(&mut self.children.openings) {
                        child.transition(None, cx);
                    }
                    if let Some(audio_id) = self.active_audio_pane_id.take() {
                        cx.run(WorkspaceWork::StopAudioTrack { pane_id: audio_id });
                    }
                    self.closed = true;
                    cx.run(WorkspaceWork::DrainAllSessions {
                        pane_ids: all_panes,
                        view_session_ids: all_views,
                        media_pane_ids: all_media,
                    });
                    cx.fact(WorkspaceFact::WorkspaceClosed);
                }
            },
            Input::Receive { id, reply } => match reply {
                WorkspaceReply::DirectiveCompleted {
                    kind,
                    target,
                    error,
                } => {
                    self.children.resumes.retire(*id);
                    self.children.audible.retire(*id);
                    if let Some(scope) = self.children.openings.get_mut(target) {
                        scope.retire(*id);
                    }
                    if let Some(error) = error {
                        cx.fact(WorkspaceFact::DirectiveFailed {
                            kind: *kind,
                            target: target.clone(),
                            error: error.clone(),
                        });
                    }
                }
                WorkspaceReply::DebounceTimerFired { slot } => match slot {
                    WorkspaceDebounceSlot::Divider => {
                        if let Some((tab_id, split_id, ratio)) =
                            self.divider_debounce.fire(*id, cx, |deadline| {
                                WorkspaceWork::DebounceTimer {
                                    slot: WorkspaceDebounceSlot::Divider,
                                    deadline: deadline.into(),
                                }
                            })
                        {
                            self.split_preview = None;
                            if let Some(tab) = self.tabs.get_mut(&tab_id)
                                && let Some(current) = tab.root.split_ratio_mut(&split_id)
                            {
                                *current = ratio;
                                self.persist_snapshot(cx);
                            }
                        }
                    }
                    WorkspaceDebounceSlot::Zoom => {
                        if let Some((pane_id, zoom)) =
                            self.zoom_debounce.fire(*id, cx, |deadline| {
                                WorkspaceWork::DebounceTimer {
                                    slot: WorkspaceDebounceSlot::Zoom,
                                    deadline: deadline.into(),
                                }
                            })
                        {
                            self.pane_zooms.insert(pane_id, zoom);
                            self.persist_snapshot(cx);
                        }
                    }
                },
                WorkspaceReply::Persisted => {
                    if self.active_persist_task == Some(*id) {
                        self.active_persist_task = None;
                        cx.fact(WorkspaceFact::WorkspacePersisted);
                    }
                }
                WorkspaceReply::PersistFailed { error } => {
                    if self.active_persist_task == Some(*id) {
                        self.active_persist_task = None;
                        cx.fact(WorkspaceFact::WorkspacePersistFailed {
                            error: error.clone(),
                        });
                    }
                }
                WorkspaceReply::TabDrained { .. } | WorkspaceReply::AllSessionsDrained => {}
            },
        }
    }
}
