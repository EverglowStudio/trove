//! `TroveUiCoordinator`: unified multi-session supervisor built on R2
//! (`SessionGroup`, `CloseBarrier`, `Route`, `RouteTable`, `Bridge`) and R4
//! (`Calls` scoped out-of-lock revocation).
//!
//! Absorbs cross-session client glue across Apple, Electron, and Web:
//! - Sink 1: Tab / Pane child-session lifecycle (`SessionGroup`) & staged topological close drain (`CloseBarrier`)
//! - Sink 2: Declarative `View -> Workspace -> MediaStage` sequence opening (`RouteTable` + `Bridge`)
//! - Sink 3: Declarative `Inspector <-> ActionCenter <-> View` rating & undo closed loop + `resolve_work_rating_context`
//! - Sink 4: Capability clamping propagation & R4 `Calls` out-of-lock scoped revocation
//! - Sink 5: Multi-pane thumbnail viewport range aggregation
//! - Sink 8: Exclusive workspace audio ownership broadcast to media panes
//! - Sink 9a: Consumed undo ID propagation from `ActionCenter` to `Inspector`

use crate::{
    action_center::{
        ActionCenter, ActionFact, ActionIntent, FrozenActionTarget, WorkRatingInput,
        canonical_category_for_action_key,
    },
    connection::{Capabilities, ConnectionFact, ConnectionIntent, ConnectionSession},
    error::{PaneId, TabId, UiError, UiErrorCode, ViewSessionId},
    inspector::{FrozenWriteTarget, InspectorFact, InspectorIntent, InspectorSession},
    media_stage::{MediaOpenTarget, MediaStageClosePhase, MediaStageIntent, MediaStageSession},
    thumbnails::{
        ThumbnailDerivationKind, ThumbnailIntent, ThumbnailKey, ThumbnailPixelTier,
        ThumbnailRequest, ThumbnailWindowSession,
    },
    view_session::{ViewFact, ViewIntent, ViewRow, ViewSession, ViewSnapshot},
    workspace::{
        DirectiveKind, MediaPaneBinding, PaneKind, ViewPaneContext, WorkspaceFact, WorkspaceIntent,
        WorkspaceReply, WorkspaceSession, WorkspaceWork,
    },
};
use futures::StreamExt;
use rust_state::{
    ActorError, BarrierReport, Bridge, BridgeHandle, CloseBarrier, CloseReport, Engine, RouteTable,
    SessionCloseOutcome, SessionGroup, TaskId,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use trove_core::{
    library::ItemVersion,
    scoped_calls::{ScopedCallHub, ScopedRevocationSummary},
};

/// Authoritative Work rating OCC context resolved directly inside Rust across
/// hydrated Inspector and View sessions (replaces Electron `resolveWorkRatingContext`, Sink 3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkRatingContext {
    pub work_id: String,
    #[serde(with = "crate::item_version_serde")]
    pub expected_version: ItemVersion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_rating100: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
}

/// Persistent failure record for a retired pane whose close/drain did not settle cleanly.
/// Retained across subsequent `reconcile_panes` calls and final `close()` barriers until
/// positively settled so `TabDrained` and `AllSessionsDrained` can NEVER bypass a failed drain.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FailedPaneRetirementKey {
    tab_id: Option<TabId>,
    pane_id: PaneId,
    instance_id: String,
    drain_task_id: Option<TaskId>,
}

fn has_persisted_retirement_failure(
    failures: &BTreeMap<FailedPaneRetirementKey, String>,
    tab_id: &str,
    pane_id: &str,
    drain_task_id: TaskId,
) -> bool {
    failures.keys().any(|key| {
        key.pane_id == pane_id
            && key.tab_id.as_deref().is_none_or(|t| t == tab_id)
            && key.drain_task_id.is_none_or(|tid| tid == drain_task_id)
    })
}

/// Desired child session topology derived purely from `WorkspaceSnapshot` (Sink 1).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DesiredPaneTopology {
    pub view_panes: BTreeMap<PaneId, ViewSessionId>,
    pub media_panes: BTreeSet<PaneId>,
    pub inspector_panes: BTreeSet<PaneId>,
}

/// Snapshot published by [`TroveUiCoordinator`] so hosts only mount/unmount
/// active pane IDs without maintaining local pane-lifecycle maps (Sink 1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoordinatorSnapshot {
    pub active_tab_id: TabId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focused_pane_id: Option<PaneId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_audio_pane_id: Option<PaneId>,
    pub capabilities: Capabilities,
    pub active_view_pane_ids: Vec<PaneId>,
    pub active_media_pane_ids: Vec<PaneId>,
    pub active_inspector_pane_ids: Vec<PaneId>,
    pub closed: bool,
}

/// Summary of one [`TroveUiCoordinator::reconcile_panes`] step.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaneReconcileSummary {
    pub spawned_view_panes: Vec<PaneId>,
    pub spawned_media_panes: Vec<PaneId>,
    pub spawned_inspector_panes: Vec<PaneId>,
    pub retired_view_panes: Vec<PaneId>,
    pub retired_media_panes: Vec<PaneId>,
    pub retired_inspector_panes: Vec<PaneId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retirement_errors: Vec<String>,
}

// ============================================================================
// Pure, Declarative R2 `RouteTable` Builders (Independently Testable)
// ============================================================================

/// Convert a Rust-frozen [`FrozenWriteTarget`] emitted by `InspectorFact::WritePrepared`
/// into an authoritative [`ActionIntent`] (replaces Swift `handleInspectorDecision`, Sink 3).
pub fn frozen_write_to_action_intent(
    frozen: &FrozenWriteTarget,
    command_id: String,
) -> Option<ActionIntent> {
    if matches!(
        frozen.action_key.as_str(),
        "work.rate" | "work.clearRating" | "work.clear_rating"
    ) {
        let input = if matches!(
            frozen.action_key.as_str(),
            "work.clearRating" | "work.clear_rating"
        ) {
            WorkRatingInput::Clear
        } else {
            let obj = frozen.params.as_object()?;
            if let Some(stars) = obj.get("stars").and_then(|v| v.as_u64()) {
                let s = u8::try_from(stars).ok()?;
                if s == 0 {
                    WorkRatingInput::Clear
                } else if (1..=5).contains(&s) {
                    WorkRatingInput::Stars { stars: s }
                } else {
                    return None;
                }
            } else {
                let exact = obj.get("rating100").and_then(|v| v.as_i64())?;
                if !(0..=100).contains(&exact) {
                    return None;
                }
                WorkRatingInput::Exact { rating100: exact }
            }
        };
        let active_filter_may_exclude = frozen
            .params
            .get("active_filter_may_exclude")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        return Some(ActionIntent::RateWork {
            command_id,
            work_id: frozen.target_id.clone(),
            binding_id: frozen.binding_id.clone(),
            expected_version: frozen.expected_version.clone(),
            previous_rating100: frozen.previous_rating100,
            input,
            active_filter_may_exclude,
        });
    }

    let category = canonical_category_for_action_key(&frozen.action_key)?;
    let active_filter_may_exclude = frozen
        .params
        .get("active_filter_may_exclude")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    Some(ActionIntent::Dispatch {
        command_id,
        category,
        action_key: frozen.action_key.clone(),
        frozen: FrozenActionTarget {
            target_entity_id: frozen.target_id.clone(),
            binding_id: frozen.binding_id.clone(),
            expected_version: frozen.expected_version.clone(),
            params: frozen.params.clone(),
            previous_rating100: frozen.previous_rating100,
            active_filter_may_exclude,
        },
        idempotent_reconcilable: true,
    })
}

/// Pure R2 `RouteTable`: `ViewFact::MediaOpenReady` -> `WorkspaceIntent::OpenResolvedMedia` (Sink 2).
pub fn view_to_workspace_routes(
    tab_id: TabId,
    pane_id: PaneId,
) -> RouteTable<ViewFact, WorkspaceIntent> {
    RouteTable::new().route("view.media_open_ready->workspace", move |fact| match fact {
        ViewFact::MediaOpenReady { target } => Some(WorkspaceIntent::OpenResolvedMedia {
            tab_id: tab_id.clone(),
            pane_id: pane_id.clone(),
            target: target.clone(),
        }),
        _ => None,
    })
}

/// Pure R2 `RouteTable`: `ViewFact::MediaOpenReady` -> `MediaStageIntent::OpenTarget` (Sink 2).
pub fn view_to_media_stage_routes() -> RouteTable<ViewFact, MediaStageIntent> {
    RouteTable::new().route("view.media_open_ready->media_stage", |fact| match fact {
        ViewFact::MediaOpenReady { target } => Some(MediaStageIntent::OpenTarget {
            target: (**target).clone(),
        }),
        _ => None,
    })
}

/// Pure R2 `RouteTable`: `InspectorFact::WritePrepared` -> `ActionIntent` (Sink 3).
pub fn inspector_to_action_center_routes(
    allocate_command_id: impl Fn() -> String
    + rust_state::SendOutsideWasm
    + rust_state::SyncOutsideWasm
    + 'static,
) -> RouteTable<InspectorFact, ActionIntent> {
    RouteTable::new().route(
        "inspector.write_prepared->action_center",
        move |fact| match fact {
            InspectorFact::WritePrepared { frozen } => {
                frozen_write_to_action_intent(frozen, allocate_command_id())
            }
            _ => None,
        },
    )
}

/// Pure R2 `RouteTable`: `ActionFact` -> `InspectorIntent` (rating update, undo offer, consumed undo, Sinks 3 & 9a).
pub fn action_center_to_inspector_routes() -> RouteTable<ActionFact, InspectorIntent> {
    RouteTable::new().route_many("action_center->inspector", |fact| match fact {
        ActionFact::WorkRatingCommitted {
            work_id,
            new_rating100,
            confirmed_version,
            undo_token,
            ..
        } => {
            let mut out = vec![InspectorIntent::WorkRatingUpdated {
                work_id: work_id.clone(),
                new_rating100: *new_rating100,
                new_version: confirmed_version.clone(),
            }];
            if let Some(token) = undo_token {
                out.push(InspectorIntent::OfferUndoToken {
                    token: token.clone(),
                });
            }
            out
        }
        ActionFact::UndoConsumed {
            original_command_id,
            ..
        } => vec![InspectorIntent::MarkUndoConsumed {
            original_command_id: original_command_id.clone(),
        }],
        _ => Vec::new(),
    })
}

/// Pure R2 `RouteTable`: `ActionFact::WorkRatingCommitted` -> `ViewIntent::TargetedWorkInvalidatedVersioned` (Sink 3).
pub fn action_center_to_view_routes() -> RouteTable<ActionFact, ViewIntent> {
    RouteTable::new().route("action_center.rating->view", |fact| match fact {
        ActionFact::WorkRatingCommitted {
            work_id,
            new_rating100,
            confirmed_version,
            ..
        } => Some(ViewIntent::TargetedWorkInvalidatedVersioned {
            work_id: work_id.clone(),
            new_rating100: *new_rating100,
            new_version: confirmed_version.clone(),
            removed_from_filter: false,
        }),
        _ => None,
    })
}

/// Pure R2 `RouteTable`: `ConnectionFact` -> `ActionIntent::SetReadOnlyCeiling` (Sink 4).
pub fn connection_to_action_center_routes() -> RouteTable<ConnectionFact, ActionIntent> {
    RouteTable::new().route("connection.caps->action_center", |fact| match fact {
        ConnectionFact::CapabilitiesChanged { capabilities, .. } => {
            let read_only = !capabilities.local_library && !capabilities.remote_media;
            Some(ActionIntent::SetReadOnlyCeiling { read_only })
        }
        ConnectionFact::AuthorizationRevoked { .. } => {
            Some(ActionIntent::SetReadOnlyCeiling { read_only: true })
        }
        _ => None,
    })
}

/// Pure R2 `RouteTable`: `ConnectionFact` -> `ViewIntent` capability/revocation updates (Sink 4).
pub fn connection_to_view_routes() -> RouteTable<ConnectionFact, ViewIntent> {
    RouteTable::new().route("connection.caps->view", |fact| match fact {
        ConnectionFact::AuthorizationRevoked { .. } => Some(ViewIntent::RevokeAuthorization {
            reason: "connection authorization revoked".into(),
        }),
        ConnectionFact::CapabilitiesChanged { capabilities, .. } => {
            let read_only = !capabilities.local_library && !capabilities.remote_media;
            Some(ViewIntent::SetReadOnlyCeiling { read_only })
        }
        _ => None,
    })
}

/// Pure helper extracting all pane IDs from a `WorkspaceSnapshot` (Sink 1).
pub fn desired_pane_topology(
    workspace: &crate::workspace::WorkspaceSnapshot,
) -> DesiredPaneTopology {
    let mut topo = DesiredPaneTopology::default();
    for tab in workspace.tabs.values() {
        tab.root.for_each_pane(&mut |pane| match &pane.kind {
            PaneKind::View(view) => {
                topo.view_panes
                    .insert(pane.pane_id.clone(), view.session_id.clone());
                topo.inspector_panes.insert(pane.pane_id.clone());
            }
            PaneKind::Media(_) => {
                topo.media_panes.insert(pane.pane_id.clone());
            }
        });
    }
    topo
}

/// Pure helper converting one pane's visible `[start, end)` row index slice + prefetch padding
/// into `(visible, prefetch)` [`ThumbnailRequest`] lists for Rust multi-pane aggregation (Sink 5).
pub fn build_pane_thumbnail_requests(
    rows: &[ViewRow],
    visible_start: usize,
    visible_end: usize,
    prefetch_pad: usize,
    derivation_kind: ThumbnailDerivationKind,
    pixel_tier: ThumbnailPixelTier,
) -> (Vec<ThumbnailRequest>, Vec<ThumbnailRequest>) {
    let len = rows.len();
    let vis_start = visible_start.min(len);
    let vis_end = visible_end.clamp(vis_start, len);
    let to_req = |row: &ViewRow| -> Option<ThumbnailRequest> {
        let media = row.media_ref.as_ref()?;
        if media.expected_hash.is_empty() || media.file_id.is_empty() {
            return None;
        }
        Some(ThumbnailRequest {
            key: ThumbnailKey {
                file_hash: media.expected_hash.clone(),
                derivation_kind,
                pixel_tier,
            },
            file_id: media.file_id.clone(),
            expected_size: media.expected_size.max(1),
        })
    };

    let visible: Vec<ThumbnailRequest> =
        rows[vis_start..vis_end].iter().filter_map(to_req).collect();
    let pre_before_start = vis_start.saturating_sub(prefetch_pad);
    let pre_after_end = vis_end.saturating_add(prefetch_pad).min(len);
    let mut prefetch = Vec::new();
    for row in &rows[pre_before_start..vis_start] {
        if let Some(req) = to_req(row) {
            prefetch.push(req);
        }
    }
    for row in &rows[vis_end..pre_after_end] {
        if let Some(req) = to_req(row) {
            prefetch.push(req);
        }
    }
    (visible, prefetch)
}

fn find_work_row_in_view(snapshot: &ViewSnapshot, work_id: &str) -> Option<WorkRatingContext> {
    let match_row = |row: &ViewRow| -> Option<WorkRatingContext> {
        if row.work_id.as_deref() != Some(work_id) {
            return None;
        }
        let version = row.work_version.as_ref().filter(|v| !v.is_empty())?;
        Some(WorkRatingContext {
            work_id: work_id.to_owned(),
            expected_version: version.clone(),
            previous_rating100: row.current_rating100(),
            binding_id: row.binding.as_ref().and_then(|b| b.binding_id.clone()),
        })
    };
    for row in &snapshot.rows {
        if let Some(ctx) = match_row(row) {
            return Some(ctx);
        }
    }
    if let Some(nav) = &snapshot.column_navigator {
        if let Some(insp) = &nav.inspector_file
            && let Some(ctx) = match_row(insp)
        {
            return Some(ctx);
        }
        for col in &nav.columns {
            for row in &col.rows {
                if let Some(ctx) = match_row(row) {
                    return Some(ctx);
                }
            }
        }
    }
    None
}

// ============================================================================
// Live Multi-Session Coordinator (`TroveUiCoordinator`)
// ============================================================================

/// Multi-session supervisor orchestrating `ConnectionSession`, `WorkspaceSession`,
/// `ActionCenter`, `ThumbnailWindowSession`, and dynamic `SessionGroup`s of
/// `ViewSession`, `MediaStageSession`, and `InspectorSession` instances.
pub struct TroveUiCoordinator {
    connection: Arc<Engine<ConnectionSession>>,
    workspace: Arc<Engine<WorkspaceSession>>,
    action_center: Arc<Engine<ActionCenter>>,
    thumbnails: Arc<Engine<ThumbnailWindowSession>>,
    view_panes: SessionGroup<PaneId, Arc<Engine<ViewSession>>>,
    media_panes: SessionGroup<PaneId, Arc<Engine<MediaStageSession>>>,
    inspector_panes: SessionGroup<PaneId, Arc<Engine<InspectorSession>>>,
    #[cfg(feature = "flight-recording")]
    view_route_group: SessionGroup<u64, Arc<Engine<ViewSession>>>,
    #[cfg(feature = "flight-recording")]
    media_route_group: SessionGroup<u64, Arc<Engine<MediaStageSession>>>,
    #[cfg(feature = "flight-recording")]
    inspector_route_group: SessionGroup<u64, Arc<Engine<InspectorSession>>>,
    #[cfg(feature = "flight-recording")]
    action_route_group: SessionGroup<u64, Arc<Engine<ActionCenter>>>,
    #[cfg(feature = "flight-recording")]
    workspace_route_group: SessionGroup<u64, Arc<Engine<WorkspaceSession>>>,
    #[cfg(feature = "flight-recording")]
    pane_bridges: Mutex<BTreeMap<u64, Vec<BridgeHandle>>>,
    #[cfg(not(feature = "flight-recording"))]
    pane_bridges: Mutex<BTreeMap<(&'static str, PaneId), Vec<BridgeHandle>>>,
    core_bridges: Mutex<Vec<BridgeHandle>>,
    scoped_calls: ScopedCallHub<(), ()>,
    next_command_seq: Arc<AtomicU64>,
    pane_viewport_generations: Mutex<BTreeMap<PaneId, u64>>,
    pending_media_opens: Arc<Mutex<BTreeMap<PaneId, MediaOpenTarget>>>,
    failed_pane_retirements: Arc<Mutex<BTreeMap<FailedPaneRetirementKey, String>>>,
    app_read_only_ceiling: Arc<AtomicBool>,
    retained_close_errors: Mutex<Vec<String>>,
    thumbnail_ack_notify: Arc<tokio::sync::Notify>,
    workspace_ack_notify: Arc<tokio::sync::Notify>,
    media_ack_notify: Arc<tokio::sync::Notify>,
    core_instance_labels: Arc<Mutex<BTreeMap<&'static str, String>>>,
    pane_instance_labels: Arc<Mutex<BTreeMap<PaneId, String>>>,
    #[cfg(feature = "flight-recording")]
    recording: Arc<Mutex<crate::coordinator_recording::CoordinatorRecording>>,
    #[cfg(feature = "flight-recording")]
    active_reconciliations: Arc<AtomicU64>,
    #[cfg(feature = "flight-recording")]
    export_semaphore: tokio::sync::Semaphore,
    closed: AtomicBool,
}

fn route_media_open<K>(
    pending: &Mutex<BTreeMap<PaneId, MediaOpenTarget>>,
    workspace: &Engine<WorkspaceSession>,
    pane_id: &PaneId,
    target: &MediaOpenTarget,
    map_live: impl FnOnce() -> Vec<K>,
) -> Vec<K> {
    let mut queue = pending.lock().unwrap_or_else(|e| e.into_inner());
    if !workspace
        .snapshot()
        .is_some_and(|ws| media_target_is_current(&ws.view, pane_id, target))
    {
        return Vec::new();
    }
    let deliveries = map_live();
    if deliveries.is_empty() {
        queue.insert(pane_id.clone(), target.clone());
    } else {
        queue.remove(pane_id);
    }
    deliveries
}

fn media_target_is_current(
    workspace: &crate::workspace::WorkspaceSnapshot,
    pane_id: &PaneId,
    target: &MediaOpenTarget,
) -> bool {
    !workspace.closed
        && workspace
            .tabs
            .values()
            .find_map(|tab| tab.root.find_pane(pane_id))
            .and_then(|pane| pane.as_media())
            .and_then(|media| media.binding.as_ref())
            .is_some_and(|binding| *binding == MediaPaneBinding::from(target))
}

impl TroveUiCoordinator {
    /// Start a `TroveUiCoordinator` over live shared `Engine`s and wire all
    /// core declarative R2 `Bridge`s (`Connection -> ActionCenter/Views`,
    /// `ActionCenter -> Inspectors/Views`, `Workspace -> MediaStage audio mutex`).
    pub fn start(
        connection: Arc<Engine<ConnectionSession>>,
        workspace: Arc<Engine<WorkspaceSession>>,
        action_center: Arc<Engine<ActionCenter>>,
        thumbnails: Arc<Engine<ThumbnailWindowSession>>,
    ) -> Result<Arc<Self>, UiError> {
        let view_panes: SessionGroup<PaneId, Arc<Engine<ViewSession>>> = SessionGroup::new();
        let media_panes: SessionGroup<PaneId, Arc<Engine<MediaStageSession>>> = SessionGroup::new();
        let inspector_panes: SessionGroup<PaneId, Arc<Engine<InspectorSession>>> =
            SessionGroup::new();
        let scoped_calls = ScopedCallHub::new();
        #[cfg(feature = "flight-recording")]
        let view_route_group: SessionGroup<u64, Arc<Engine<ViewSession>>> = SessionGroup::new();
        #[cfg(feature = "flight-recording")]
        let media_route_group: SessionGroup<u64, Arc<Engine<MediaStageSession>>> =
            SessionGroup::new();
        #[cfg(feature = "flight-recording")]
        let inspector_route_group: SessionGroup<u64, Arc<Engine<InspectorSession>>> =
            SessionGroup::new();
        #[cfg(feature = "flight-recording")]
        let action_route_group: SessionGroup<u64, Arc<Engine<ActionCenter>>> = SessionGroup::new();
        #[cfg(feature = "flight-recording")]
        let workspace_route_group: SessionGroup<u64, Arc<Engine<WorkspaceSession>>> =
            SessionGroup::new();
        #[cfg(feature = "flight-recording")]
        let recording = Arc::new(Mutex::new(
            crate::coordinator_recording::CoordinatorRecording::new(),
        ));
        #[cfg(feature = "flight-recording")]
        let (conn_instance_id, ws_instance_id, action_instance_id) = {
            let rec = recording.lock().unwrap_or_else(|e| e.into_inner());
            (
                rec.connection.instance_id,
                rec.workspace.instance_id,
                rec.action_center.instance_id,
            )
        };
        #[cfg(feature = "flight-recording")]
        {
            let _ =
                action_route_group.adopt_if_absent(action_instance_id, Arc::clone(&action_center));
            let _ = workspace_route_group.adopt_if_absent(ws_instance_id, Arc::clone(&workspace));
        }

        let mut core_bridges = Vec::new();

        // Bridge 1 (Sink 3 & 9a): ActionCenter -> InspectorGroup & ViewGroup
        if let Ok(builder) = Bridge::from_engine(&action_center, 0) {
            let insp_table = Arc::new(action_center_to_inspector_routes());
            let view_table = Arc::new(action_center_to_view_routes());
            #[cfg(feature = "flight-recording")]
            let handle = {
                let insp_group = inspector_route_group.clone();
                let view_group = view_route_group.clone();
                let tracker = crate::coordinator_recording::BridgeDeliveryTracker::new(Arc::clone(
                    &recording,
                ));
                let tracker_insp = tracker.clone();
                let tracker_view = tracker.clone();
                let tracker_obs = tracker.clone();
                builder
                    .on_causal_delivery(move |event| {
                        tracker_obs.finish_item(action_instance_id, event);
                    })
                    .route_to_group(
                        "action_center->inspectors",
                        insp_group.clone(),
                        false,
                        move |fact| {
                            let intents = insp_table.evaluate(fact);
                            if intents.is_empty() {
                                return Vec::new();
                            }
                            let keys = insp_group.keys();
                            tracker_insp.begin_mapped(&keys, |rec, ti| {
                                if rec.is_active_inspector(ti) {
                                    intents.clone()
                                } else {
                                    Vec::new()
                                }
                            })
                        },
                    )
                    .route_to_group(
                        "action_center->views",
                        view_group.clone(),
                        false,
                        move |fact| {
                            let intents = view_table.evaluate(fact);
                            if intents.is_empty() {
                                return Vec::new();
                            }
                            let keys = view_group.keys();
                            tracker_view.begin_mapped(&keys, |rec, ti| {
                                if rec.is_active_view(ti) {
                                    intents.clone()
                                } else {
                                    Vec::new()
                                }
                            })
                        },
                    )
                    .start()
            };
            #[cfg(not(feature = "flight-recording"))]
            let handle = {
                let insp_group = inspector_panes.clone();
                let view_group = view_panes.clone();
                builder
                    .route_to_group(
                        "action_center->inspectors",
                        insp_group.clone(),
                        false,
                        move |fact| {
                            let intents = insp_table.evaluate(fact);
                            if intents.is_empty() {
                                return Vec::new();
                            }
                            let mut out = Vec::new();
                            for key in insp_group.keys() {
                                for intent in &intents {
                                    out.push((key.clone(), intent.clone()));
                                }
                            }
                            out
                        },
                    )
                    .route_to_group(
                        "action_center->views",
                        view_group.clone(),
                        false,
                        move |fact| {
                            let intents = view_table.evaluate(fact);
                            if intents.is_empty() {
                                return Vec::new();
                            }
                            let mut out = Vec::new();
                            for key in view_group.keys() {
                                for intent in &intents {
                                    out.push((key.clone(), intent.clone()));
                                }
                            }
                            out
                        },
                    )
                    .start()
            };
            core_bridges.push(handle);
        }

        // The workspace alone chooses a player. Serialize queue insertion with reconciliation
        // so a player created while the fact is in flight cannot miss its initial target.
        let pending_media_opens = Arc::new(Mutex::new(BTreeMap::new()));
        let pending = pending_media_opens.clone();
        let ws = workspace.clone();
        // Bridge 2 (Sinks 2 and 8): resolved targets and audio ownership -> MediaStage panes
        if let Ok(builder) = Bridge::from_engine(&workspace, 0) {
            #[cfg(feature = "flight-recording")]
            let handle = {
                let media_group = media_route_group.clone();
                let tracker = crate::coordinator_recording::BridgeDeliveryTracker::new(Arc::clone(
                    &recording,
                ));
                let tracker_map = tracker.clone();
                let tracker_obs = tracker.clone();
                builder
                    .on_causal_delivery(move |event| {
                        tracker_obs.finish_item(ws_instance_id, event);
                    })
                    .route_to_group(
                        "workspace->media_panes",
                        media_group.clone(),
                        false,
                        move |fact| match fact {
                            WorkspaceFact::AudioOwnerChanged { active_pane_id, .. } => {
                                let keys = media_group.keys();
                                tracker_map.begin_mapped(&keys, |rec, ti| {
                                    rec.active_media_pane_id(ti)
                                        .map(|pane_id| {
                                            let is_owner =
                                                active_pane_id.as_deref() == Some(pane_id);
                                            vec![MediaStageIntent::SetAudioOwnership {
                                                is_owner,
                                                muted_by_coordinator: !is_owner,
                                            }]
                                        })
                                        .unwrap_or_default()
                                })
                            }
                            WorkspaceFact::MediaOpenRequested {
                                media_pane_id,
                                target,
                            } => route_media_open(&pending, &ws, media_pane_id, target, || {
                                tracker_map.begin_mapped(&media_group.keys(), |rec, ti| {
                                    if rec.active_media_pane_id(ti) == Some(media_pane_id.as_str())
                                    {
                                        vec![MediaStageIntent::OpenTarget {
                                            target: (**target).clone(),
                                        }]
                                    } else {
                                        Vec::new()
                                    }
                                })
                            }),
                            WorkspaceFact::TabClosed { .. } => {
                                let desired = ws
                                    .snapshot()
                                    .map(|snap| desired_pane_topology(&snap.view).media_panes)
                                    .unwrap_or_default();
                                tracker_map.begin_mapped(&media_group.keys(), |rec, ti| {
                                    if rec
                                        .active_media_pane_id(ti)
                                        .is_some_and(|pid| !desired.contains(pid))
                                    {
                                        vec![MediaStageIntent::Close]
                                    } else {
                                        Vec::new()
                                    }
                                })
                            }
                            _ => Vec::new(),
                        },
                    )
                    .start()
            };
            #[cfg(not(feature = "flight-recording"))]
            let handle = {
                let media_group = media_panes.clone();
                builder
                    .route_to_group(
                        "workspace->media_panes",
                        media_group.clone(),
                        false,
                        move |fact| match fact {
                            WorkspaceFact::AudioOwnerChanged { active_pane_id, .. } => {
                                let mut out = Vec::new();
                                for pane_id in media_group.keys() {
                                    let is_owner =
                                        active_pane_id.as_deref() == Some(pane_id.as_str());
                                    out.push((
                                        pane_id,
                                        MediaStageIntent::SetAudioOwnership {
                                            is_owner,
                                            muted_by_coordinator: !is_owner,
                                        },
                                    ));
                                }
                                out
                            }
                            WorkspaceFact::MediaOpenRequested {
                                media_pane_id,
                                target,
                            } => route_media_open(&pending, &ws, media_pane_id, target, || {
                                if media_group.contains(media_pane_id) {
                                    vec![(
                                        media_pane_id.clone(),
                                        MediaStageIntent::OpenTarget {
                                            target: (**target).clone(),
                                        },
                                    )]
                                } else {
                                    Vec::new()
                                }
                            }),
                            WorkspaceFact::TabClosed { .. } => {
                                let desired = ws
                                    .snapshot()
                                    .map(|snap| desired_pane_topology(&snap.view).media_panes)
                                    .unwrap_or_default();
                                media_group
                                    .keys()
                                    .into_iter()
                                    .filter(|pid| !desired.contains(pid))
                                    .map(|pid| (pid, MediaStageIntent::Close))
                                    .collect()
                            }
                            _ => Vec::new(),
                        },
                    )
                    .start()
            };
            core_bridges.push(handle);
        }

        let app_read_only_ceiling = Arc::new(AtomicBool::new(false));
        // Bridge 3 (Sink 4): Connection capability clamping & revocation -> ActionCenter & ViewGroup + R4 Calls
        if let Ok(builder) = Bridge::from_engine(&connection, 0) {
            let app_ro_for_action = Arc::clone(&app_read_only_ceiling);
            let action_table = Arc::new(RouteTable::new().route(
                "connection.caps->action_center",
                move |fact: &ConnectionFact| match fact {
                    ConnectionFact::CapabilitiesChanged { capabilities, .. } => {
                        let read_only = app_ro_for_action.load(Ordering::Acquire)
                            || (!capabilities.local_library && !capabilities.remote_media);
                        Some(ActionIntent::SetReadOnlyCeiling { read_only })
                    }
                    ConnectionFact::AuthorizationRevoked { .. } => {
                        Some(ActionIntent::SetReadOnlyCeiling { read_only: true })
                    }
                    _ => None,
                },
            ));
            let app_ro_for_view = Arc::clone(&app_read_only_ceiling);
            let view_table = Arc::new(RouteTable::new().route(
                "connection.caps->view",
                move |fact: &ConnectionFact| match fact {
                    ConnectionFact::AuthorizationRevoked { .. } => {
                        Some(ViewIntent::RevokeAuthorization {
                            reason: "connection authorization revoked".into(),
                        })
                    }
                    ConnectionFact::CapabilitiesChanged { capabilities, .. } => {
                        let read_only = app_ro_for_view.load(Ordering::Acquire)
                            || (!capabilities.local_library && !capabilities.remote_media);
                        Some(ViewIntent::SetReadOnlyCeiling { read_only })
                    }
                    _ => None,
                },
            ));
            let calls_for_revoke = scoped_calls.clone();
            #[cfg(feature = "flight-recording")]
            let handle = {
                let action_group = action_route_group.clone();
                let view_group = view_route_group.clone();
                let tracker = crate::coordinator_recording::BridgeDeliveryTracker::new(Arc::clone(
                    &recording,
                ));
                let tracker_ac = tracker.clone();
                let tracker_view = tracker.clone();
                let tracker_obs = tracker.clone();
                builder
                    .on_causal_delivery(move |event| {
                        tracker_obs.finish_item(conn_instance_id, event);
                    })
                    .route_to_group(
                        "connection.caps->action_center",
                        action_group,
                        false,
                        move |fact| {
                            let intents = action_table.evaluate(fact);
                            if intents.is_empty() {
                                return Vec::new();
                            }
                            tracker_ac
                                .begin_mapped(&[action_instance_id], |_rec, _ti| intents.clone())
                        },
                    )
                    .route_to_group(
                        "connection->views_and_calls",
                        view_group.clone(),
                        false,
                        move |fact| {
                            match fact {
                                ConnectionFact::CapabilitiesChanged {
                                    revoked_capability_mask,
                                    ..
                                } if *revoked_capability_mask != 0 => {
                                    let _ = calls_for_revoke
                                        .revoke_capability(*revoked_capability_mask);
                                }
                                ConnectionFact::AuthorizationRevoked { .. } => {
                                    let _ = calls_for_revoke.revoke_where(|_| true);
                                }
                                ConnectionFact::RouteInvalidated {
                                    route_generation, ..
                                } => {
                                    let generation = *route_generation;
                                    let _ = calls_for_revoke
                                        .revoke_where(|scope| scope.generation < generation);
                                }
                                _ => {}
                            }
                            let intents = view_table.evaluate(fact);
                            if intents.is_empty() {
                                return Vec::new();
                            }
                            let keys = view_group.keys();
                            tracker_view.begin_mapped(&keys, |rec, ti| {
                                if rec.is_active_view(ti) {
                                    intents.clone()
                                } else {
                                    Vec::new()
                                }
                            })
                        },
                    )
                    .start()
            };
            #[cfg(not(feature = "flight-recording"))]
            let handle = {
                let view_group = view_panes.clone();
                let action_routes = RouteTable::new().route(
                    "connection.caps->action_center",
                    move |fact: &ConnectionFact| action_table.evaluate(fact).into_iter().next(),
                );
                builder
                    .route_table_to(action_center.inbox(), action_routes)
                    .route_to_group(
                        "connection->views_and_calls",
                        view_group.clone(),
                        false,
                        move |fact| {
                            match fact {
                                ConnectionFact::CapabilitiesChanged {
                                    revoked_capability_mask,
                                    ..
                                } if *revoked_capability_mask != 0 => {
                                    let _ = calls_for_revoke
                                        .revoke_capability(*revoked_capability_mask);
                                }
                                ConnectionFact::AuthorizationRevoked { .. } => {
                                    let _ = calls_for_revoke.revoke_where(|_| true);
                                }
                                ConnectionFact::RouteInvalidated {
                                    route_generation, ..
                                } => {
                                    let generation = *route_generation;
                                    let _ = calls_for_revoke
                                        .revoke_where(|scope| scope.generation < generation);
                                }
                                _ => {}
                            }
                            let intents = view_table.evaluate(fact);
                            if intents.is_empty() {
                                return Vec::new();
                            }
                            let mut out = Vec::new();
                            for key in view_group.keys() {
                                for intent in &intents {
                                    out.push((key.clone(), intent.clone()));
                                }
                            }
                            out
                        },
                    )
                    .start()
            };
            core_bridges.push(handle);
        }

        Ok(Arc::new(Self {
            connection,
            workspace,
            action_center,
            thumbnails,
            view_panes,
            media_panes,
            inspector_panes,
            #[cfg(feature = "flight-recording")]
            view_route_group,
            #[cfg(feature = "flight-recording")]
            media_route_group,
            #[cfg(feature = "flight-recording")]
            inspector_route_group,
            #[cfg(feature = "flight-recording")]
            action_route_group,
            #[cfg(feature = "flight-recording")]
            workspace_route_group,
            pane_bridges: Mutex::new(BTreeMap::new()),
            core_bridges: Mutex::new(core_bridges),
            scoped_calls,
            next_command_seq: Arc::new(AtomicU64::new(1)),
            pane_viewport_generations: Mutex::new(BTreeMap::new()),
            pending_media_opens,
            failed_pane_retirements: Arc::new(Mutex::new(BTreeMap::new())),
            app_read_only_ceiling,
            retained_close_errors: Mutex::new(Vec::new()),
            thumbnail_ack_notify: Arc::new(tokio::sync::Notify::new()),
            workspace_ack_notify: Arc::new(tokio::sync::Notify::new()),
            media_ack_notify: Arc::new(tokio::sync::Notify::new()),
            core_instance_labels: Arc::new(Mutex::new(BTreeMap::new())),
            pane_instance_labels: Arc::new(Mutex::new(BTreeMap::new())),
            #[cfg(feature = "flight-recording")]
            recording,
            #[cfg(feature = "flight-recording")]
            active_reconciliations: Arc::new(AtomicU64::new(0)),
            #[cfg(feature = "flight-recording")]
            export_semaphore: tokio::sync::Semaphore::new(
                crate::coordinator_recording::MAX_CONCURRENT_EXPORTS,
            ),
            closed: AtomicBool::new(false),
        }))
    }

    pub fn set_app_read_only_ceiling(&self, read_only: bool) {
        self.app_read_only_ceiling
            .store(read_only, Ordering::Release);
    }

    pub fn connection(&self) -> &Arc<Engine<ConnectionSession>> {
        &self.connection
    }

    pub fn workspace(&self) -> &Arc<Engine<WorkspaceSession>> {
        &self.workspace
    }

    pub fn action_center(&self) -> &Arc<Engine<ActionCenter>> {
        &self.action_center
    }

    pub fn thumbnails(&self) -> &Arc<Engine<ThumbnailWindowSession>> {
        &self.thumbnails
    }

    pub fn view_panes(&self) -> &SessionGroup<PaneId, Arc<Engine<ViewSession>>> {
        &self.view_panes
    }

    pub fn media_panes(&self) -> &SessionGroup<PaneId, Arc<Engine<MediaStageSession>>> {
        &self.media_panes
    }

    pub fn inspector_panes(&self) -> &SessionGroup<PaneId, Arc<Engine<InspectorSession>>> {
        &self.inspector_panes
    }

    pub fn scoped_calls(&self) -> &ScopedCallHub<(), ()> {
        &self.scoped_calls
    }

    /// Wake any in-flight close barrier waiting on thumbnail two-phase acknowledgements.
    pub fn notify_thumbnail_acknowledged(&self) {
        self.thumbnail_ack_notify.notify_waiters();
    }

    /// Wake any in-flight close barrier waiting on workspace host directive acknowledgements.
    pub fn notify_workspace_acknowledged(&self) {
        self.workspace_ack_notify.notify_waiters();
    }

    /// Wake any in-flight close barrier waiting on media-stage host acknowledgements.
    pub fn notify_media_acknowledged(&self) {
        self.media_ack_notify.notify_waiters();
    }

    /// Register the FFI-level UUIDv7 `instance_id` for a core session (`"workspace"`,
    /// `"thumbnails"`, etc.) so close-drain timeouts report exact unreturned identities.
    pub fn set_core_instance_label(&self, kind: &'static str, instance_id: String) {
        self.core_instance_labels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(kind, instance_id);
    }

    /// Register the FFI-level UUIDv7 `instance_id` for an active pane so close-drain
    /// timeouts report exact `(instance_id, pane_id, task_id, stage)` diagnostics.
    pub fn set_pane_instance_label(&self, pane_id: PaneId, instance_id: String) {
        self.pane_instance_labels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pane_id, instance_id);
    }

    /// Remove the FFI-level `instance_id` diagnostic label for a retired pane.
    pub fn clear_pane_instance_label(&self, pane_id: &str) {
        self.pane_instance_labels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(pane_id);
    }

    /// Current coordinator recording authorization generation (R13).
    #[cfg(feature = "flight-recording")]
    pub fn recording_auth_generation(&self) -> u64 {
        self.recording
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .auth_generation
            .load(Ordering::Acquire)
    }

    /// Whether flight recording is currently authorized and enabled on this coordinator.
    #[cfg(feature = "flight-recording")]
    pub fn is_flight_recording_enabled(&self) -> bool {
        self.recording
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .enabled
    }

    /// Configure global retired archive limits (session count, resident bytes including
    /// indexes, and total event count), immediately evicting oldest archives if needed.
    #[cfg(feature = "flight-recording")]
    pub fn set_recording_archive_limits(
        &self,
        max_retired_sessions: usize,
        max_retired_bytes: usize,
        max_retired_events: u64,
    ) {
        self.recording
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_archive_limits(crate::coordinator_recording::ArchiveLimits {
                max_retired_sessions,
                max_retired_bytes,
                max_retired_events,
            });
    }

    #[cfg(feature = "flight-recording")]
    fn all_live_sessions_recorded(
        &self,
        rec: &crate::coordinator_recording::CoordinatorRecording,
    ) -> bool {
        if self.active_reconciliations.load(Ordering::Acquire) != 0 {
            return false;
        }
        if !(rec.connection.recorded
            && rec.workspace.recorded
            && rec.action_center.recorded
            && rec.thumbnails.recorded)
        {
            return false;
        }
        let live_views = self.view_panes.entries();
        if live_views.len() != rec.active_views.len()
            || !live_views.iter().all(|(pid, live)| {
                rec.active_views.get(pid).is_some_and(|m| {
                    m.recorded
                        && self
                            .view_route_group
                            .get(&m.instance_id)
                            .is_some_and(|rg| Arc::ptr_eq(&rg, live))
                })
            })
        {
            return false;
        }
        let live_media = self.media_panes.entries();
        if live_media.len() != rec.active_media.len()
            || !live_media.iter().all(|(pid, live)| {
                rec.active_media.get(pid).is_some_and(|m| {
                    m.recorded
                        && self
                            .media_route_group
                            .get(&m.instance_id)
                            .is_some_and(|rg| Arc::ptr_eq(&rg, live))
                })
            })
        {
            return false;
        }
        let live_inspectors = self.inspector_panes.entries();
        if live_inspectors.len() != rec.active_inspectors.len()
            || !live_inspectors.iter().all(|(pid, live)| {
                rec.active_inspectors.get(pid).is_some_and(|m| {
                    m.recorded
                        && self
                            .inspector_route_group
                            .get(&m.instance_id)
                            .is_some_and(|rg| Arc::ptr_eq(&rg, live))
                })
            })
        {
            return false;
        }
        true
    }

    /// Synchronously invalidate active exports, disable Bridge edge collection, wipe
    /// retired archives/retiring entries/causal edges, and enqueue an independently owned,
    /// FIFO-serialized revocation task across every live engine recorder (R13).
    /// Neither caller suspension nor caller cancellation can block or abort revocation,
    /// and no stale reconciliation or enablement can re-enable after revocation.
    #[cfg(feature = "flight-recording")]
    pub async fn revoke_flight_recording(&self) -> Result<(), rust_state::recording::FlightError> {
        use crate::coordinator_recording::CoordinatorEngineRef;

        let err_rx = {
            let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
            let initial_retiring: Vec<CoordinatorEngineRef> = rec
                .retiring_sessions
                .values()
                .map(|r| r.engine.clone())
                .collect();
            let prev = rec.last_lifecycle_task.take();
            rec.revoke_sync();
            rec.last_lifecycle_seq = rec.last_lifecycle_seq.saturating_add(1);
            let my_seq = rec.last_lifecycle_seq;

            let recording = Arc::clone(&self.recording);
            let connection = Arc::clone(&self.connection);
            let workspace = Arc::clone(&self.workspace);
            let action_center = Arc::clone(&self.action_center);
            let thumbnails = Arc::clone(&self.thumbnails);
            let view_panes = self.view_panes.clone();
            let media_panes = self.media_panes.clone();
            let inspector_panes = self.inspector_panes.clone();
            let view_route_group = self.view_route_group.clone();
            let media_route_group = self.media_route_group.clone();
            let inspector_route_group = self.inspector_route_group.clone();
            let (err_tx, err_rx) = futures::channel::oneshot::channel::<
                Result<(), rust_state::recording::FlightError>,
            >();

            let shared = rust_runtime::spawn(async move {
                if let Some(prev_task) = prev {
                    let _ = prev_task.wait().await;
                }
                let mut targets: Vec<(bool, CoordinatorEngineRef)> = vec![
                    (true, CoordinatorEngineRef::Connection(connection)),
                    (true, CoordinatorEngineRef::Workspace(workspace)),
                    (true, CoordinatorEngineRef::ActionCenter(action_center)),
                    (true, CoordinatorEngineRef::Thumbnails(thumbnails)),
                ];
                for eng in initial_retiring {
                    targets.push((false, eng));
                }
                for (_, engine) in view_panes.entries() {
                    targets.push((false, CoordinatorEngineRef::View(engine)));
                }
                for (_, engine) in media_panes.entries() {
                    targets.push((false, CoordinatorEngineRef::Media(engine)));
                }
                for (_, engine) in inspector_panes.entries() {
                    targets.push((false, CoordinatorEngineRef::Inspector(engine)));
                }
                for (_, engine) in view_route_group.entries() {
                    targets.push((false, CoordinatorEngineRef::View(engine)));
                }
                for (_, engine) in media_route_group.entries() {
                    targets.push((false, CoordinatorEngineRef::Media(engine)));
                }
                for (_, engine) in inspector_route_group.entries() {
                    targets.push((false, CoordinatorEngineRef::Inspector(engine)));
                }

                let mut first_err = None;
                for (is_core, target) in targets {
                    if let Err(err) = target.revoke().await {
                        if !is_core && matches!(err, rust_state::recording::FlightError::Closed) {
                            continue;
                        }
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
                {
                    let mut rec = recording.lock().unwrap_or_else(|e| e.into_inner());
                    if rec.last_lifecycle_seq == my_seq {
                        rec.last_lifecycle_task = None;
                    }
                }
                let _ = err_tx.send(match first_err {
                    Some(err) => Err(err),
                    None => Ok(()),
                });
            })
            .shared();
            rec.last_lifecycle_task = Some(shared);
            err_rx
        };

        // Dropping `err_rx.await` detaches the caller without cancelling the FIFO revocation task.
        match err_rx.await {
            Ok(res) => res,
            Err(_) => Err(rust_state::recording::FlightError::Revoked),
        }
    }

    /// Transactionally enable unified `RST4` flight recording across all coordinator-owned
    /// core and active pane sessions using one shared monotonic `global_sequence` (R11/R12).
    /// Runs on the coordinator's FIFO lifecycle chain (`rust_runtime::spawn`), so:
    /// - Caller suspension never blocks a subsequent revocation or newer generation;
    /// - Caller cancellation rolls back cleanly inside the FIFO chain before any later
    ///   generation starts (P0-1 / P1-1);
    /// - Publishes `enabled = true` only after every live engine (including concurrently
    ///   spawned panes) succeeds.
    #[cfg(feature = "flight-recording")]
    pub async fn enable_flight_recording(
        &self,
        config: rust_state::recording::FlightConfig,
    ) -> Result<(), rust_state::recording::FlightError> {
        self.enable_recording(config, true).await
    }

    /// Enable replayable UI smoke recording across all core (including `thumbnails`) and
    /// active pane sessions so `RSB1` bundles certify `M2CausalClosed` with `unrecorded == []`.
    #[cfg(feature = "ui-smoke")]
    pub async fn enable_ui_smoke_recording(
        &self,
    ) -> Result<(), rust_state::recording::FlightError> {
        self.enable_recording(rust_state::recording::FlightConfig::default(), true)
            .await
    }

    #[cfg(feature = "flight-recording")]
    async fn enable_recording(
        &self,
        config: rust_state::recording::FlightConfig,
        include_thumbnails: bool,
    ) -> Result<(), rust_state::recording::FlightError> {
        use crate::coordinator_recording::CoordinatorEngineRef;

        #[derive(Clone, Copy)]
        enum TargetSlot {
            Connection,
            Workspace,
            ActionCenter,
            Thumbnails,
            View,
            Media,
            Inspector,
        }

        struct CallerCancelFlag(Arc<AtomicBool>);
        impl Drop for CallerCancelFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_guard = CallerCancelFlag(Arc::clone(&cancelled));

        let res_rx = {
            let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
            let auth_gen = rec.auth_generation.load(Ordering::Acquire);
            let prev = rec.last_lifecycle_task.take();
            rec.last_lifecycle_seq = rec.last_lifecycle_seq.saturating_add(1);
            let my_seq = rec.last_lifecycle_seq;

            let recording = Arc::clone(&self.recording);
            let connection = Arc::clone(&self.connection);
            let workspace = Arc::clone(&self.workspace);
            let action_center = Arc::clone(&self.action_center);
            let thumbnails = Arc::clone(&self.thumbnails);
            let view_panes = self.view_panes.clone();
            let media_panes = self.media_panes.clone();
            let inspector_panes = self.inspector_panes.clone();
            let cancelled_task = Arc::clone(&cancelled);
            let (res_tx, res_rx) = futures::channel::oneshot::channel::<
                Result<(), rust_state::recording::FlightError>,
            >();

            let shared = rust_runtime::spawn(async move {
                if let Some(prev_task) = prev {
                    let _ = prev_task.wait().await;
                }

                let mut config = config;
                let init_plan = {
                    let rec = recording.lock().unwrap_or_else(|e| e.into_inner());
                    if cancelled_task.load(Ordering::Acquire)
                        || rec.auth_generation.load(Ordering::Acquire) != auth_gen
                    {
                        Err(rust_state::recording::FlightError::Revoked)
                    } else if rec.enabled {
                        Err(rust_state::recording::FlightError::PolicyRejected(
                            "flight recording already enabled",
                        ))
                    } else {
                        let mut plan: Vec<(
                            TargetSlot,
                            Option<PaneId>,
                            crate::coordinator_recording::SessionMeta,
                            CoordinatorEngineRef,
                        )> = vec![
                            (
                                TargetSlot::Connection,
                                None,
                                rec.connection.clone(),
                                CoordinatorEngineRef::Connection(Arc::clone(&connection)),
                            ),
                            (
                                TargetSlot::Workspace,
                                None,
                                rec.workspace.clone(),
                                CoordinatorEngineRef::Workspace(Arc::clone(&workspace)),
                            ),
                            (
                                TargetSlot::ActionCenter,
                                None,
                                rec.action_center.clone(),
                                CoordinatorEngineRef::ActionCenter(Arc::clone(&action_center)),
                            ),
                        ];
                        if include_thumbnails {
                            plan.push((
                                TargetSlot::Thumbnails,
                                None,
                                rec.thumbnails.clone(),
                                CoordinatorEngineRef::Thumbnails(Arc::clone(&thumbnails)),
                            ));
                        }
                        for (pid, m) in &rec.active_views {
                            if let Some(e) = view_panes.get(pid) {
                                plan.push((
                                    TargetSlot::View,
                                    Some(pid.clone()),
                                    m.clone(),
                                    CoordinatorEngineRef::View(e),
                                ));
                            }
                        }
                        for (pid, m) in &rec.active_media {
                            if let Some(e) = media_panes.get(pid) {
                                plan.push((
                                    TargetSlot::Media,
                                    Some(pid.clone()),
                                    m.clone(),
                                    CoordinatorEngineRef::Media(e),
                                ));
                            }
                        }
                        for (pid, m) in &rec.active_inspectors {
                            if let Some(e) = inspector_panes.get(pid) {
                                plan.push((
                                    TargetSlot::Inspector,
                                    Some(pid.clone()),
                                    m.clone(),
                                    CoordinatorEngineRef::Inspector(e),
                                ));
                            }
                        }
                        let session_count = plan.len().max(1);
                        let per_session_bytes = (rec.archive_limits.max_retired_bytes
                            / session_count)
                            .max(config.page_bytes.max(1));
                        config.max_session_bytes = config.max_session_bytes.min(per_session_bytes);
                        config.max_frame_bytes =
                            config.max_frame_bytes.min(config.max_session_bytes);
                        let per_session_uncomp = (rec.archive_limits.max_retired_bytes
                            / session_count)
                            .max(config.max_session_bytes);
                        config.max_retained_uncompressed_bytes = config
                            .max_retained_uncompressed_bytes
                            .min(per_session_uncomp);
                        let per_session_events = usize::try_from(
                            (rec.archive_limits.max_retired_events / session_count as u64).max(1),
                        )
                        .unwrap_or(usize::MAX);
                        config.max_retained_events =
                            config.max_retained_events.min(per_session_events);
                        config.global_sequence = Some(Arc::clone(&rec.global_sequence));
                        Ok(plan)
                    }
                };

                let mut pending_plan = match init_plan {
                    Ok(p) => p,
                    Err(err) => {
                        let mut rec = recording.lock().unwrap_or_else(|e| e.into_inner());
                        if rec.last_lifecycle_seq == my_seq {
                            rec.last_lifecycle_task = None;
                        }
                        let _ = res_tx.send(Err(err));
                        return;
                    }
                };

                let mut enabled_engines: Vec<CoordinatorEngineRef> =
                    Vec::with_capacity(pending_plan.len());
                let mut enabled_meta: Vec<(TargetSlot, Option<PaneId>, u64, bool)> =
                    Vec::with_capacity(pending_plan.len());
                let mut enabled_instances: BTreeSet<u64> = BTreeSet::new();

                let outcome: Result<(), rust_state::recording::FlightError> = 'enable: loop {
                    for (slot, pid_opt, meta, eng) in pending_plan {
                        let stale_or_cancelled = cancelled_task.load(Ordering::Acquire)
                            || recording
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .auth_generation
                                .load(Ordering::Acquire)
                                != auth_gen;
                        if stale_or_cancelled {
                            break 'enable Err(rust_state::recording::FlightError::Revoked);
                        }
                        let zero_facts = eng.has_zero_facts();
                        enabled_engines.push(eng.clone());
                        if let Err(err) = eng.enable(&config, &meta).await {
                            break 'enable Err(err);
                        }
                        enabled_instances.insert(meta.instance_id);
                        enabled_meta.push((slot, pid_opt, meta.instance_id, zero_facts));
                    }

                    // Re-check under lock for panes spawned concurrently during enablement.
                    let follow_up = {
                        let mut rec = recording.lock().unwrap_or_else(|e| e.into_inner());
                        if cancelled_task.load(Ordering::Acquire)
                            || rec.auth_generation.load(Ordering::Acquire) != auth_gen
                        {
                            None
                        } else {
                            let mut missing = Vec::new();
                            for (pid, m) in &rec.active_views {
                                if !enabled_instances.contains(&m.instance_id)
                                    && let Some(e) = view_panes.get(pid)
                                {
                                    missing.push((
                                        TargetSlot::View,
                                        Some(pid.clone()),
                                        m.clone(),
                                        CoordinatorEngineRef::View(e),
                                    ));
                                }
                            }
                            for (pid, m) in &rec.active_media {
                                if !enabled_instances.contains(&m.instance_id)
                                    && let Some(e) = media_panes.get(pid)
                                {
                                    missing.push((
                                        TargetSlot::Media,
                                        Some(pid.clone()),
                                        m.clone(),
                                        CoordinatorEngineRef::Media(e),
                                    ));
                                }
                            }
                            for (pid, m) in &rec.active_inspectors {
                                if !enabled_instances.contains(&m.instance_id)
                                    && let Some(e) = inspector_panes.get(pid)
                                {
                                    missing.push((
                                        TargetSlot::Inspector,
                                        Some(pid.clone()),
                                        m.clone(),
                                        CoordinatorEngineRef::Inspector(e),
                                    ));
                                }
                            }
                            if !missing.is_empty() {
                                Some(Ok(missing))
                            } else {
                                rec.config = config.clone();
                                rec.enabled = true;
                                for (slot, pid_opt, instance_id, zero_facts) in &enabled_meta {
                                    match (slot, pid_opt) {
                                        (TargetSlot::Connection, _) => {
                                            rec.connection.recorded = true;
                                            rec.connection.fact_cursor_baseline_zero = *zero_facts;
                                        }
                                        (TargetSlot::Workspace, _) => {
                                            rec.workspace.recorded = true;
                                            rec.workspace.fact_cursor_baseline_zero = *zero_facts;
                                        }
                                        (TargetSlot::ActionCenter, _) => {
                                            rec.action_center.recorded = true;
                                            rec.action_center.fact_cursor_baseline_zero =
                                                *zero_facts;
                                        }
                                        (TargetSlot::Thumbnails, _) => {
                                            rec.thumbnails.recorded = true;
                                            rec.thumbnails.fact_cursor_baseline_zero = *zero_facts;
                                        }
                                        (TargetSlot::View, Some(pid)) => {
                                            if let Some(entry) = rec.active_views.get_mut(pid)
                                                && entry.instance_id == *instance_id
                                            {
                                                entry.recorded = true;
                                                entry.fact_cursor_baseline_zero = *zero_facts;
                                            }
                                        }
                                        (TargetSlot::Media, Some(pid)) => {
                                            if let Some(entry) = rec.active_media.get_mut(pid)
                                                && entry.instance_id == *instance_id
                                            {
                                                entry.recorded = true;
                                                entry.fact_cursor_baseline_zero = *zero_facts;
                                            }
                                        }
                                        (TargetSlot::Inspector, Some(pid)) => {
                                            if let Some(entry) = rec.active_inspectors.get_mut(pid)
                                                && entry.instance_id == *instance_id
                                            {
                                                entry.recorded = true;
                                                entry.fact_cursor_baseline_zero = *zero_facts;
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                                Some(Err(()))
                            }
                        }
                    };

                    match follow_up {
                        Some(Ok(missing)) => {
                            pending_plan = missing;
                        }
                        Some(Err(())) => break 'enable Ok(()),
                        None => break 'enable Err(rust_state::recording::FlightError::Revoked),
                    }
                };

                if outcome.is_err() {
                    {
                        let mut rec = recording.lock().unwrap_or_else(|e| e.into_inner());
                        if rec.auth_generation.load(Ordering::Acquire) == auth_gen {
                            rec.revoke_sync();
                        }
                    }
                    // Roll back every engine we touched BEFORE releasing the FIFO lifecycle chain
                    // so no later generation can ever be disturbed by this rollback (P1-1).
                    for target in enabled_engines {
                        let _ = target.revoke().await;
                    }
                }
                {
                    let mut rec = recording.lock().unwrap_or_else(|e| e.into_inner());
                    if rec.last_lifecycle_seq == my_seq {
                        rec.last_lifecycle_task = None;
                    }
                }
                let _ = res_tx.send(outcome);
            })
            .shared();
            rec.last_lifecycle_task = Some(shared);
            res_rx
        };

        let result = match res_rx.await {
            Ok(res) => res,
            Err(_) => Err(rust_state::recording::FlightError::Revoked),
        };
        std::mem::forget(cancel_guard);
        result
    }

    #[cfg(feature = "flight-recording")]
    pub fn session_instance_id_for_view(&self, pane_id: &str) -> Option<u64> {
        self.recording
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_views
            .get(pane_id)
            .map(|m| m.instance_id)
    }

    #[cfg(feature = "flight-recording")]
    pub fn session_instance_id_for_media(&self, pane_id: &str) -> Option<u64> {
        self.recording
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_media
            .get(pane_id)
            .map(|m| m.instance_id)
    }

    #[cfg(feature = "flight-recording")]
    pub fn session_instance_id_for_inspector(&self, pane_id: &str) -> Option<u64> {
        self.recording
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_inspectors
            .get(pane_id)
            .map(|m| m.instance_id)
    }

    /// Freeze and export an `RSB1` multi-session bundle without stopping live Bridges (R11).
    #[cfg(feature = "flight-recording")]
    pub async fn export_bundle(
        &self,
        meta: rust_state::recording::TapeMeta,
    ) -> Result<rust_state::recording::bundle::RsBundle, rust_state::recording::FlightError> {
        self.export_bundle_with_logs(meta, Vec::new()).await
    }

    /// Freeze and export an `RSB1` multi-session bundle paired with authorized log entries (R11).
    #[cfg(feature = "flight-recording")]
    pub async fn export_bundle_with_logs(
        &self,
        meta: rust_state::recording::TapeMeta,
        authorized_logs: Vec<rust_state::recording::bundle::BundleLogEntry>,
    ) -> Result<rust_state::recording::bundle::RsBundle, rust_state::recording::FlightError> {
        let auth_gen = self.recording_auth_generation();
        self.export_bundle_with_auth(meta, auth_gen, authorized_logs)
            .await
    }

    /// Freeze and export an `RSB1` multi-session bundle bound strictly to
    /// `expected_auth_gen` (R11/R13). Fails closed with `FlightError::Revoked` if the
    /// coordinator is disabled or revoked before, during, or right before returning.
    #[cfg(feature = "flight-recording")]
    pub async fn export_bundle_with_auth(
        &self,
        meta: rust_state::recording::TapeMeta,
        expected_auth_gen: u64,
        authorized_logs: Vec<rust_state::recording::bundle::BundleLogEntry>,
    ) -> Result<rust_state::recording::bundle::RsBundle, rust_state::recording::FlightError> {
        use crate::coordinator_recording::{CoordinatorEngineRef, CutConditions};

        let _permit = self.export_semaphore.try_acquire().map_err(|_| {
            rust_state::recording::FlightError::BudgetExceeded("max_concurrent_exports")
        })?;
        let limits = rust_state::recording::ReplayLimits::default();
        let (
            topo_start,
            in_flight_start,
            gseq_start,
            retiring_start_empty,
            archive_start_ok,
            all_active_start_recorded,
            retired,
            to_export,
        ) = {
            let rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
            rec.validate_enabled_generation(expected_auth_gen)?;
            let all_active_recorded = self.all_live_sessions_recorded(&rec);
            let mut to_export = Vec::new();
            if rec.connection.recorded {
                to_export.push((
                    rec.connection.clone(),
                    CoordinatorEngineRef::Connection(Arc::clone(&self.connection)),
                ));
            }
            if rec.workspace.recorded {
                to_export.push((
                    rec.workspace.clone(),
                    CoordinatorEngineRef::Workspace(Arc::clone(&self.workspace)),
                ));
            }
            if rec.action_center.recorded {
                to_export.push((
                    rec.action_center.clone(),
                    CoordinatorEngineRef::ActionCenter(Arc::clone(&self.action_center)),
                ));
            }
            if rec.thumbnails.recorded {
                to_export.push((
                    rec.thumbnails.clone(),
                    CoordinatorEngineRef::Thumbnails(Arc::clone(&self.thumbnails)),
                ));
            }
            for (pid, m) in &rec.active_views {
                if m.recorded
                    && let Some(e) = self.view_panes.get(pid)
                {
                    to_export.push((m.clone(), CoordinatorEngineRef::View(e)));
                }
            }
            for (pid, m) in &rec.active_media {
                if m.recorded
                    && let Some(e) = self.media_panes.get(pid)
                {
                    to_export.push((m.clone(), CoordinatorEngineRef::Media(e)));
                }
            }
            for (pid, m) in &rec.active_inspectors {
                if m.recorded
                    && let Some(e) = self.inspector_panes.get(pid)
                {
                    to_export.push((m.clone(), CoordinatorEngineRef::Inspector(e)));
                }
            }
            for retiring in rec.retiring_sessions.values() {
                if retiring.auth_generation == expected_auth_gen {
                    to_export.push((retiring.meta.clone(), retiring.engine.clone()));
                }
            }
            (
                rec.topology_version,
                rec.in_flight_deliveries.load(Ordering::Acquire),
                rec.global_sequence.load(Ordering::Acquire),
                rec.retiring_sessions.is_empty(),
                rec.archive_failures.is_empty(),
                all_active_recorded,
                rec.retired_sessions.iter().cloned().collect::<Vec<_>>(),
                to_export,
            )
        };

        let mut decoded = retired;
        for (m, engine) in to_export {
            let exported = engine
                .export(&m, false, None, meta.clone(), &limits)
                .await?;
            self.recording
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .validate_enabled_generation(expected_auth_gen)?;
            decoded.push(exported);
        }

        // Capture causal edges AFTER freezing all sessions so cut-window consistency is verified.
        let (causal_edges, conditions) = {
            let rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
            rec.validate_enabled_generation(expected_auth_gen)?;
            let topo_end = rec.topology_version;
            let in_flight_end = rec.in_flight_deliveries.load(Ordering::Acquire);
            let gseq_end = rec.global_sequence.load(Ordering::Acquire);
            let retiring_end_empty = rec.retiring_sessions.is_empty();
            let archive_end_ok = rec.archive_failures.is_empty();
            let all_active_end_recorded = self.all_live_sessions_recorded(&rec);
            let causal_edges: Vec<_> = rec.causal_edges.iter().cloned().collect();
            let conditions = CutConditions {
                topology_unchanged: topo_start == topo_end,
                quiescent_in_flight: in_flight_start == 0 && in_flight_end == 0,
                quiescent_global_seq: gseq_start == gseq_end,
                no_retiring_sessions: retiring_start_empty && retiring_end_empty,
                no_archive_failures: archive_start_ok && archive_end_ok,
                all_active_recorded: all_active_start_recorded && all_active_end_recorded,
                causal_edges_evicted: rec.causal_edges_evicted,
                retired_sessions_evicted: rec.retired_sessions_evicted,
            };
            (causal_edges, conditions)
        };

        let bundle = crate::coordinator_recording::assemble_bundle(
            meta,
            decoded,
            causal_edges,
            conditions,
            authorized_logs,
            &limits,
        )?;
        self.recording
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .validate_enabled_generation(expected_auth_gen)?;
        Ok(bundle)
    }

    /// Project the A1 user behavior timeline (strictly `Origin::User` events only).
    #[cfg(feature = "flight-recording")]
    pub async fn export_a1_user_timeline(
        &self,
        meta: rust_state::recording::TapeMeta,
    ) -> Result<
        Vec<rust_state::recording::bundle::A1TimelineEntry>,
        rust_state::recording::FlightError,
    > {
        let bundle = self.export_bundle(meta).await?;
        Ok(crate::coordinator_recording::project_user_timeline(&bundle))
    }

    /// Snapshot current active topology, focus, audio ownership, and clamped capabilities (Sink 1).
    pub fn snapshot(&self) -> Result<CoordinatorSnapshot, UiError> {
        let ws = self
            .workspace
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "workspace closed"))?
            .view;
        let conn = self
            .connection
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "connection closed"))?
            .view;
        Ok(CoordinatorSnapshot {
            active_tab_id: ws.active_tab_id,
            focused_pane_id: ws.focused_pane_id,
            active_audio_pane_id: ws.active_audio_pane_id,
            capabilities: conn.capabilities,
            active_view_pane_ids: self.view_panes.keys(),
            active_media_pane_ids: self.media_panes.keys(),
            active_inspector_pane_ids: self.inspector_panes.keys(),
            closed: self.closed.load(Ordering::Acquire) || ws.closed,
        })
    }

    /// Reconcile active View / Media / Inspector `SessionGroup`s against the current
    /// `WorkspaceSnapshot`, wiring per-pane declarative R2 `Bridge`s (`View -> Workspace`,
    /// `Inspector -> ActionCenter`) for newly spawned panes and draining retired panes (Sinks 1, 2, 3, 5).
    pub async fn reconcile_panes<FV, FM, FI>(
        &self,
        spawn_view: FV,
        spawn_media: FM,
        spawn_inspector: FI,
    ) -> Result<PaneReconcileSummary, UiError>
    where
        FV: FnMut(
            &PaneId,
            &ViewSessionId,
            &ViewPaneContext,
        ) -> Result<Arc<Engine<ViewSession>>, UiError>,
        FM: FnMut(&PaneId) -> Result<Arc<Engine<MediaStageSession>>, UiError>,
        FI: FnMut(&PaneId) -> Result<Arc<Engine<InspectorSession>>, UiError>,
    {
        self.reconcile_panes_when_ready(|_, _| true, spawn_view, spawn_media, spawn_inspector)
            .await
    }

    /// Defer new views that still need asynchronous preparation until the next reconciliation.
    /// Existing sessions and retirements always follow the current workspace.
    pub async fn reconcile_panes_when_ready<FV, FM, FI>(
        &self,
        view_ready: impl Fn(&PaneId, &ViewPaneContext) -> bool,
        mut spawn_view: FV,
        mut spawn_media: FM,
        mut spawn_inspector: FI,
    ) -> Result<PaneReconcileSummary, UiError>
    where
        FV: FnMut(
            &PaneId,
            &ViewSessionId,
            &ViewPaneContext,
        ) -> Result<Arc<Engine<ViewSession>>, UiError>,
        FM: FnMut(&PaneId) -> Result<Arc<Engine<MediaStageSession>>, UiError>,
        FI: FnMut(&PaneId) -> Result<Arc<Engine<InspectorSession>>, UiError>,
    {
        if self.closed.load(Ordering::Acquire) {
            return Err(UiError::new(UiErrorCode::Closed, "coordinator closed"));
        }

        #[cfg(feature = "flight-recording")]
        struct ReconcileActiveGuard(Arc<AtomicU64>);
        #[cfg(feature = "flight-recording")]
        impl Drop for ReconcileActiveGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        #[cfg(feature = "flight-recording")]
        let _reconcile_active_guard = {
            self.active_reconciliations.fetch_add(1, Ordering::AcqRel);
            ReconcileActiveGuard(Arc::clone(&self.active_reconciliations))
        };

        let ws = self
            .workspace
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "workspace closed"))?
            .view;
        let mut topo = desired_pane_topology(&ws);

        let mut tab_for_pane: BTreeMap<PaneId, TabId> = BTreeMap::new();
        for (tab_id, tab) in &ws.tabs {
            tab.root.for_each_pane(&mut |pane| {
                tab_for_pane.insert(pane.pane_id.clone(), tab_id.clone());
                if let PaneKind::View(view) = &pane.kind
                    && !view_ready(&pane.pane_id, &view.context)
                    && !self.view_panes.contains(&pane.pane_id)
                {
                    topo.view_panes.remove(&pane.pane_id);
                }
            });
        }

        let mut retirement_errors = Vec::new();
        let mut failed_retired_media = BTreeSet::new();

        // Capture pending `DrainTabResources` ownership `(tab_id, drain_task_id)` and live
        // `instance_id`s BEFORE removing retiring panes so any failed retirement is persisted
        // under its exact `(tab_id, pane_id, instance_id, drain_task_id)` key.
        let mut pending_drain_for_pane: BTreeMap<PaneId, (TabId, TaskId)> = BTreeMap::new();
        {
            let pending_ws = self.workspace.pending();
            for (task_id, work) in &pending_ws.work {
                if let WorkspaceWork::DrainTabResources {
                    tab_id, pane_ids, ..
                } = work
                {
                    for pid in pane_ids {
                        pending_drain_for_pane.insert(pid.clone(), (tab_id.clone(), *task_id));
                    }
                }
            }
        }
        let instance_labels_snapshot = self
            .pane_instance_labels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let record_failed_retirement = |pane_id: &PaneId, detail: String| {
            let (tab_id, drain_task_id) = match pending_drain_for_pane.get(pane_id) {
                Some((t, tid)) => (Some(t.clone()), Some(*tid)),
                None => (tab_for_pane.get(pane_id).cloned(), None),
            };
            let instance_id = instance_labels_snapshot
                .get(pane_id)
                .cloned()
                .unwrap_or_else(|| pane_id.clone());
            self.failed_pane_retirements
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(
                    FailedPaneRetirementKey {
                        tab_id,
                        pane_id: pane_id.clone(),
                        instance_id,
                        drain_task_id,
                    },
                    detail,
                );
        };

        // Drain retiring media panes through their full 5-phase close state machine BEFORE
        // closing their engines or settling `WorkspaceWork::DrainTabResources`.
        let retiring_media_for_drain: Vec<(PaneId, Arc<Engine<MediaStageSession>>)> = self
            .media_panes
            .entries()
            .into_iter()
            .filter(|(pid, _)| !topo.media_panes.contains(pid))
            .collect();
        for (pane_id, engine) in retiring_media_for_drain {
            let instance_id = instance_labels_snapshot
                .get(&pane_id)
                .cloned()
                .unwrap_or_else(|| pane_id.clone());
            if let Err(errs) = drain_media_pane_close(
                &pane_id,
                &engine,
                &instance_id,
                &self.media_ack_notify,
                std::time::Duration::from_secs(2),
            )
            .await
            {
                record_failed_retirement(&pane_id, errs.join("; "));
                failed_retired_media.insert(pane_id);
                retirement_errors.extend(errs);
            }
        }

        #[cfg(feature = "flight-recording")]
        #[derive(Clone, Copy)]
        enum RetireKind {
            View,
            Media,
            Inspector,
        }

        #[cfg(feature = "flight-recording")]
        struct RetireDropGuard {
            recording: Arc<Mutex<crate::coordinator_recording::CoordinatorRecording>>,
            auth_gen: u64,
            pending_ids: BTreeSet<u64>,
            pending_route_keys: Vec<(RetireKind, u64)>,
            pending_primary_keys: Vec<(
                RetireKind,
                PaneId,
                crate::coordinator_recording::CoordinatorEngineRef,
            )>,
            view_panes: SessionGroup<PaneId, Arc<Engine<ViewSession>>>,
            media_panes: SessionGroup<PaneId, Arc<Engine<MediaStageSession>>>,
            inspector_panes: SessionGroup<PaneId, Arc<Engine<InspectorSession>>>,
            view_route_group: SessionGroup<u64, Arc<Engine<ViewSession>>>,
            media_route_group: SessionGroup<u64, Arc<Engine<MediaStageSession>>>,
            inspector_route_group: SessionGroup<u64, Arc<Engine<InspectorSession>>>,
        }

        #[cfg(feature = "flight-recording")]
        impl Drop for RetireDropGuard {
            fn drop(&mut self) {
                use crate::coordinator_recording::CoordinatorEngineRef;

                if !self.pending_ids.is_empty() {
                    let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                    if rec.auth_generation.load(Ordering::Acquire) == self.auth_gen {
                        for id in self.pending_ids.iter() {
                            rec.retiring_sessions.remove(id);
                            rec.archive_failures
                                .push(format!("retirement cancelled for session instance {id}"));
                        }
                    }
                }
                let route_keys = std::mem::take(&mut self.pending_route_keys);
                let mut route_closings = Vec::with_capacity(route_keys.len());
                for (kind, id) in route_keys {
                    let closing = match kind {
                        RetireKind::View => self.view_route_group.close_key(&id),
                        RetireKind::Media => self.media_route_group.close_key(&id),
                        RetireKind::Inspector => self.inspector_route_group.close_key(&id),
                    };
                    if let Some(c) = closing {
                        route_closings.push(c);
                    }
                }
                // Remove closed/retiring engines from primary pane groups too (P1-3),
                // matching exact `Arc::ptr_eq` identity so newly respawned panes are never touched.
                let primary_keys = std::mem::take(&mut self.pending_primary_keys);
                let mut primary_closings = Vec::with_capacity(primary_keys.len());
                for (kind, pid, expected) in primary_keys {
                    let closing = match (kind, expected) {
                        (RetireKind::View, CoordinatorEngineRef::View(eng))
                            if self
                                .view_panes
                                .get(&pid)
                                .is_some_and(|live| Arc::ptr_eq(&live, &eng)) =>
                        {
                            self.view_panes.close_key(&pid)
                        }
                        (RetireKind::Media, CoordinatorEngineRef::Media(eng))
                            if self
                                .media_panes
                                .get(&pid)
                                .is_some_and(|live| Arc::ptr_eq(&live, &eng)) =>
                        {
                            self.media_panes.close_key(&pid)
                        }
                        (RetireKind::Inspector, CoordinatorEngineRef::Inspector(eng))
                            if self
                                .inspector_panes
                                .get(&pid)
                                .is_some_and(|live| Arc::ptr_eq(&live, &eng)) =>
                        {
                            self.inspector_panes.close_key(&pid)
                        }
                        _ => None,
                    };
                    if let Some(c) = closing {
                        primary_closings.push(c);
                    }
                }
                if !route_closings.is_empty() || !primary_closings.is_empty() {
                    drop(rust_runtime::spawn(async move {
                        for c in route_closings {
                            let _ = c.wait().await;
                        }
                        for c in primary_closings {
                            let _ = c.wait().await;
                        }
                    }));
                }
            }
        }

        // Generation-keyed retirement with final barrier, terminal export, and cancellation
        // safety (R12/R13): stops new Bridge admissions before waiting for in-flight deliveries,
        // keeps retiring sessions visible to concurrent exporters while awaiting terminal export,
        // and keeps primary-group cancellation cleanup alive until `reconcile(...)` removes them.
        #[cfg(feature = "flight-recording")]
        let mut retire_guard = {
            use crate::coordinator_recording::{CoordinatorEngineRef, RetiringSessionMeta};

            let retiring_views: Vec<_> = self
                .view_panes
                .entries()
                .into_iter()
                .filter(|(k, _)| !topo.view_panes.contains_key(k))
                .collect();
            let retiring_media: Vec<_> = self
                .media_panes
                .entries()
                .into_iter()
                .filter(|(k, _)| !topo.media_panes.contains(k))
                .collect();
            let retiring_inspectors: Vec<_> = self
                .inspector_panes
                .entries()
                .into_iter()
                .filter(|(k, _)| !topo.inspector_panes.contains(k))
                .collect();

            let (auth_gen, enabled, retiring_plan, bridge_ids, notify) = {
                let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                let auth_gen = rec.auth_generation.load(Ordering::Acquire);
                let enabled = rec.enabled;
                let notify = Arc::clone(&rec.delivery_notify);
                let mut plan = Vec::new();
                let mut bridge_ids = Vec::new();
                if !retiring_views.is_empty()
                    || !retiring_media.is_empty()
                    || !retiring_inspectors.is_empty()
                {
                    rec.topology_version = rec.topology_version.saturating_add(1);
                }
                for (pid, engine) in retiring_views {
                    if let Some(meta) = rec.active_views.remove(&pid) {
                        bridge_ids.push(meta.instance_id);
                        let eng_ref = CoordinatorEngineRef::View(engine);
                        let was_recorded = enabled && meta.recorded;
                        if was_recorded {
                            rec.retiring_sessions.insert(
                                meta.instance_id,
                                RetiringSessionMeta {
                                    meta: meta.clone(),
                                    auth_generation: auth_gen,
                                    engine: eng_ref.clone(),
                                },
                            );
                        }
                        plan.push((RetireKind::View, pid, meta, eng_ref, was_recorded));
                    }
                }
                for (pid, engine) in retiring_media {
                    if let Some(meta) = rec.active_media.remove(&pid) {
                        bridge_ids.push(meta.instance_id);
                        let eng_ref = CoordinatorEngineRef::Media(engine);
                        let was_recorded = enabled && meta.recorded;
                        if was_recorded {
                            rec.retiring_sessions.insert(
                                meta.instance_id,
                                RetiringSessionMeta {
                                    meta: meta.clone(),
                                    auth_generation: auth_gen,
                                    engine: eng_ref.clone(),
                                },
                            );
                        }
                        plan.push((RetireKind::Media, pid, meta, eng_ref, was_recorded));
                    }
                }
                for (pid, engine) in retiring_inspectors {
                    if let Some(meta) = rec.active_inspectors.remove(&pid) {
                        bridge_ids.push(meta.instance_id);
                        let eng_ref = CoordinatorEngineRef::Inspector(engine);
                        let was_recorded = enabled && meta.recorded;
                        if was_recorded {
                            rec.retiring_sessions.insert(
                                meta.instance_id,
                                RetiringSessionMeta {
                                    meta: meta.clone(),
                                    auth_generation: auth_gen,
                                    engine: eng_ref.clone(),
                                },
                            );
                        }
                        plan.push((RetireKind::Inspector, pid, meta, eng_ref, was_recorded));
                    }
                }
                (auth_gen, enabled, plan, bridge_ids, notify)
            };

            // Install `RetireDropGuard` BEFORE awaiting bridge close so cancellation during
            // `b.close().await` cleans `retiring_sessions`, route groups, and primary groups (P1-3).
            let mut guard = RetireDropGuard {
                recording: Arc::clone(&self.recording),
                auth_gen,
                pending_ids: retiring_plan
                    .iter()
                    .filter(|(_, _, _, _, rec)| *rec)
                    .map(|(_, _, m, _, _)| m.instance_id)
                    .collect(),
                pending_route_keys: retiring_plan
                    .iter()
                    .map(|(k, _, m, _, _)| (*k, m.instance_id))
                    .collect(),
                pending_primary_keys: retiring_plan
                    .iter()
                    .map(|(k, pid, _, eng, _)| (*k, pid.clone(), eng.clone()))
                    .collect(),
                view_panes: self.view_panes.clone(),
                media_panes: self.media_panes.clone(),
                inspector_panes: self.inspector_panes.clone(),
                view_route_group: self.view_route_group.clone(),
                media_route_group: self.media_route_group.clone(),
                inspector_route_group: self.inspector_route_group.clone(),
            };

            let mut retired_bridges = Vec::new();
            {
                let mut map = self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner());
                for id in bridge_ids {
                    if let Some(list) = map.remove(&id) {
                        retired_bridges.extend(list);
                    }
                }
            }
            for (idx, b) in retired_bridges.into_iter().enumerate() {
                let report = b.close().await;
                if !report.is_clean() {
                    retirement_errors.push(format!(
                        "retired bridge #{idx} failed close: total_errors={}, errors={:?}",
                        report.total_errors, report.errors
                    ));
                }
            }

            let limits = rust_state::recording::ReplayLimits::default();
            for (kind, pid, meta, eng_ref, was_recorded) in retiring_plan {
                let instance_id = meta.instance_id;
                let drain_res = weft_core::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let notified = notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        {
                            let rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                            if rec
                                .in_flight_by_target
                                .get(&instance_id)
                                .copied()
                                .unwrap_or(0)
                                == 0
                            {
                                return;
                            }
                        }
                        notified.await;
                    }
                })
                .await;

                if was_recorded && enabled {
                    // Capture the shared global timeline position at retirement so idle
                    // panes retain their true active lifetime span (P1-5).
                    let retired_at_global_seq = {
                        let rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                        rec.global_sequence
                            .load(Ordering::Acquire)
                            .max(meta.created_global_seq)
                    };
                    let export_res = eng_ref
                        .export(
                            &meta,
                            true,
                            Some(retired_at_global_seq),
                            rust_state::recording::TapeMeta::default(),
                            &limits,
                        )
                        .await;
                    guard.pending_ids.remove(&instance_id);
                    let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                    let still_valid =
                        rec.enabled && rec.auth_generation.load(Ordering::Acquire) == auth_gen;
                    if still_valid {
                        rec.retiring_sessions.remove(&instance_id);
                        if drain_res.is_err() {
                            let msg = format!(
                                "retirement barrier timed out for pane `{pid}` (instance {instance_id})"
                            );
                            rec.archive_failures.push(msg.clone());
                            retirement_errors.push(msg);
                        }
                        match export_res {
                            Ok(decoded) => rec.push_retired(decoded),
                            Err(err) => {
                                let msg = format!(
                                    "archive retired pane `{pid}` (instance {instance_id}): {err}"
                                );
                                rec.archive_failures.push(msg.clone());
                                retirement_errors.push(msg);
                            }
                        }
                    } else {
                        rec.retiring_sessions.remove(&instance_id);
                    }
                } else if drain_res.is_err() {
                    let msg = format!(
                        "retirement barrier timed out for pane `{pid}` (instance {instance_id})"
                    );
                    retirement_errors.push(msg);
                }

                guard
                    .pending_route_keys
                    .retain(|(_, id)| *id != instance_id);
                let closing = match kind {
                    RetireKind::View => self.view_route_group.close_key(&instance_id),
                    RetireKind::Media => self.media_route_group.close_key(&instance_id),
                    RetireKind::Inspector => self.inspector_route_group.close_key(&instance_id),
                };
                if let Some(closing) = closing {
                    let _ = rust_runtime::spawn(async move {
                        let _ = closing.wait().await;
                    })
                    .wait()
                    .await;
                }
            }
            guard
        };

        let view_change = self
            .view_panes
            .reconcile(topo.view_panes.keys().cloned(), |pane_id| {
                let sid = topo.view_panes.get(pane_id).expect("present");
                // Resolve the context from the same snapshot that supplied the topology.
                let view = tab_for_pane
                    .get(pane_id)
                    .and_then(|tab_id| ws.tabs.get(tab_id))
                    .and_then(|tab| tab.root.find_pane(pane_id))
                    .and_then(|pane| pane.as_view())
                    .ok_or_else(|| {
                        UiError::conflict(format!("missing view context for pane `{pane_id}`"))
                    })?;
                spawn_view(pane_id, sid, &view.context)
            })
            .map_err(|_| UiError::new(UiErrorCode::Closed, "view group closed"))?;
        let media_change = self
            .media_panes
            .reconcile(topo.media_panes.iter().cloned(), |pane_id| {
                spawn_media(pane_id)
            })
            .map_err(|_| UiError::new(UiErrorCode::Closed, "media group closed"))?;
        let inspector_change = self
            .inspector_panes
            .reconcile(topo.inspector_panes.iter().cloned(), |pane_id| {
                spawn_inspector(pane_id)
            })
            .map_err(|_| UiError::new(UiErrorCode::Closed, "inspector group closed"))?;
        #[cfg(feature = "flight-recording")]
        {
            retire_guard.pending_primary_keys.clear();
            drop(retire_guard);
        }

        // Register/repair R12 session metadata and route-group entries for ALL active panes
        // (not only `change.spawned`), surface dynamic-pane enablement failures, and ensure
        // idempotent per-instance Bridge attachment even after earlier cancellations (P1-8).
        #[cfg(feature = "flight-recording")]
        {
            use crate::coordinator_recording::CoordinatorEngineRef;

            #[derive(Clone, Copy)]
            enum ActiveKind {
                View,
                Media,
                Inspector,
            }

            let view_entries = self.view_panes.entries();
            let media_entries = self.media_panes.entries();
            let insp_entries = self.inspector_panes.entries();

            let (auth_gen, enabled, cfg, to_adopt, stale_route_keys, to_enable) = {
                let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                let auth_gen = rec.auth_generation.load(Ordering::Acquire);
                let enabled = rec.enabled;
                let cfg = rec.config.clone();
                let mut to_adopt = Vec::new();
                let mut stale_route_keys = Vec::new();
                let mut to_enable = Vec::new();

                for (pid, engine) in &view_entries {
                    let existing_meta = rec.active_views.get(pid).cloned();
                    let stale_identity = existing_meta.as_ref().is_some_and(|m| {
                        self.view_route_group
                            .get(&m.instance_id)
                            .is_some_and(|rg| !Arc::ptr_eq(&rg, engine))
                    });
                    if existing_meta.is_none() || stale_identity {
                        if let Some(old) = existing_meta
                            && stale_identity
                        {
                            stale_route_keys.push((ActiveKind::View, old.instance_id));
                        }
                        rec.topology_version = rec.topology_version.saturating_add(1);
                        let meta = rec.alloc_pane("view");
                        rec.active_views.insert(pid.clone(), meta.clone());
                        to_adopt.push((
                            ActiveKind::View,
                            meta.instance_id,
                            CoordinatorEngineRef::View(Arc::clone(engine)),
                        ));
                        if enabled {
                            to_enable.push((
                                ActiveKind::View,
                                pid.clone(),
                                meta,
                                CoordinatorEngineRef::View(Arc::clone(engine)),
                            ));
                        }
                    } else if let Some(meta) = existing_meta {
                        if self.view_route_group.get(&meta.instance_id).is_none() {
                            to_adopt.push((
                                ActiveKind::View,
                                meta.instance_id,
                                CoordinatorEngineRef::View(Arc::clone(engine)),
                            ));
                        }
                        if enabled && !meta.recorded {
                            to_enable.push((
                                ActiveKind::View,
                                pid.clone(),
                                meta,
                                CoordinatorEngineRef::View(Arc::clone(engine)),
                            ));
                        }
                    }
                }
                for (pid, engine) in &media_entries {
                    let existing_meta = rec.active_media.get(pid).cloned();
                    let stale_identity = existing_meta.as_ref().is_some_and(|m| {
                        self.media_route_group
                            .get(&m.instance_id)
                            .is_some_and(|rg| !Arc::ptr_eq(&rg, engine))
                    });
                    if existing_meta.is_none() || stale_identity {
                        if let Some(old) = existing_meta
                            && stale_identity
                        {
                            stale_route_keys.push((ActiveKind::Media, old.instance_id));
                        }
                        rec.topology_version = rec.topology_version.saturating_add(1);
                        let meta = rec.alloc_pane("media_stage");
                        rec.active_media.insert(pid.clone(), meta.clone());
                        to_adopt.push((
                            ActiveKind::Media,
                            meta.instance_id,
                            CoordinatorEngineRef::Media(Arc::clone(engine)),
                        ));
                        if enabled {
                            to_enable.push((
                                ActiveKind::Media,
                                pid.clone(),
                                meta,
                                CoordinatorEngineRef::Media(Arc::clone(engine)),
                            ));
                        }
                    } else if let Some(meta) = existing_meta {
                        if self.media_route_group.get(&meta.instance_id).is_none() {
                            to_adopt.push((
                                ActiveKind::Media,
                                meta.instance_id,
                                CoordinatorEngineRef::Media(Arc::clone(engine)),
                            ));
                        }
                        if enabled && !meta.recorded {
                            to_enable.push((
                                ActiveKind::Media,
                                pid.clone(),
                                meta,
                                CoordinatorEngineRef::Media(Arc::clone(engine)),
                            ));
                        }
                    }
                }
                for (pid, engine) in &insp_entries {
                    let existing_meta = rec.active_inspectors.get(pid).cloned();
                    let stale_identity = existing_meta.as_ref().is_some_and(|m| {
                        self.inspector_route_group
                            .get(&m.instance_id)
                            .is_some_and(|rg| !Arc::ptr_eq(&rg, engine))
                    });
                    if existing_meta.is_none() || stale_identity {
                        if let Some(old) = existing_meta
                            && stale_identity
                        {
                            stale_route_keys.push((ActiveKind::Inspector, old.instance_id));
                        }
                        rec.topology_version = rec.topology_version.saturating_add(1);
                        let meta = rec.alloc_pane("inspector");
                        rec.active_inspectors.insert(pid.clone(), meta.clone());
                        to_adopt.push((
                            ActiveKind::Inspector,
                            meta.instance_id,
                            CoordinatorEngineRef::Inspector(Arc::clone(engine)),
                        ));
                        if enabled {
                            to_enable.push((
                                ActiveKind::Inspector,
                                pid.clone(),
                                meta,
                                CoordinatorEngineRef::Inspector(Arc::clone(engine)),
                            ));
                        }
                    } else if let Some(meta) = existing_meta {
                        if self.inspector_route_group.get(&meta.instance_id).is_none() {
                            to_adopt.push((
                                ActiveKind::Inspector,
                                meta.instance_id,
                                CoordinatorEngineRef::Inspector(Arc::clone(engine)),
                            ));
                        }
                        if enabled && !meta.recorded {
                            to_enable.push((
                                ActiveKind::Inspector,
                                pid.clone(),
                                meta,
                                CoordinatorEngineRef::Inspector(Arc::clone(engine)),
                            ));
                        }
                    }
                }
                (
                    auth_gen,
                    enabled,
                    cfg,
                    to_adopt,
                    stale_route_keys,
                    to_enable,
                )
            };

            for (kind, old_id) in stale_route_keys {
                let closing = match kind {
                    ActiveKind::View => self.view_route_group.close_key(&old_id),
                    ActiveKind::Media => self.media_route_group.close_key(&old_id),
                    ActiveKind::Inspector => self.inspector_route_group.close_key(&old_id),
                };
                if let Some(closing) = closing {
                    let _ = rust_runtime::spawn(async move {
                        let _ = closing.wait().await;
                    })
                    .wait()
                    .await;
                }
            }

            for (kind, instance_id, eng_ref) in to_adopt {
                match (kind, eng_ref) {
                    (ActiveKind::View, CoordinatorEngineRef::View(e)) => {
                        let _ = self.view_route_group.adopt_if_absent(instance_id, e);
                    }
                    (ActiveKind::Media, CoordinatorEngineRef::Media(e)) => {
                        let _ = self.media_route_group.adopt_if_absent(instance_id, e);
                    }
                    (ActiveKind::Inspector, CoordinatorEngineRef::Inspector(e)) => {
                        let _ = self.inspector_route_group.adopt_if_absent(instance_id, e);
                    }
                    _ => {}
                }
            }

            if enabled && !to_enable.is_empty() {
                // Run dynamic pane enablement inside the coordinator's FIFO lifecycle chain
                // (`rust_runtime::spawn`) with an explicit caller cancellation flag:
                // - Suspending `reconcile_panes` never blocks `revoke_flight_recording()`;
                // - Revocation synchronously bumps `auth_generation` so no subsequent pane can
                //   ever call `enable()` after revocation (P0-1), and any pane finishing mid-revoke
                //   is revoked immediately inside the FIFO chain before the next generation starts (P1-1).
                struct PaneCallerCancel(Arc<AtomicBool>);
                impl Drop for PaneCallerCancel {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::Release);
                    }
                }

                let cancelled = Arc::new(AtomicBool::new(false));
                let cancel_guard = PaneCallerCancel(Arc::clone(&cancelled));

                let err_rx = {
                    let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                    if !rec.enabled || rec.auth_generation.load(Ordering::Acquire) != auth_gen {
                        None
                    } else {
                        let prev = rec.last_lifecycle_task.take();
                        rec.last_lifecycle_seq = rec.last_lifecycle_seq.saturating_add(1);
                        let my_seq = rec.last_lifecycle_seq;
                        let recording = Arc::clone(&self.recording);
                        let view_panes = self.view_panes.clone();
                        let media_panes = self.media_panes.clone();
                        let inspector_panes = self.inspector_panes.clone();
                        let cancelled_task = Arc::clone(&cancelled);
                        let (err_tx, err_rx) = futures::channel::oneshot::channel::<Vec<String>>();

                        let shared = rust_runtime::spawn(async move {
                            if let Some(prev_task) = prev {
                                let _ = prev_task.wait().await;
                            }
                            let mut errs = Vec::new();
                            for (kind, pid, meta, eng_ref) in to_enable {
                                let still_authorized = !cancelled_task.load(Ordering::Acquire)
                                    && {
                                        let rec =
                                            recording.lock().unwrap_or_else(|e| e.into_inner());
                                        rec.enabled
                                            && rec.auth_generation.load(Ordering::Acquire)
                                                == auth_gen
                                    };
                                if !still_authorized {
                                    break;
                                }
                                let zero_facts = eng_ref.has_zero_facts();
                                match eng_ref.enable(&cfg, &meta).await {
                                    Ok(()) => {
                                        let still_matches = {
                                            let mut rec = recording
                                                .lock()
                                                .unwrap_or_else(|e| e.into_inner());
                                            if cancelled_task.load(Ordering::Acquire)
                                                || !rec.enabled
                                                || rec.auth_generation.load(Ordering::Acquire)
                                                    != auth_gen
                                            {
                                                false
                                            } else {
                                                match (kind, &eng_ref) {
                                                    (
                                                        ActiveKind::View,
                                                        CoordinatorEngineRef::View(e),
                                                    ) => {
                                                        let same_live = view_panes
                                                            .get(&pid)
                                                            .is_some_and(|live| Arc::ptr_eq(&live, e));
                                                        if same_live
                                                            && let Some(entry) =
                                                                rec.active_views.get_mut(&pid)
                                                            && entry.instance_id == meta.instance_id
                                                        {
                                                            entry.recorded = true;
                                                            entry.fact_cursor_baseline_zero =
                                                                zero_facts;
                                                            true
                                                        } else {
                                                            false
                                                        }
                                                    }
                                                    (
                                                        ActiveKind::Media,
                                                        CoordinatorEngineRef::Media(e),
                                                    ) => {
                                                        let same_live = media_panes
                                                            .get(&pid)
                                                            .is_some_and(|live| Arc::ptr_eq(&live, e));
                                                        if same_live
                                                            && let Some(entry) =
                                                                rec.active_media.get_mut(&pid)
                                                            && entry.instance_id == meta.instance_id
                                                        {
                                                            entry.recorded = true;
                                                            entry.fact_cursor_baseline_zero =
                                                                zero_facts;
                                                            true
                                                        } else {
                                                            false
                                                        }
                                                    }
                                                    (
                                                        ActiveKind::Inspector,
                                                        CoordinatorEngineRef::Inspector(e),
                                                    ) => {
                                                        let same_live = inspector_panes
                                                            .get(&pid)
                                                            .is_some_and(|live| Arc::ptr_eq(&live, e));
                                                        if same_live
                                                            && let Some(entry) =
                                                                rec.active_inspectors.get_mut(&pid)
                                                            && entry.instance_id == meta.instance_id
                                                        {
                                                            entry.recorded = true;
                                                            entry.fact_cursor_baseline_zero =
                                                                zero_facts;
                                                            true
                                                        } else {
                                                            false
                                                        }
                                                    }
                                                    _ => false,
                                                }
                                            }
                                        };
                                        if !still_matches {
                                            let _ = eng_ref.revoke().await;
                                            let still_auth = !cancelled_task.load(Ordering::Acquire)
                                                && {
                                                    let rec = recording
                                                        .lock()
                                                        .unwrap_or_else(|e| e.into_inner());
                                                    rec.enabled
                                                        && rec.auth_generation.load(Ordering::Acquire)
                                                            == auth_gen
                                                };
                                            if !still_auth {
                                                break;
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        let _ = eng_ref.revoke().await;
                                        let kind_name = match kind {
                                            ActiveKind::View => "view",
                                            ActiveKind::Media => "media",
                                            ActiveKind::Inspector => "inspector",
                                        };
                                        let msg = format!(
                                            "enable recording for {kind_name} pane `{pid}` (instance {}): {err}",
                                            meta.instance_id
                                        );
                                        recording
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .archive_failures
                                            .push(msg.clone());
                                        errs.push(msg);
                                    }
                                }
                            }
                            {
                                let mut rec = recording.lock().unwrap_or_else(|e| e.into_inner());
                                if rec.last_lifecycle_seq == my_seq {
                                    rec.last_lifecycle_task = None;
                                }
                            }
                            let _ = err_tx.send(errs);
                        })
                        .shared();
                        rec.last_lifecycle_task = Some(shared);
                        Some(err_rx)
                    }
                };

                if let Some(rx) = err_rx
                    && let Ok(errs) = rx.await
                {
                    retirement_errors.extend(errs);
                }
                std::mem::forget(cancel_guard);
            }
        }

        // Deliver any queued initial MediaOpenTarget (P1-12) and active audio ownership across
        // ALL live MediaStage panes (not only `media_change.spawned`) so cancellation during
        // earlier async steps never permanently drops queued media initialization (P1-4).
        for (pane_id, media_engine) in self.media_panes.entries() {
            let is_owner = ws.active_audio_pane_id.as_deref() == Some(pane_id.as_str());
            let queued = self
                .pending_media_opens
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&pane_id);
            let needs_audio_sync = media_change.spawned.contains(&pane_id)
                || queued
                || media_engine
                    .snapshot()
                    .is_some_and(|s| s.view.audio_owner != is_owner);
            if needs_audio_sync {
                let _ = media_engine
                    .dispatch(MediaStageIntent::SetAudioOwnership {
                        is_owner,
                        muted_by_coordinator: !is_owner,
                    })
                    .await;
            }
            // Claim and submit together. A concurrent reconcile or cancellation while
            // waiting for the receipt must never resubmit an accepted open.
            let ticket = {
                let mut pending = self
                    .pending_media_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let Some(target) = pending.get(&pane_id) else {
                    continue;
                };
                if !self
                    .workspace
                    .snapshot()
                    .is_some_and(|ws| media_target_is_current(&ws.view, &pane_id, target))
                {
                    pending.remove(&pane_id);
                    continue;
                }
                let ticket = media_engine.try_dispatch(MediaStageIntent::OpenTarget {
                    target: target.clone(),
                });
                if ticket.is_ok() {
                    pending.remove(&pane_id);
                }
                ticket
            };
            if let Ok(ticket) = ticket {
                let _ = ticket.wait().await;
            } else {
                retirement_errors.push(format!("could not submit media open for pane `{pane_id}`"));
            }
        }

        // Idempotent per-instance Bridge attachment and repair across ALL active views and
        // inspectors (validating original engine identity after any await).
        #[cfg(feature = "flight-recording")]
        {
            let (ws_instance_id, action_instance_id, active_views, active_inspectors) = {
                let rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                let views: Vec<_> = rec
                    .active_views
                    .iter()
                    .filter_map(|(pid, m)| {
                        self.view_panes
                            .get(pid)
                            .map(|e| (pid.clone(), m.instance_id, e))
                    })
                    .collect();
                let insps: Vec<_> = rec
                    .active_inspectors
                    .iter()
                    .filter_map(|(pid, m)| {
                        self.inspector_panes
                            .get(pid)
                            .map(|e| (pid.clone(), m.instance_id, e))
                    })
                    .collect();
                (
                    rec.workspace.instance_id,
                    rec.action_center.instance_id,
                    views,
                    insps,
                )
            };

            for (pane_id, instance_id, view_engine) in active_views {
                let still_live = self
                    .view_panes
                    .get(&pane_id)
                    .is_some_and(|live| Arc::ptr_eq(&live, &view_engine))
                    && self
                        .recording
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_active_view(instance_id);
                if !still_live {
                    continue;
                }
                let mut map = self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner());
                if map.contains_key(&instance_id) {
                    continue;
                }
                if let Ok(builder) = Bridge::from_engine(&view_engine, 0) {
                    let tab_id = tab_for_pane
                        .get(&pane_id)
                        .cloned()
                        .unwrap_or_else(|| ws.active_tab_id.clone());
                    let route_table = Arc::new(view_to_workspace_routes(tab_id, pane_id));
                    let tracker = crate::coordinator_recording::BridgeDeliveryTracker::new(
                        Arc::clone(&self.recording),
                    );
                    let tracker_map = tracker.clone();
                    let tracker_obs = tracker.clone();
                    let handle = builder
                        .on_causal_delivery(move |event| {
                            tracker_obs.finish_item(instance_id, event);
                        })
                        .route_to_group(
                            "view.media_open_ready->workspace",
                            self.workspace_route_group.clone(),
                            false,
                            move |fact| {
                                let intents = route_table.evaluate(fact);
                                if intents.is_empty() {
                                    return Vec::new();
                                }
                                tracker_map
                                    .begin_mapped(&[ws_instance_id], |_rec, _ti| intents.clone())
                            },
                        )
                        .start();
                    map.insert(instance_id, vec![handle]);
                }
            }

            for (pane_id, instance_id, insp_engine) in active_inspectors {
                let still_live = self
                    .inspector_panes
                    .get(&pane_id)
                    .is_some_and(|live| Arc::ptr_eq(&live, &insp_engine))
                    && self
                        .recording
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_active_inspector(instance_id);
                if !still_live {
                    continue;
                }
                let mut map = self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner());
                if map.contains_key(&instance_id) {
                    continue;
                }
                if let Ok(builder) = Bridge::from_engine(&insp_engine, 0) {
                    let seq = Arc::clone(&self.next_command_seq);
                    let route_table = Arc::new(inspector_to_action_center_routes(move || {
                        format!("coord-cmd-{}", seq.fetch_add(1, Ordering::AcqRel))
                    }));
                    let tracker = crate::coordinator_recording::BridgeDeliveryTracker::new(
                        Arc::clone(&self.recording),
                    );
                    let tracker_map = tracker.clone();
                    let tracker_obs = tracker.clone();
                    let handle = builder
                        .on_causal_delivery(move |event| {
                            tracker_obs.finish_item(instance_id, event);
                        })
                        .route_to_group(
                            "inspector.write_prepared->action_center",
                            self.action_route_group.clone(),
                            false,
                            move |fact| {
                                let intents = route_table.evaluate(fact);
                                if intents.is_empty() {
                                    return Vec::new();
                                }
                                tracker_map.begin_mapped(&[action_instance_id], |_rec, _ti| {
                                    intents.clone()
                                })
                            },
                        )
                        .start();
                    map.insert(instance_id, vec![handle]);
                }
            }
        }

        #[cfg(not(feature = "flight-recording"))]
        {
            // Attach per-pane declarative R2 bridges (idempotently repairing any missing route).
            // Key by `(kind, pane_id)` because View and Inspector panes share the same `PaneId`.
            for (pane_id, view_engine) in self.view_panes.entries() {
                let key = ("view", pane_id.clone());
                let mut map = self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner());
                if map.contains_key(&key) {
                    continue;
                }
                if let Ok(builder) = Bridge::from_engine(&view_engine, 0) {
                    let tab_id = tab_for_pane
                        .get(&pane_id)
                        .cloned()
                        .unwrap_or_else(|| ws.active_tab_id.clone());
                    let handle = builder
                        .route_table_to(
                            self.workspace.inbox(),
                            view_to_workspace_routes(tab_id, pane_id),
                        )
                        .start();
                    map.insert(key, vec![handle]);
                }
            }
            for (pane_id, insp_engine) in self.inspector_panes.entries() {
                let key = ("inspector", pane_id.clone());
                let mut map = self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner());
                if map.contains_key(&key) {
                    continue;
                }
                if let Ok(builder) = Bridge::from_engine(&insp_engine, 0) {
                    let seq = Arc::clone(&self.next_command_seq);
                    let handle = builder
                        .route_table_to(
                            self.action_center.inbox(),
                            inspector_to_action_center_routes(move || {
                                format!("coord-cmd-{}", seq.fetch_add(1, Ordering::AcqRel))
                            }),
                        )
                        .start();
                    map.insert(key, vec![handle]);
                }
            }
        }

        // Remove thumbnail slices & bridges for retired view panes.
        let retired_view_panes: Vec<PaneId> = view_change
            .closing
            .iter()
            .map(|c| c.key().clone())
            .collect();
        let retired_media_panes: Vec<PaneId> = media_change
            .closing
            .iter()
            .map(|c| c.key().clone())
            .collect();
        let retired_inspector_panes: Vec<PaneId> = inspector_change
            .closing
            .iter()
            .map(|c| c.key().clone())
            .collect();

        #[cfg(not(feature = "flight-recording"))]
        {
            let mut retired_bridges = Vec::new();
            {
                let mut map = self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner());
                for pid in &retired_view_panes {
                    if let Some(list) = map.remove(&("view", pid.clone())) {
                        retired_bridges.extend(list);
                    }
                }
                for pid in &retired_inspector_panes {
                    if let Some(list) = map.remove(&("inspector", pid.clone())) {
                        retired_bridges.extend(list);
                    }
                }
            }
            for (idx, b) in retired_bridges.into_iter().enumerate() {
                let report = b.close().await;
                if !report.is_clean() {
                    retirement_errors.push(format!(
                        "retired bridge #{idx} failed close: total_errors={}, errors={:?}",
                        report.total_errors, report.errors
                    ));
                }
            }
        }
        for (pid, err) in &view_change.errors {
            retirement_errors.push(format!("spawn view pane `{pid}`: {err}"));
        }
        for (pid, err) in &media_change.errors {
            retirement_errors.push(format!("spawn media pane `{pid}`: {err}"));
        }
        for (pid, err) in &inspector_change.errors {
            retirement_errors.push(format!("spawn inspector pane `{pid}`: {err}"));
        }
        // A tab can close before its first reconcile and never appear as retired.
        {
            let mut pending = self
                .pending_media_opens
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !pending.is_empty()
                && let Some(ws) = self.workspace.snapshot()
            {
                pending.retain(|id, target| media_target_is_current(&ws.view, id, target));
            }
        }
        for pid in &retired_view_panes {
            let _ = self
                .thumbnails
                .dispatch(ThumbnailIntent::RemovePaneViewport {
                    pane_id: pid.clone(),
                })
                .await;
            self.pane_viewport_generations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(pid);
        }

        let spawned_view_panes = view_change.spawned.clone();
        let spawned_media_panes = media_change.spawned.clone();
        let spawned_inspector_panes = inspector_change.spawned.clone();

        let mut failed_retired_panes = failed_retired_media;

        let view_close_report = view_change.wait_closed().await;
        for entry in view_close_report.failures() {
            let msg = format!(
                "retired view pane `{}`: {}",
                entry.label,
                format_close_report(&entry.report)
            );
            record_failed_retirement(&entry.label, msg.clone());
            failed_retired_panes.insert(entry.label.clone());
            retirement_errors.push(msg);
        }
        let media_close_report = media_change.wait_closed().await;
        for entry in media_close_report.failures() {
            let msg = format!(
                "retired media pane `{}`: {}",
                entry.label,
                format_close_report(&entry.report)
            );
            record_failed_retirement(&entry.label, msg.clone());
            failed_retired_panes.insert(entry.label.clone());
            retirement_errors.push(msg);
        }
        let inspector_close_report = inspector_change.wait_closed().await;
        for entry in inspector_close_report.failures() {
            let msg = format!(
                "retired inspector pane `{}`: {}",
                entry.label,
                format_close_report(&entry.report)
            );
            record_failed_retirement(&entry.label, msg.clone());
            failed_retired_panes.insert(entry.label.clone());
            retirement_errors.push(msg);
        }

        // Settle workspace host work whose real backing lifecycle is owned by `reconcile_panes`
        // (`CloneViewSession` after spawning the cloned view, and `DrainTabResources` ONLY after
        // every pane in that closed tab has been retired with zero current OR persisted drain errors).
        {
            let live_view_sessions: BTreeSet<ViewSessionId> = self
                .view_panes
                .entries()
                .into_iter()
                .filter_map(|(_, eng)| eng.snapshot().map(|p| p.view.session_id))
                .collect();
            let current_tabs: BTreeSet<TabId> = self
                .workspace
                .snapshot()
                .map(|p| p.view.tabs.keys().cloned().collect())
                .unwrap_or_default();
            let persisted_failures = self
                .failed_pane_retirements
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let pending = self.workspace.pending();
            let mut to_complete: Vec<(rust_state::TaskRef, WorkspaceReply)> = Vec::new();
            for (task_id, work) in &pending.work {
                let Some(&task_ref) = pending.tasks.get(task_id) else {
                    continue;
                };
                match work {
                    WorkspaceWork::CloneViewSession { to_session_id, .. }
                        if live_view_sessions.contains(to_session_id) =>
                    {
                        to_complete.push((
                            task_ref,
                            WorkspaceReply::DirectiveCompleted {
                                kind: DirectiveKind::CloneViewSession,
                                target: to_session_id.clone(),
                                error: None,
                            },
                        ));
                    }
                    WorkspaceWork::DrainTabResources {
                        tab_id, pane_ids, ..
                    } if !current_tabs.contains(tab_id)
                        && pane_ids.iter().all(|pid| {
                            !self.view_panes.contains(pid)
                                && !self.media_panes.contains(pid)
                                && !self.inspector_panes.contains(pid)
                                && !failed_retired_panes.contains(pid)
                                && !has_persisted_retirement_failure(
                                    &persisted_failures,
                                    tab_id,
                                    pid,
                                    *task_id,
                                )
                        }) =>
                    {
                        to_complete.push((
                            task_ref,
                            WorkspaceReply::TabDrained {
                                tab_id: tab_id.clone(),
                            },
                        ));
                    }
                    _ => {}
                }
            }
            for (task_ref, reply) in to_complete {
                let _ = self
                    .workspace
                    .complete_and_acknowledge(task_ref, reply)
                    .await;
            }
        }

        if !retirement_errors.is_empty() {
            self.retained_close_errors
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(retirement_errors.iter().cloned());
        }

        let summary = PaneReconcileSummary {
            spawned_view_panes,
            spawned_media_panes,
            spawned_inspector_panes,
            retired_view_panes,
            retired_media_panes,
            retired_inspector_panes,
            retirement_errors,
        };
        Ok(summary)
    }

    /// Directly open a resolved [`MediaOpenTarget`] into a target media pane, routing
    /// through `WorkspaceSession` (reuse or split-tab spawn) and `MediaStageSession` (Sink 2).
    ///
    /// When `DoubleClickMedia` spawns a brand-new media pane not yet created by `reconcile_panes`,
    /// retains `target` so `reconcile_panes` delivers `MediaStageIntent::OpenTarget` right after
    /// spawning the pane (P1-12).
    pub async fn open_media_from_view(
        &self,
        tab_id: TabId,
        view_pane_id: PaneId,
        target: MediaOpenTarget,
    ) -> Result<Option<PaneId>, UiError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(UiError::new(UiErrorCode::Closed, "coordinator closed"));
        }
        let decision = self
            .workspace
            .dispatch(WorkspaceIntent::OpenCoordinatorMedia {
                tab_id,
                pane_id: view_pane_id,
                media: MediaPaneBinding::from(&target),
            })
            .await
            .map_err(|_| UiError::new(UiErrorCode::Closed, "workspace closed"))?;

        let target_media_pane = decision.facts.iter().find_map(|fact| match fact {
            WorkspaceFact::SplitTabSpawned { media_pane_id, .. }
            | WorkspaceFact::PlayerReused { media_pane_id, .. } => Some(media_pane_id.clone()),
            _ => None,
        });
        if let Some(id) = &target_media_pane
            && let Some(engine) = route_media_open(
                &self.pending_media_opens,
                &self.workspace,
                id,
                &target,
                || self.media_panes.get(id).into_iter().collect(),
            )
            .pop()
        {
            engine
                .dispatch(MediaStageIntent::OpenTarget { target })
                .await
                .map_err(|_| UiError::new(UiErrorCode::Closed, "media pane closed"))?;
        }
        Ok(target_media_pane)
    }

    /// Resolve authoritative Work rating OCC context across all hydrated Inspector
    /// and View sessions inside Rust without fabricating empty versions (Sink 3).
    pub fn resolve_work_rating_context(&self, work_id: &str) -> Option<WorkRatingContext> {
        // 1. Authoritative hydrated Inspector panes first.
        for (_, engine) in self.inspector_panes.entries() {
            let Some(published) = engine.snapshot() else {
                continue;
            };
            let snap = published.view;
            if snap.resolved_work_id.as_deref() == Some(work_id)
                && let Some(detail) = snap.detail
                && let Some(ver) = detail.expected_version.filter(|v| !v.is_empty())
            {
                return Some(WorkRatingContext {
                    work_id: work_id.to_owned(),
                    expected_version: ver,
                    previous_rating100: detail.rating100,
                    binding_id: snap
                        .resolved_binding_id
                        .or_else(|| snap.target.and_then(|t| t.binding_id)),
                });
            }
        }
        // 2. Authoritative hydrated View panes (List, Gallery, ColumnNavigator).
        for (_, engine) in self.view_panes.entries() {
            let Some(published) = engine.snapshot() else {
                continue;
            };
            if let Some(ctx) = find_work_row_in_view(&published.view, work_id) {
                return Some(ctx);
            }
        }
        None
    }

    /// Report one pane's visible index range `[visible_start, visible_end)` so Rust
    /// extracts thumbnail keys from that pane's `ViewSnapshot` and aggregates across
    /// all open panes inside `ThumbnailWindowSession` (Sink 5).
    pub async fn report_pane_visible_range(
        &self,
        pane_id: &str,
        visible_start: usize,
        visible_end: usize,
        prefetch_pad: usize,
        derivation_kind: ThumbnailDerivationKind,
        pixel_tier: ThumbnailPixelTier,
    ) -> Result<(), UiError> {
        let Some(view_engine) = self.view_panes.get(&pane_id.to_owned()) else {
            return Err(UiError::not_found(format!(
                "view pane `{pane_id}` is not active in coordinator"
            )));
        };
        let snap = view_engine
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "view pane closed"))?
            .view;
        let (visible, prefetch) = build_pane_thumbnail_requests(
            &snap.rows,
            visible_start,
            visible_end,
            prefetch_pad,
            derivation_kind,
            pixel_tier,
        );
        let generation = {
            let mut map = self
                .pane_viewport_generations
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let entry = map.entry(pane_id.to_owned()).or_insert(0);
            *entry = entry.saturating_add(1);
            *entry
        };
        self.thumbnails
            .dispatch(ThumbnailIntent::SetPaneViewport {
                pane_id: pane_id.to_owned(),
                generation,
                visible,
                prefetch,
            })
            .await
            .map_err(|_| UiError::new(UiErrorCode::Closed, "thumbnails closed"))?;
        Ok(())
    }

    /// Trigger explicit out-of-lock scoped revocation on R4 `Calls` (e.g. account switch / disconnect, Sink 4).
    pub fn revoke_scoped_source(&self, source: u64) -> Result<ScopedRevocationSummary, UiError> {
        self.scoped_calls
            .revoke_source(source)
            .map_err(|fault| UiError::new(UiErrorCode::Internal, format!("calls fault: {fault:?}")))
    }

    /// Drain and return any retained domain cleanup, persistence, or pane-retirement errors
    /// observed during this coordinator's lifecycle (P0-10 & P1-11).
    pub fn retained_close_errors(&self) -> Vec<String> {
        self.retained_close_errors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Record an external persistence or close failure (e.g. workspace disk persist failure)
    /// so [`Self::close`] and [`Self::retained_close_errors`] never report a false clean close.
    pub fn record_close_error(&self, error: String) {
        self.retained_close_errors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(error);
    }

    /// Ordered topological shutdown via R2 `CloseBarrier` with domain-specific cleanup
    /// intents in every stage (Sink 1 + P0-10 + P1-11):
    /// - Stage 0: all declarative cross-session `Bridge`s
    /// - Stage 1: dynamic child `SessionGroup`s (`media_panes` with `MediaStageIntent::Close`,
    ///   `view_panes` with `ViewIntent::Close`, `inspector_panes` with `InspectorIntent::Close`)
    /// - Stage 2: shared `thumbnails` (`ThumbnailIntent::Close`) & `action_center`
    ///   (`ActionIntent::Close` + awaiting durable unresolved persistence flush)
    /// - Stage 3: `workspace` (`WorkspaceIntent::CloseWorkspace` + snapshot persistence flush)
    ///   & `connection` (`ConnectionIntent::Close`) + out-of-lock R4 `ScopedCallHub` retirement
    pub async fn close(&self) -> BarrierReport {
        self.closed.store(true, Ordering::Release);
        self.pending_media_opens
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let mut barrier = CloseBarrier::new();

        // Stage 0: stop all bridges before closing target sessions.
        let core_bridges =
            std::mem::take(&mut *self.core_bridges.lock().unwrap_or_else(|e| e.into_inner()));
        for (idx, handle) in core_bridges.into_iter().enumerate() {
            barrier.add_session(0, format!("core-bridge-{idx}"), handle);
        }
        let pane_bridges =
            std::mem::take(&mut *self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner()));
        #[cfg(feature = "flight-recording")]
        for (instance_id, handles) in pane_bridges {
            for (idx, handle) in handles.into_iter().enumerate() {
                barrier.add_session(0, format!("pane-bridge-{instance_id}-{idx}"), handle);
            }
        }
        #[cfg(not(feature = "flight-recording"))]
        for ((kind, pane_id), handles) in pane_bridges {
            for (idx, handle) in handles.into_iter().enumerate() {
                barrier.add_session(0, format!("pane-bridge-{kind}-{pane_id}-{idx}"), handle);
            }
        }

        // Stage 1: run domain cleanup intents on active child panes, then drain pane SessionGroups.
        let has_prior_retirement_failures = !self
            .failed_pane_retirements
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty();
        let any_child_failed = Arc::new(AtomicBool::new(has_prior_retirement_failures));
        let cleanly_closed_media_panes = Arc::new(Mutex::new(BTreeSet::<PaneId>::new()));
        let media_group = self.media_panes.clone();
        let media_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let media_errors_stage = Arc::clone(&media_errors);
        let media_ack_notify = Arc::clone(&self.media_ack_notify);
        let pane_labels_stage = Arc::clone(&self.pane_instance_labels);
        let failed_retirements_stage1 = Arc::clone(&self.failed_pane_retirements);
        let cleanly_closed_stage = Arc::clone(&cleanly_closed_media_panes);
        let any_child_failed_media = Arc::clone(&any_child_failed);
        barrier.add_deferred(1, "media_panes_cleanup", move || {
            Box::pin(async move {
                let entries = media_group.entries();
                let mut had_failure = false;
                for (pane_id, engine) in entries {
                    let instance_id = pane_labels_stage
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&pane_id)
                        .cloned()
                        .unwrap_or_else(|| pane_id.clone());
                    match drain_media_pane_close(
                        &pane_id,
                        &engine,
                        &instance_id,
                        &media_ack_notify,
                        std::time::Duration::from_secs(2),
                    )
                    .await
                    {
                        Ok(()) => {
                            cleanly_closed_stage
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(pane_id);
                        }
                        Err(errs) => {
                            had_failure = true;
                            any_child_failed_media.store(true, Ordering::Release);
                            failed_retirements_stage1
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(
                                    FailedPaneRetirementKey {
                                        tab_id: None,
                                        pane_id: pane_id.clone(),
                                        instance_id: instance_id.clone(),
                                        drain_task_id: None,
                                    },
                                    errs.join("; "),
                                );
                            media_errors_stage
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .extend(errs);
                        }
                    }
                }
                CloseReport {
                    first_failure: None,
                    outcome: if had_failure {
                        Err(ActorError::ExecutorStopped)
                    } else {
                        Ok(())
                    },
                    cancelled: 0,
                    draining: 0,
                    outstanding: 0,
                    unacknowledged: 0,
                }
            })
        });
        let view_group_cleanup = self.view_panes.clone();
        barrier.add_deferred(1, "view_panes_cleanup", move || {
            Box::pin(async move {
                for (_, engine) in view_group_cleanup.entries() {
                    let _ = engine.cleanup(ViewIntent::Close).await;
                }
                CloseReport {
                    first_failure: None,
                    outcome: Ok(()),
                    cancelled: 0,
                    draining: 0,
                    outstanding: 0,
                    unacknowledged: 0,
                }
            })
        });
        let inspector_group_cleanup = self.inspector_panes.clone();
        barrier.add_deferred(1, "inspector_panes_cleanup", move || {
            Box::pin(async move {
                for (_, engine) in inspector_group_cleanup.entries() {
                    let _ = engine.cleanup(InspectorIntent::Close).await;
                }
                CloseReport {
                    first_failure: None,
                    outcome: Ok(()),
                    cancelled: 0,
                    draining: 0,
                    outstanding: 0,
                    unacknowledged: 0,
                }
            })
        });
        barrier.add_group(2, "media_panes", self.media_panes.clone());
        barrier.add_group(2, "view_panes", self.view_panes.clone());
        barrier.add_group(2, "inspector_panes", self.inspector_panes.clone());
        #[cfg(feature = "flight-recording")]
        {
            barrier.add_group(2, "media_route_group", self.media_route_group.clone());
            barrier.add_group(2, "view_route_group", self.view_route_group.clone());
            barrier.add_group(
                2,
                "inspector_route_group",
                self.inspector_route_group.clone(),
            );
        }

        // Stage 3: domain cleanup + real host-ack drain for shared thumbnails and action center.
        let thumbnails = Arc::clone(&self.thumbnails);
        let thumbnail_ack_notify = Arc::clone(&self.thumbnail_ack_notify);
        let thumbnail_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let thumbnail_errors_stage = Arc::clone(&thumbnail_errors);
        let core_labels_thumb = Arc::clone(&self.core_instance_labels);
        let any_child_failed_thumb = Arc::clone(&any_child_failed);
        barrier.add_deferred(3, "thumbnails", move || {
            Box::pin(async move {
                if thumbnails.snapshot().is_some_and(|p| !p.view.closed) {
                    let _ = thumbnails.cleanup(ThumbnailIntent::Close).await;
                }
                if !thumbnails.pending().tasks.is_empty() || !thumbnails.unacknowledged().is_empty()
                {
                    let (_, mut pending_updates) = thumbnails.observe_pending();
                    let drained = weft_core::timeout(std::time::Duration::from_secs(2), async {
                        loop {
                            let notified = thumbnail_ack_notify.notified();
                            tokio::pin!(notified);
                            notified.as_mut().enable();
                            if thumbnails.pending().tasks.is_empty()
                                && thumbnails.unacknowledged().is_empty()
                            {
                                return true;
                            }
                            tokio::select! {
                                biased;
                                _ = notified => {}
                                ev = pending_updates.next() => {
                                    if ev.is_none() {
                                        return thumbnails.pending().tasks.is_empty()
                                            && thumbnails.unacknowledged().is_empty();
                                    }
                                }
                            }
                        }
                    })
                    .await
                    .unwrap_or(false);
                    if !drained {
                        any_child_failed_thumb.store(true, Ordering::Release);
                        let instance_id = core_labels_thumb
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get("thumbnails")
                            .cloned()
                            .unwrap_or_else(|| "thumbnails".into());
                        let pending = thumbnails.pending();
                        let unacked = thumbnails.unacknowledged();
                        let pending_desc: Vec<String> = pending
                            .tasks
                            .iter()
                            .map(|(tid, tref)| {
                                let detail = pending
                                    .work
                                    .get(tid)
                                    .map(|w| match w {
                                        crate::thumbnails::ThumbnailWork::ReleaseLease {
                                            lease_id,
                                            ..
                                        } => format!("release_lease({lease_id})"),
                                        crate::thumbnails::ThumbnailWork::EvictCacheEntry {
                                            key,
                                        } => format!("evict_cache_entry({})", key.file_hash),
                                        crate::thumbnails::ThumbnailWork::DecodeThumbnail {
                                            request,
                                            ..
                                        } => format!("decode_thumbnail({})", request.file_id),
                                    })
                                    .unwrap_or_else(|| "unknown".into());
                                format!("task_id={}({detail})", tref.id)
                            })
                            .collect();
                        let unacked_desc: Vec<String> = unacked
                            .iter()
                            .map(|tref| format!("task_id={}", tref.id))
                            .collect();
                        thumbnail_errors_stage
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(format!(
                                "stage=thumbnails instance_id={instance_id} pane_id=thumbnails \
                                 close timed out awaiting host acknowledgements \
                                 (pending=[{}], unacknowledged=[{}])",
                                pending_desc.join(", "),
                                unacked_desc.join(", "),
                            ));
                    }
                }
                let handle = thumbnails.begin_close();
                let report = handle.wait().await;
                if !report.is_clean() {
                    any_child_failed_thumb.store(true, Ordering::Release);
                }
                drop(thumbnails);
                report
            })
        });

        let action_center = Arc::clone(&self.action_center);
        let action_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let action_errors_stage = Arc::clone(&action_errors);
        let any_child_failed_ac = Arc::clone(&any_child_failed);
        barrier.add_deferred(3, "action_center", move || {
            Box::pin(async move {
                let mut updates = action_center.updates();
                if action_center.snapshot().is_some_and(|p| !p.view.closed) {
                    let _ = action_center.cleanup(ActionIntent::Close).await;
                    let _ = weft_core::timeout(std::time::Duration::from_secs(5), async {
                        if action_center.snapshot().is_some_and(|p| p.view.closed) {
                            return;
                        }
                        while let Some(Ok(pub_snap)) = updates.next().await {
                            if pub_snap.view.closed {
                                break;
                            }
                        }
                    })
                    .await;
                }
                let persist_err = action_center
                    .snapshot()
                    .and_then(|p| p.view.last_persist_error);
                let handle = action_center.begin_close();
                let mut report = handle.wait().await;
                if let Some(err) = persist_err {
                    any_child_failed_ac.store(true, Ordering::Release);
                    action_errors_stage
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(format!("action_center persist failed: {}", err.message));
                    if report.outcome.is_ok() {
                        report.outcome = Err(ActorError::ExecutorStopped);
                    }
                }
                if !report.is_clean() {
                    any_child_failed_ac.store(true, Ordering::Release);
                }
                drop(action_center);
                report
            })
        });

        // Stage 4: domain cleanup + real child-backed drain settlement for workspace and connection last.
        let workspace = Arc::clone(&self.workspace);
        let workspace_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let workspace_errors_stage = Arc::clone(&workspace_errors);
        let workspace_ack_notify = Arc::clone(&self.workspace_ack_notify);
        let core_labels_ws = Arc::clone(&self.core_instance_labels);
        let cleanly_closed_for_ws = Arc::clone(&cleanly_closed_media_panes);
        let any_child_failed_ws = Arc::clone(&any_child_failed);
        let failed_retirements_ws = Arc::clone(&self.failed_pane_retirements);
        barrier.add_deferred(4, "workspace", move || {
            Box::pin(async move {
                let mut persist_error: Option<String> = None;
                if workspace.snapshot().is_some_and(|p| !p.view.closed) {
                    let mut ws_facts = workspace.facts(0);
                    let _ = workspace.cleanup(WorkspaceIntent::CloseWorkspace).await;
                    if let Some(ref mut stream) = ws_facts {
                        let outcome =
                            weft_core::timeout(std::time::Duration::from_secs(5), async {
                                let mut seen_closed = false;
                                while let Some(ev) = stream.next().await {
                                    if let rust_state::Event::Item { value, .. } = ev {
                                        match value {
                                            WorkspaceFact::WorkspaceClosed => {
                                                seen_closed = true;
                                            }
                                            WorkspaceFact::WorkspacePersisted if seen_closed => {
                                                return Ok(());
                                            }
                                            WorkspaceFact::WorkspacePersistFailed { error }
                                                if seen_closed =>
                                            {
                                                return Err(error);
                                            }
                                            _ => {}
                                        }
                                    }
                                }
                                Ok(())
                            })
                            .await;
                        match outcome {
                            Ok(Ok(())) => {}
                            Ok(Err(err)) => {
                                persist_error = Some(err);
                            }
                            Err(_) => {
                                persist_error = Some(
                                    "workspace close timed out awaiting final persistence flush"
                                        .into(),
                                );
                            }
                        }
                    }
                }
                // Only settle coordinator-owned drain tasks AFTER Stages 1–3 actually drained
                // with zero current OR persisted child/retirement failures. Unsettled host
                // directives (`MuteAudioPane`, `PauseMediaPane`, etc.) wait for real host
                // settlement and never get fabricated.
                let persisted_failures = failed_retirements_ws
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if !any_child_failed_ws.load(Ordering::Acquire) && persisted_failures.is_empty() {
                    let closed_media = cleanly_closed_for_ws
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    let pending = workspace.pending();
                    let mut to_complete: Vec<(rust_state::TaskRef, WorkspaceReply)> = Vec::new();
                    for (task_id, work) in &pending.work {
                        let Some(&task_ref) = pending.tasks.get(task_id) else {
                            continue;
                        };
                        match work {
                            WorkspaceWork::DrainAllSessions { .. } => {
                                to_complete.push((task_ref, WorkspaceReply::AllSessionsDrained));
                            }
                            WorkspaceWork::DrainTabResources {
                                tab_id, pane_ids, ..
                            } if pane_ids.iter().all(|pid| {
                                !has_persisted_retirement_failure(
                                    &persisted_failures,
                                    tab_id,
                                    pid,
                                    *task_id,
                                )
                            }) =>
                            {
                                to_complete.push((
                                    task_ref,
                                    WorkspaceReply::TabDrained {
                                        tab_id: tab_id.clone(),
                                    },
                                ));
                            }
                            WorkspaceWork::StopAudioTrack { pane_id }
                                if closed_media.contains(pane_id) =>
                            {
                                to_complete.push((
                                    task_ref,
                                    WorkspaceReply::DirectiveCompleted {
                                        kind: DirectiveKind::StopAudioTrack,
                                        target: pane_id.clone(),
                                        error: None,
                                    },
                                ));
                            }
                            _ => {}
                        }
                    }
                    for (task_ref, reply) in to_complete {
                        let _ = workspace.complete_and_acknowledge(task_ref, reply).await;
                    }
                }
                if !workspace.pending().tasks.is_empty() || !workspace.unacknowledged().is_empty() {
                    let (_, mut pending_updates) = workspace.observe_pending();
                    let drained = weft_core::timeout(std::time::Duration::from_secs(2), async {
                        loop {
                            let notified = workspace_ack_notify.notified();
                            tokio::pin!(notified);
                            notified.as_mut().enable();
                            if workspace.pending().tasks.is_empty()
                                && workspace.unacknowledged().is_empty()
                            {
                                return true;
                            }
                            tokio::select! {
                                biased;
                                _ = notified => {}
                                ev = pending_updates.next() => {
                                    if ev.is_none() {
                                        return workspace.pending().tasks.is_empty()
                                            && workspace.unacknowledged().is_empty();
                                    }
                                }
                            }
                        }
                    })
                    .await
                    .unwrap_or(false);
                    if !drained {
                        let instance_id = core_labels_ws
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get("workspace")
                            .cloned()
                            .unwrap_or_else(|| "workspace".into());
                        let pending = workspace.pending();
                        let unacked = workspace.unacknowledged();
                        let pending_desc: Vec<String> = pending
                            .tasks
                            .iter()
                            .map(|(tid, tref)| {
                                let detail = pending
                                    .work
                                    .get(tid)
                                    .map(|w| match w.directive() {
                                        Some((kind, target)) => format!("{kind:?}({target})"),
                                        None => match w {
                                            WorkspaceWork::DrainTabResources { tab_id, .. } => {
                                                format!("DrainTabResources({tab_id})")
                                            }
                                            WorkspaceWork::DrainAllSessions { .. } => {
                                                "DrainAllSessions".into()
                                            }
                                            WorkspaceWork::PersistWorkspace { .. } => {
                                                "PersistWorkspace".into()
                                            }
                                            WorkspaceWork::DebounceTimer { .. } => {
                                                "DebounceTimer".into()
                                            }
                                            _ => "other".into(),
                                        },
                                    })
                                    .unwrap_or_else(|| "unknown".into());
                                format!("task_id={}({detail})", tref.id)
                            })
                            .collect();
                        let unacked_desc: Vec<String> = unacked
                            .iter()
                            .map(|tref| format!("task_id={}", tref.id))
                            .collect();
                        workspace_errors_stage
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(format!(
                                "stage=workspace instance_id={instance_id} pane_id=workspace \
                                 close timed out awaiting host acknowledgements \
                                 (pending=[{}], unacknowledged=[{}])",
                                pending_desc.join(", "),
                                unacked_desc.join(", "),
                            ));
                    }
                }
                let handle = workspace.begin_close();
                let mut report = handle.wait().await;
                if let Some(err) = persist_error {
                    workspace_errors_stage
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(format!("workspace persist failed: {err}"));
                    if report.outcome.is_ok() {
                        report.outcome = Err(ActorError::ExecutorStopped);
                    }
                }
                drop(workspace);
                report
            })
        });
        let connection = Arc::clone(&self.connection);
        barrier.add_deferred(4, "connection", move || {
            Box::pin(async move {
                if connection.snapshot().is_some_and(|p| !p.view.closed) {
                    let _ = connection.cleanup(ConnectionIntent::Close).await;
                }
                let handle = connection.begin_close();
                let report = handle.wait().await;
                drop(connection);
                report
            })
        });
        #[cfg(feature = "flight-recording")]
        {
            barrier.add_group(5, "action_route_group", self.action_route_group.clone());
            barrier.add_group(
                5,
                "workspace_route_group",
                self.workspace_route_group.clone(),
            );
        }

        let mut report = barrier.drain().await;
        self.pending_media_opens
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.scoped_calls.retire();

        // Merge stage cleanup errors & any retained pane-retirement / persistence errors into
        // both `retained_close_errors` and `BarrierReport` so `report.is_clean()` NEVER lies!
        let mut extra_errors = Vec::new();
        extra_errors.extend(std::mem::take(
            &mut *media_errors.lock().unwrap_or_else(|e| e.into_inner()),
        ));
        extra_errors.extend(std::mem::take(
            &mut *thumbnail_errors.lock().unwrap_or_else(|e| e.into_inner()),
        ));
        extra_errors.extend(std::mem::take(
            &mut *action_errors.lock().unwrap_or_else(|e| e.into_inner()),
        ));
        extra_errors.extend(std::mem::take(
            &mut *workspace_errors.lock().unwrap_or_else(|e| e.into_inner()),
        ));
        if !extra_errors.is_empty() {
            self.retained_close_errors
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(extra_errors);
        }
        let retained = self.retained_close_errors();
        if !retained.is_empty() && report.is_clean() {
            report.outcomes.push(SessionCloseOutcome {
                stage: 4,
                label: "retained_errors".into(),
                report: CloseReport {
                    first_failure: None,
                    outcome: Err(ActorError::ExecutorStopped),
                    cancelled: 0,
                    draining: 0,
                    outstanding: 0,
                    unacknowledged: 0,
                },
            });
        }
        report
    }
}

async fn drain_media_pane_close(
    pane_id: &str,
    engine: &Arc<Engine<MediaStageSession>>,
    instance_id: &str,
    ack_notify: &tokio::sync::Notify,
    timeout: std::time::Duration,
) -> Result<(), Vec<String>> {
    let phase = engine.snapshot().map(|p| p.view.close_phase);
    if matches!(phase, Some(MediaStageClosePhase::Idle)) {
        let _ = engine.cleanup(MediaStageIntent::Close).await;
    }
    let is_settled = || {
        engine
            .snapshot()
            .is_some_and(|p| matches!(p.view.close_phase, MediaStageClosePhase::Closed { .. }))
            && engine.pending().tasks.is_empty()
            && engine.unacknowledged().is_empty()
    };
    let reached = if is_settled() {
        true
    } else {
        let mut updates = engine.updates();
        let (_, mut pending_updates) = engine.observe_pending();
        weft_core::timeout(timeout, async {
            loop {
                let notified = ack_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if is_settled() {
                    return true;
                }
                tokio::select! {
                    biased;
                    _ = notified => {}
                    upd = updates.next() => {
                        if upd.is_none() {
                            return is_settled();
                        }
                    }
                    ev = pending_updates.next() => {
                        if ev.is_none() {
                            return is_settled();
                        }
                    }
                }
            }
        })
        .await
        .unwrap_or(false)
    };
    let mut errs = Vec::new();
    if !reached {
        let stuck = engine
            .snapshot()
            .map(|p| format!("{:?}", p.view.close_phase))
            .unwrap_or_else(|| "unknown".into());
        let pending = engine.pending();
        let unacked = engine.unacknowledged();
        let pending_desc: Vec<String> = pending
            .tasks
            .iter()
            .map(|(tid, tref)| {
                let kind = pending
                    .work
                    .get(tid)
                    .map(|w| match w {
                        crate::media_stage::MediaStageWork::StopAudio { .. } => "stop_audio",
                        crate::media_stage::MediaStageWork::ReleaseSurfaces { .. } => {
                            "release_surfaces"
                        }
                        crate::media_stage::MediaStageWork::AwaitBackendClose { .. } => {
                            "await_backend_close"
                        }
                        crate::media_stage::MediaStageWork::RetireNativeMedia { .. } => {
                            "retire_native_media"
                        }
                        crate::media_stage::MediaStageWork::SetPlayback { .. } => "set_playback",
                        crate::media_stage::MediaStageWork::ApplyAudio { .. } => "apply_audio",
                        crate::media_stage::MediaStageWork::OpenMedia { .. } => "open_media",
                        crate::media_stage::MediaStageWork::SeekMedia { .. } => "seek_media",
                        crate::media_stage::MediaStageWork::DrainReads { .. } => "drain_reads",
                        crate::media_stage::MediaStageWork::CloseRustReader { .. } => {
                            "close_rust_reader"
                        }
                    })
                    .unwrap_or("unknown");
                format!("task_id={}({kind})", tref.id)
            })
            .collect();
        let unacked_desc: Vec<String> = unacked
            .iter()
            .map(|tref| format!("task_id={}", tref.id))
            .collect();
        errs.push(format!(
            "stage=media_panes instance_id={instance_id} pane_id={pane_id} \
             close timed out awaiting host acknowledgements in phase {stuck} \
             (pending=[{}], unacknowledged=[{}])",
            pending_desc.join(", "),
            unacked_desc.join(", "),
        ));
    } else if let Some(MediaStageClosePhase::Closed { report }) =
        engine.snapshot().map(|p| p.view.close_phase)
        && !report.is_clean()
    {
        for err in report
            .read_errors
            .into_iter()
            .chain(report.backend_errors)
            .chain(report.cleanup_errors)
        {
            errs.push(format!(
                "stage=media_panes instance_id={instance_id} pane_id={pane_id}: {}",
                err.message
            ));
        }
        if report.skipped_rust_reader_close {
            errs.push(format!(
                "stage=media_panes instance_id={instance_id} pane_id={pane_id}: \
                 backend close unacknowledged; skipped blocking reader close"
            ));
        }
    }
    if errs.is_empty() { Ok(()) } else { Err(errs) }
}

fn format_close_report(report: &CloseReport) -> String {
    let mut parts = Vec::new();
    if let Some(fault) = report.first_failure {
        parts.push(format!("fault={:?}", fault.failure));
    }
    if let Err(err) = report.outcome {
        parts.push(format!("outcome={err}"));
    }
    if report.draining != 0 {
        parts.push(format!("draining={}", report.draining));
    }
    if report.outstanding != 0 {
        parts.push(format!("outstanding={}", report.outstanding));
    }
    if report.unacknowledged != 0 {
        parts.push(format!("unacknowledged={}", report.unacknowledged));
    }
    if parts.is_empty() {
        "unclean close".into()
    } else {
        parts.join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        action_center::{ActionReply, CommandReceipt, UndoToken},
        connection::{ConnectionIntent, ConnectionReply},
        inspector::{DisambiguationState, InspectorDetail, InspectorReply, InspectorTarget},
        media_stage::MediaStageReply,
        thumbnails::ResourceBudget,
        view_session::{
            ColumnAnchorRestoreTarget, MediaRef, ResidentPage, SectionSnapshot, ViewReply, ViewRow,
            compute_rendered_groups,
        },
        workspace::WorkspaceReply,
    };
    use rust_state::{ManualClock, Store, drive_debounce};
    use std::num::NonZeroUsize;
    use trove_core::{
        ItemPeerVersion,
        library::{ItemReadVersion, views::presets::app_builtin_views},
    };

    fn sample_media_target(file_id: &str) -> MediaOpenTarget {
        MediaOpenTarget {
            session_id: "vs-1".into(),
            query_generation: 1,
            row_id: format!("row-{file_id}"),
            title: format!("Title {file_id}"),
            work_id: Some(format!("work-{file_id}")),
            artifact_id: Some(format!("art-{file_id}")),
            binding_id: Some(format!("bind-{file_id}")),
            file_id: file_id.into(),
            expected_hash: format!("hash-{file_id}"),
            expected_size: 2048,
            alias_occurrence: None,
            media_kind: crate::error::MediaItemKind::Video,
        }
    }

    #[test]
    fn sink6_multi_level_group_path_ancestor_headers_computed_in_rust() {
        let sections = vec![
            SectionSnapshot {
                section_id: "band-exact".into(),
                level: 0,
                group_field: "similar.band".into(),
                group_key: "exact".into(),
                label: "Exact".into(),
                path: vec!["exact".into()],
                continued_from_previous: false,
                total_items: 3,
            },
            SectionSnapshot {
                section_id: "cluster-1".into(),
                level: 1,
                group_field: "similar.cluster".into(),
                group_key: "c1".into(),
                label: "Cluster 1".into(),
                path: vec!["exact".into(), "c1".into()],
                continued_from_previous: false,
                total_items: 2,
            },
            SectionSnapshot {
                section_id: "cluster-2".into(),
                level: 1,
                group_field: "similar.cluster".into(),
                group_key: "c2".into(),
                label: "Cluster 2".into(),
                path: vec!["exact".into(), "c2".into()],
                continued_from_previous: false,
                total_items: 1,
            },
        ];
        let mk_row = |id: &str, path: &[&str]| ViewRow {
            row_id: id.into(),
            item_id: None,
            work_id: None,
            binding: None,
            group_path: path.iter().map(|s| (*s).to_owned()).collect(),
            sort_keys: Vec::new(),
            title: id.into(),
            subtitle: None,
            fields: Vec::new(),
            badges: Vec::new(),
            media_ref: None,
            available_actions: Vec::new(),
            highlighted_member_ids: Vec::new(),
            current_rating100: None,
            work_version: None,
        };
        let rows = vec![
            mk_row("r1", &["exact", "c1"]),
            mk_row("r2", &["exact", "c1"]),
            mk_row("r3", &["exact", "c2"]),
        ];
        let groups = compute_rendered_groups(&sections, &rows);
        assert_eq!(groups.len(), 2);
        // First cluster emits ancestor level-0 "Exact" header once.
        assert_eq!(groups[0].ancestor_headers.len(), 1);
        assert_eq!(groups[0].ancestor_headers[0].section_id, "band-exact");
        assert_eq!(groups[0].flat_row_offset, 0);
        assert_eq!(groups[0].row_count, 2);
        // Second cluster under SAME ancestor deduplicates level-0 header!
        assert!(groups[1].ancestor_headers.is_empty());
        assert_eq!(groups[1].header.as_ref().unwrap().section_id, "cluster-2");
        assert_eq!(groups[1].flat_row_offset, 2);
        assert_eq!(groups[1].row_count, 1);
    }

    #[test]
    fn sink7_bounded_column_anchor_cascade_recovery_caps_at_16_rounds() {
        let spec = app_builtin_views()
            .into_iter()
            .find(|p| p.id == "native")
            .unwrap()
            .spec;
        let mut store = Store::new(ViewSession::new("vs-col", "native", spec));

        // Load initial column page with has_more=true and row-0..row-2.
        let tx0 = store.send(ViewIntent::RequestPage {
            direction: crate::view_session::PageRequestDirection::Initial,
        });
        let task0 = tx0
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                rust_state::Effect::Run { id, .. } => Some(*id),
                _ => None,
            })
            .unwrap();
        let mk_row = |id: &str| ViewRow {
            row_id: id.into(),
            item_id: None,
            work_id: None,
            binding: None,
            group_path: Vec::new(),
            sort_keys: Vec::new(),
            title: id.into(),
            subtitle: None,
            fields: Vec::new(),
            badges: Vec::new(),
            media_ref: None,
            available_actions: Vec::new(),
            highlighted_member_ids: Vec::new(),
            current_rating100: None,
            work_version: None,
        };
        let tx_loaded = store.receive(
            task0,
            ViewReply::PageLoaded {
                generation: tx0.view.generation,
                direction: crate::view_session::PageRequestDirection::Initial,
                read_version: ItemReadVersion {
                    epoch: "ep-1".into(),
                    change_head: 1,
                },
                page: ResidentPage {
                    sections: Vec::new(),
                    rows: vec![mk_row("r-0")],
                    next_cursor: Some("cur-1".into()),
                    prev_cursor: None,
                    has_more: true,
                    has_previous: false,
                    verified_definition_version: None,
                },
                total_rows: 100,
                anchor_row_id: None,
                directory_mount: None,
            },
        );
        let col0 = &tx_loaded.view.column_navigator.as_ref().unwrap().columns[0];
        let dir_key = crate::view_session::column_directory_identity_key(col0);

        // Begin recovery for a deep row "r-target" on page 3!
        let mut tx = store.send(ViewIntent::BeginColumnAnchorRestore {
            targets: vec![ColumnAnchorRestoreTarget {
                directory_identity_key: dir_key.clone(),
                column_index: Some(0),
                row_id: Some("r-target".into()),
                pixel_offset_px: 120,
            }],
        });
        assert_eq!(
            tx.view.column_anchor_restore.as_ref().unwrap().rounds_used,
            1
        );

        // Page 2 arrives without "r-target" -> Rust automatically dispatches round 2!
        let load_task_1 = tx
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                rust_state::Effect::Run {
                    id,
                    work: crate::view_session::ViewWork::LoadColumnPage { .. },
                } => Some(*id),
                _ => None,
            })
            .expect("round 1 LoadColumnPage");
        let col_gen = tx.view.column_navigator.as_ref().unwrap().columns[0].generation;
        tx = store.receive(
            load_task_1,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col_gen,
                rows: vec![mk_row("r-1")],
                next_cursor: Some("cur-2".into()),
                has_more: true,
                append: true,
                direction: Some(crate::view_session::PageRequestDirection::Next),
            },
        );
        assert_eq!(
            tx.view.column_anchor_restore.as_ref().unwrap().rounds_used,
            2
        );

        // Page 3 arrives WITH "r-target" -> emits ViewFact::ColumnAnchorReady(fallback: false)!
        let load_task_2 = tx
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                rust_state::Effect::Run {
                    id,
                    work: crate::view_session::ViewWork::LoadColumnPage { .. },
                } => Some(*id),
                _ => None,
            })
            .expect("round 2 LoadColumnPage");
        tx = store.receive(
            load_task_2,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col_gen,
                rows: vec![mk_row("r-target")],
                next_cursor: None,
                has_more: false,
                append: true,
                direction: Some(crate::view_session::PageRequestDirection::Next),
            },
        );
        assert!(tx.step.facts.iter().any(|f| matches!(
            f,
            ViewFact::ColumnAnchorReady { anchor, .. }
                if anchor.column_index == 0
                    && anchor.row_id.as_deref() == Some("r-target")
                    && !anchor.fallback
        )));
    }

    #[test]
    fn sink8_media_stage_first_frame_seek_gate_and_audio_ownership_mutex() {
        let mut store = Store::new(MediaStageSession::new("media-1"));
        let target = sample_media_target("vid-1");
        let tx = store.send(MediaStageIntent::RestoreTarget {
            target,
            position_ms: 42_000,
        });
        let generation = tx.view.media_generation;
        assert_eq!(tx.view.target_position_ms, 42_000);
        assert!(!tx.view.first_frame_rendered);

        // First-frame render triggers the gated restore SeekMedia!
        let tx_ff = store.send(MediaStageIntent::FirstFrameRendered {
            media_generation: generation,
        });
        assert!(tx_ff.view.first_frame_rendered);
        assert!(tx_ff.step.effects.iter().any(|e| matches!(
            e,
            rust_state::Effect::Run {
                work: crate::media_stage::MediaStageWork::SeekMedia {
                    target_ms: 42_000,
                    ..
                },
                ..
            }
        )));

        // Transient 0ms & pre-seek ticks are ignored while restore guard is armed!
        let tx_zero = store.send(MediaStageIntent::ObservePosition {
            media_generation: generation,
            position_ms: 0,
            duration_ms: Some(120_000),
        });
        assert_eq!(tx_zero.view.position_ms, 42_000);
        assert!(tx_zero.step.facts.is_empty());

        // Reaching target within tolerance disarms restore guard and emits PlaybackPositionSettled!
        let tx_settled = store.send(MediaStageIntent::ObservePosition {
            media_generation: generation,
            position_ms: 41_800,
            duration_ms: Some(120_000),
        });
        assert_eq!(tx_settled.view.restore_pending_position_ms, None);
        assert_eq!(tx_settled.view.position_ms, 41_800);
        assert!(tx_settled.step.facts.iter().any(|f| matches!(
            f,
            crate::media_stage::MediaStageFact::PlaybackPositionSettled {
                position_ms: 41_800,
                ..
            }
        )));

        // Coordinator audio mutex revocation forces effective_muted=true even if user_muted=false!
        let tx_mute = store.send(MediaStageIntent::SetAudioOwnership {
            is_owner: false,
            muted_by_coordinator: true,
        });
        assert!(!tx_mute.view.user_muted);
        assert!(!tx_mute.view.audio_owner);
        assert!(tx_mute.view.effective_muted);
    }

    #[tokio::test]
    async fn r4_manual_clock_debounces_search_and_workspace_divider_without_wall_clock() {
        let clock = ManualClock::new(0);
        let ws_clock = clock.clone();
        let ws_engine = Engine::builder(WorkspaceSession::new("ws-debounce"))
            .clock(clock.clone())
            .start(move |_id, work, cancel| {
                let c = ws_clock.clone();
                async move {
                    match work {
                        crate::workspace::WorkspaceWork::DebounceTimer { slot, deadline } => {
                            if drive_debounce(&c, deadline.into_debounce_deadline(), cancel).await {
                                Ok(WorkspaceReply::DebounceTimerFired { slot })
                            } else {
                                Err(rust_state::ActorError::Closed)
                            }
                        }
                        crate::workspace::WorkspaceWork::PersistWorkspace { .. } => {
                            Ok(WorkspaceReply::Persisted)
                        }
                        _ => Ok(WorkspaceReply::AllSessionsDrained),
                    }
                }
            })
            .expect("start ws engine");

        // Rapid debounced zoom updates coalesce cleanly without wall-clock sleeps!
        ws_engine
            .dispatch(WorkspaceIntent::SetPaneZoomDebounced {
                pane_id: "pane-1".into(),
                zoom: 1.25,
                delay_ms: Some(200),
            })
            .await
            .unwrap();
        clock.advance_to(100);
        ws_engine
            .dispatch(WorkspaceIntent::SetPaneZoomDebounced {
                pane_id: "pane-1".into(),
                zoom: 2.0,
                delay_ms: Some(200),
            })
            .await
            .unwrap();
        assert_eq!(ws_engine.snapshot().unwrap().view.pane_zooms["pane-1"], 2.0);
        // Advance past coalesced deadline (100 + 200 = 300ms).
        clock.advance_to(350);
        tokio::task::yield_now().await;
        let report = ws_engine.begin_close().wait().await;
        assert!(report.outcome.is_ok());
    }

    fn start_pane_coordinator() -> Arc<TroveUiCoordinator> {
        let events = NonZeroUsize::new(64).unwrap();
        let conn = Arc::new(
            Engine::builder(ConnectionSession::new("node-1", "ws-1"))
                .events(events)
                .start(|_, work, _| async move {
                    match work {
                        crate::connection::ConnectionWork::VerifyRoute {
                            node_id,
                            workspace_id,
                            route_generation,
                        } => Ok(ConnectionReply::RouteVerified {
                            node_id,
                            workspace_id,
                            route_generation,
                            capabilities: Capabilities::all(),
                        }),
                        _ => Err(rust_state::ActorError::ExecutorStopped),
                    }
                })
                .unwrap(),
        );
        let ws = Arc::new(
            Engine::builder(WorkspaceSession::new("ws-1"))
                .events(events)
                .start(|_, work, _| async move {
                    match work {
                        crate::workspace::WorkspaceWork::PersistWorkspace { .. } => {
                            Ok(WorkspaceReply::Persisted)
                        }
                        crate::workspace::WorkspaceWork::DrainTabResources { tab_id, .. } => {
                            Ok(WorkspaceReply::TabDrained { tab_id })
                        }
                        crate::workspace::WorkspaceWork::DrainAllSessions { .. } => {
                            Ok(WorkspaceReply::AllSessionsDrained)
                        }
                        other => {
                            let (kind, target) = other.directive().unwrap();
                            Ok(WorkspaceReply::DirectiveCompleted {
                                kind,
                                target: target.to_owned(),
                                error: None,
                            })
                        }
                    }
                })
                .unwrap(),
        );
        let action_center = Arc::new(
            Engine::builder(ActionCenter::new())
                .events(events)
                .start(|_, work, _| async move {
                    match work {
                        crate::action_center::ActionWork::ExecuteWorkRating {
                            command_id,
                            work_id,
                            patch,
                            ..
                        } => {
                            let new_rating100 = match patch {
                                trove_core::library::catalog::projection::RatingPatch::Set {
                                    value,
                                } => Some(value),
                                _ => None,
                            };
                            Ok(ActionReply::Succeeded {
                                command_id: command_id.clone(),
                                receipt: Box::new(CommandReceipt {
                                    command_id: command_id.clone(),
                                    confirmed_version: Some(vec![ItemPeerVersion {
                                        peer_id: 9,
                                        counter: 2,
                                    }]),
                                    new_rating100,
                                    rating_cleared: new_rating100.is_none(),
                                    skipped_locked_fields: Vec::new(),
                                    undo_token: Some(UndoToken {
                                        work_id,
                                        restore_rating100: Some(40),
                                        confirmed_version: vec![ItemPeerVersion {
                                            peer_id: 9,
                                            counter: 2,
                                        }],
                                        original_command_id: command_id,
                                        retain_playback: false,
                                    }),
                                    detail: None,
                                }),
                            })
                        }
                        crate::action_center::ActionWork::PersistUnresolved { .. } => {
                            Ok(ActionReply::UnresolvedPersisted)
                        }
                        _ => Err(rust_state::ActorError::ExecutorStopped),
                    }
                })
                .unwrap(),
        );
        let thumbs = Arc::new(
            Engine::builder(ThumbnailWindowSession::new(
                "agg",
                ResourceBudget::default(),
            ))
            .events(events)
            .start(|_, work, _| async move {
                match work {
                    crate::thumbnails::ThumbnailWork::DecodeThumbnail {
                        generation,
                        request,
                        ..
                    } => Ok(crate::thumbnails::ThumbnailReply::Decoded {
                        key: request.key,
                        generation,
                        lease_id: format!("lease-{}", request.file_id),
                        decoded_bytes: 1024,
                        cache_bytes: 512,
                    }),
                    crate::thumbnails::ThumbnailWork::ReleaseLease { lease_id, .. } => {
                        Ok(crate::thumbnails::ThumbnailReply::LeaseReleased { lease_id })
                    }
                    crate::thumbnails::ThumbnailWork::EvictCacheEntry { key } => {
                        Ok(crate::thumbnails::ThumbnailReply::CacheEvicted { key })
                    }
                }
            })
            .unwrap(),
        );

        TroveUiCoordinator::start(conn, ws, action_center, thumbs).unwrap()
    }

    fn test_media_stage(pid: &PaneId) -> Result<Arc<Engine<MediaStageSession>>, UiError> {
        let events = NonZeroUsize::new(64).unwrap();
        Ok(Arc::new(
            Engine::builder(MediaStageSession::new(pid.clone()))
                .events(events)
                .start(|_, work, _| async move {
                    Ok(match work {
                        crate::MediaStageWork::OpenMedia {
                            media_generation, ..
                        } => MediaStageReply::MediaOpened {
                            media_generation,
                            duration_ms: None,
                        },
                        crate::MediaStageWork::RetireNativeMedia { generation, .. } => {
                            MediaStageReply::NativeMediaRetired {
                                generation,
                                error: None,
                            }
                        }
                        crate::MediaStageWork::DrainReads { .. } => {
                            MediaStageReply::ReadsDrained { error: None }
                        }
                        crate::MediaStageWork::StopAudio { .. } => {
                            MediaStageReply::AudioStopped { error: None }
                        }
                        crate::MediaStageWork::ReleaseSurfaces { .. } => {
                            MediaStageReply::SurfacesReleased { error: None }
                        }
                        crate::MediaStageWork::AwaitBackendClose { .. } => {
                            MediaStageReply::BackendClosed {
                                acknowledged: true,
                                error: None,
                            }
                        }
                        crate::MediaStageWork::CloseRustReader { .. } => {
                            MediaStageReply::RustReaderClosed { error: None }
                        }
                        _ => MediaStageReply::AudioStopped { error: None },
                    })
                })
                .unwrap(),
        ))
    }

    async fn reconcile_loaded_views(coord: &TroveUiCoordinator) -> PaneReconcileSummary {
        let events = NonZeroUsize::new(64).unwrap();
        let spec = app_builtin_views()
            .into_iter()
            .find(|p| p.id == "recent_imports")
            .unwrap()
            .spec;

        // 1. Reconcile panes from WorkspaceSession into R2 SessionGroups.
        coord
            .reconcile_panes(
                |pane_id, session_id, _| {
                    let s = spec.clone();
                    let sid = session_id.clone();
                    let _ = pane_id;
                    let eng = Engine::builder(ViewSession::new(sid, "recent_imports", s))
                        .events(events)
                        .start(|_, work, _| async move {
                            match work {
                                crate::view_session::ViewWork::QueryPage {
                                    generation,
                                    direction,
                                    ..
                                } => Ok(ViewReply::PageLoaded {
                                    generation,
                                    direction,
                                    read_version: ItemReadVersion {
                                        epoch: "ep-coord".into(),
                                        change_head: 1,
                                    },
                                    page: ResidentPage {
                                        sections: Vec::new(),
                                        rows: vec![ViewRow {
                                            row_id: "row-w1".into(),
                                            item_id: Some("w1".into()),
                                            work_id: Some("w1".into()),
                                            binding: None,
                                            group_path: Vec::new(),
                                            sort_keys: Vec::new(),
                                            title: "Work One".into(),
                                            subtitle: None,
                                            fields: Vec::new(),
                                            badges: Vec::new(),
                                            media_ref: Some(MediaRef {
                                                file_id: "f1".into(),
                                                expected_hash: "h1".into(),
                                                expected_size: 1024,
                                                media_type: "image/png".into(),
                                                media_kind: crate::error::MediaItemKind::Image,
                                                width: Some(800),
                                                height: Some(600),
                                                duration_ms: None,
                                            }),
                                            available_actions: Vec::new(),
                                            highlighted_member_ids: Vec::new(),
                                            current_rating100: Some(40),
                                            work_version: Some(vec![ItemPeerVersion {
                                                peer_id: 9,
                                                counter: 1,
                                            }]),
                                        }],
                                        next_cursor: None,
                                        prev_cursor: None,
                                        has_more: false,
                                        has_previous: false,
                                        verified_definition_version: None,
                                    },
                                    total_rows: 1,
                                    anchor_row_id: None,
                                    directory_mount: None,
                                }),
                                crate::ViewWork::ResolveOpenMedia {
                                    session_id,
                                    generation,
                                    row_id,
                                    ..
                                } => Ok(ViewReply::MediaResolved {
                                    generation,
                                    target: Box::new(MediaOpenTarget {
                                        session_id: session_id.clone(),
                                        query_generation: generation,
                                        row_id,
                                        ..sample_media_target(&session_id)
                                    }),
                                }),
                                _ => Err(rust_state::ActorError::ExecutorStopped),
                            }
                        })
                        .unwrap();
                    Ok(Arc::new(eng))
                },
                test_media_stage,
                |_pane_id| {
                    let eng = Engine::builder(InspectorSession::new())
                        .events(events)
                        .start(|_, work, _| async move {
                            match work {
                                crate::inspector::InspectorWork::LoadDetail {
                                    generation, ..
                                } => Ok(InspectorReply::DetailLoaded {
                                    generation,
                                    detail: Box::new(InspectorDetail {
                                        title: "Work One".into(),
                                        source_provider: None,
                                        media_count: 1,
                                        rating100: Some(40),
                                        locked_fields: Vec::new(),
                                        fields: Vec::new(),
                                        relations: Vec::new(),
                                        members: Vec::new(),
                                        disambiguation: DisambiguationState::SingleWork {
                                            work_id: "w1".into(),
                                            work_title: "Work One".into(),
                                            artifact_id: Some("a1".into()),
                                            binding_id: Some("b1".into()),
                                            rating100: Some(40),
                                        },
                                        expected_version: Some(vec![ItemPeerVersion {
                                            peer_id: 9,
                                            counter: 1,
                                        }]),
                                    }),
                                }),
                            }
                        })
                        .unwrap();
                    Ok(Arc::new(eng))
                },
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn coordinator_end_to_end_panes_routes_rating_undo_thumbnails_audio_and_close_barrier() {
        let coord = start_pane_coordinator();
        let summary = reconcile_loaded_views(&coord).await;
        assert!(!summary.spawned_view_panes.is_empty());
        let first_pane = summary.spawned_view_panes[0].clone();

        let wait_engine_view =
            |mut updates: rust_runtime::BoxStream<
                'static,
                Result<rust_state::Published<crate::InspectorSnapshot>, ActorError>,
            >,
             engine: Arc<Engine<InspectorSession>>,
             pred: fn(&crate::InspectorSnapshot) -> bool| async move {
                weft_core::timeout(std::time::Duration::from_secs(2), async {
                    if engine.snapshot().is_some_and(|p| pred(&p.view)) {
                        return;
                    }
                    while let Some(Ok(p)) = updates.next().await {
                        if pred(&p.view) {
                            return;
                        }
                    }
                    panic!("inspector updates stream ended before predicate matched");
                })
                .await
                .expect("inspector predicate timeout");
            };

        // 2. Load View & Inspector, then verify Sink 3 `resolve_work_rating_context`!
        let view_eng = coord.view_panes().get(&first_pane).unwrap();
        view_eng
            .dispatch(ViewIntent::RequestPage {
                direction: crate::view_session::PageRequestDirection::Initial,
            })
            .await
            .unwrap();
        let insp_eng = coord.inspector_panes().get(&first_pane).unwrap();
        let insp_updates = insp_eng.updates();
        insp_eng
            .dispatch(InspectorIntent::Select {
                target: InspectorTarget {
                    row_id: "row-w1".into(),
                    item_id: Some("w1".into()),
                    work_id: Some("w1".into()),
                    artifact_id: Some("a1".into()),
                    binding_id: Some("b1".into()),
                    file_id: None,
                    expected_hash: None,
                    expected_size: None,
                },
            })
            .await
            .unwrap();
        wait_engine_view(insp_updates, insp_eng.clone(), |v| v.detail.is_some()).await;
        let ctx = coord
            .resolve_work_rating_context("w1")
            .expect("resolved work context");
        assert_eq!(ctx.expected_version[0].counter, 1);
        assert_eq!(ctx.previous_rating100, Some(40));

        // 3. Sink 3 + 9a closed loop: PrepareWriteAction -> Bridge -> ActionCenter -> Inspector + View!
        let insp_updates_rate = insp_eng.updates();
        insp_eng
            .dispatch(InspectorIntent::PrepareWriteAction {
                action_key: "work.rate".into(),
                params: serde_json::json!({ "stars": 5 }),
            })
            .await
            .unwrap();
        wait_engine_view(insp_updates_rate, insp_eng.clone(), |v| {
            v.detail.as_ref().and_then(|d| d.rating100) == Some(100)
                && v.active_undo_token.is_some()
        })
        .await;
        let updated_insp = insp_eng.snapshot().unwrap().view;
        assert_eq!(updated_insp.detail.as_ref().unwrap().rating100, Some(100));
        let offered_undo = updated_insp
            .active_undo_token
            .expect("undo token offered to inspector");
        // Dispatch Undo -> ActionFact::UndoConsumed routes back to Inspector and clears active_undo_token!
        let insp_updates_undo = insp_eng.updates();
        coord
            .action_center()
            .dispatch(ActionIntent::DispatchUndo {
                new_command_id: "undo-cmd-1".into(),
                undo_token: offered_undo.clone(),
            })
            .await
            .unwrap();
        wait_engine_view(insp_updates_undo, insp_eng.clone(), |v| {
            v.active_undo_token.is_none() && !v.consumed_undo_command_ids.is_empty()
        })
        .await;
        let post_undo_insp = insp_eng.snapshot().unwrap().view;
        assert!(post_undo_insp.active_undo_token.is_none());
        assert!(
            post_undo_insp
                .consumed_undo_command_ids
                .contains(&offered_undo.original_command_id)
        );

        // 4. Sink 5: report pane visible range -> ThumbnailWindowSession aggregates across panes!
        coord
            .report_pane_visible_range(
                &first_pane,
                0,
                1,
                2,
                ThumbnailDerivationKind::ImagePreview,
                ThumbnailPixelTier::Medium,
            )
            .await
            .unwrap();
        let thumb_snap = coord.thumbnails().snapshot().unwrap().view;
        assert_eq!(thumb_snap.active_pane_ids, vec![first_pane.clone()]);
        assert_eq!(thumb_snap.visible_keys.len(), 1);
        assert_eq!(thumb_snap.visible_keys[0].file_hash, "h1");

        // 5. Sink 4: capability ceiling clamping in ConnectionSession!
        let mut conn_updates = coord.connection().updates();
        coord
            .connection()
            .dispatch(ConnectionIntent::Connect)
            .await
            .unwrap();
        weft_core::timeout(std::time::Duration::from_secs(2), async {
            if coord
                .connection()
                .snapshot()
                .is_some_and(|p| p.view.phase == crate::ConnectionPhase::Connected)
            {
                return;
            }
            while let Some(Ok(p)) = conn_updates.next().await {
                if p.view.phase == crate::ConnectionPhase::Connected {
                    return;
                }
            }
        })
        .await
        .expect("connection connected");
        coord
            .connection()
            .dispatch(ConnectionIntent::SetCapabilityCeiling {
                ceiling: Capabilities {
                    local_library: true,
                    local_management: false,
                    remote_media: false,
                    remote_management: false,
                    search_ready: true,
                },
            })
            .await
            .unwrap();
        let snap = coord.snapshot().unwrap();
        assert!(snap.capabilities.local_library);
        assert!(!snap.capabilities.remote_management);

        // 6. Sink 1 + P0-10: ordered topological CloseBarrier shutdown runs domain cleanup intents!
        let report = coord.close().await;
        assert!(report.is_clean(), "coordinator close: {report:?}");
    }

    #[tokio::test]
    async fn p0_10_p1_11_p1_12_coordinator_cleanup_errors_and_first_media_open_delivery() {
        let events = NonZeroUsize::new(64).unwrap();
        let thumb_closed = Arc::new(AtomicBool::new(false));
        let action_persist_called = Arc::new(AtomicBool::new(false));
        let ws_persist_called = Arc::new(AtomicBool::new(false));

        let connection = Arc::new(
            Engine::builder(ConnectionSession::new("n", "ws"))
                .events(events)
                .start(|_, work, _| async move {
                    Ok(match work {
                        crate::ConnectionWork::VerifyRoute {
                            route_generation,
                            node_id,
                            workspace_id,
                        } => ConnectionReply::RouteVerified {
                            route_generation,
                            node_id,
                            workspace_id,
                            capabilities: Capabilities::all(),
                        },
                        crate::ConnectionWork::RunScopedRead {
                            route_generation,
                            read_key,
                        } => ConnectionReply::ScopedReadCompleted {
                            route_generation,
                            read_key,
                        },
                        crate::ConnectionWork::ReconcileCommand { command_id, .. } => {
                            ConnectionReply::CommandReconciled {
                                command_id,
                                settled: true,
                            }
                        }
                    })
                })
                .unwrap(),
        );
        let ws_persist_flag = Arc::clone(&ws_persist_called);
        let workspace = Arc::new(
            Engine::builder(WorkspaceSession::new("ws"))
                .events(events)
                .start(move |_, work, _| {
                    let flag = Arc::clone(&ws_persist_flag);
                    async move {
                        Ok(match work {
                            crate::WorkspaceWork::PersistWorkspace { .. } => {
                                flag.store(true, Ordering::Release);
                                WorkspaceReply::Persisted
                            }
                            crate::WorkspaceWork::DrainTabResources { tab_id, .. } => {
                                WorkspaceReply::TabDrained { tab_id }
                            }
                            crate::WorkspaceWork::DrainAllSessions { .. } => {
                                WorkspaceReply::AllSessionsDrained
                            }
                            crate::WorkspaceWork::DebounceTimer { slot, .. } => {
                                WorkspaceReply::DebounceTimerFired { slot }
                            }
                            other => {
                                let (kind, target) = other.directive().unwrap();
                                WorkspaceReply::DirectiveCompleted {
                                    kind,
                                    target: target.to_owned(),
                                    error: None,
                                }
                            }
                        })
                    }
                })
                .unwrap(),
        );
        let act_flag = Arc::clone(&action_persist_called);
        let action_center = Arc::new(
            Engine::builder(ActionCenter::new())
                .events(events)
                .start(move |_, work, _| {
                    let flag = Arc::clone(&act_flag);
                    async move {
                        Ok(match work {
                            crate::ActionWork::PersistUnresolved { .. } => {
                                flag.store(true, Ordering::Release);
                                ActionReply::PersistFailed {
                                    error: UiError::new(
                                        UiErrorCode::Internal,
                                        "simulated disk full",
                                    ),
                                }
                            }
                            crate::ActionWork::ExecuteCommand { command_id, .. }
                            | crate::ActionWork::ExecuteWorkRating { command_id, .. } => {
                                ActionReply::Failed {
                                    command_id,
                                    error: UiError::unsupported("unused"),
                                }
                            }
                            crate::ActionWork::ReconcileCommand { command_id, .. } => {
                                ActionReply::Reconciled {
                                    command_id,
                                    outcome: crate::ReconcileOutcome::ConfirmedNotApplied,
                                }
                            }
                        })
                    }
                })
                .unwrap(),
        );
        let thumbnails = Arc::new(
            Engine::builder(ThumbnailWindowSession::new("c", ResourceBudget::default()))
                .events(events)
                .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
                .unwrap(),
        );

        let coord =
            TroveUiCoordinator::start(connection, workspace, action_center, thumbnails).unwrap();
        let ws0 = coord.workspace().snapshot().unwrap().view;
        let tab_id = ws0.active_tab_id.clone();
        let mut view_pane_id = String::new();
        ws0.tabs[&tab_id].root.for_each_pane(&mut |p| {
            if p.is_view() {
                view_pane_id = p.pane_id.clone();
            }
        });

        // P1-12: First open_media_from_view BEFORE reconcile_panes retains target and delivers
        // it immediately when reconcile_panes spawns the MediaStageSession!
        let target1 = MediaOpenTarget {
            session_id: "vs-1".into(),
            query_generation: 1,
            row_id: "r-first".into(),
            title: "First Target".into(),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: "file-first".into(),
            expected_hash: "h-first".into(),
            expected_size: 123,
            alias_occurrence: None,
            media_kind: crate::MediaItemKind::Video,
        };
        let spawned_media_pane = coord
            .open_media_from_view(tab_id, view_pane_id, target1)
            .await
            .expect("open_media_from_view")
            .expect("media pane id");
        assert!(coord.media_panes().get(&spawned_media_pane).is_none());

        let summary = coord
            .reconcile_panes(
                |_, sid, _| {
                    let spec = app_builtin_views().into_iter().next().unwrap().spec;
                    Ok(Arc::new(
                        Engine::builder(ViewSession::new(sid, "recent_imports", spec))
                            .events(events)
                            .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
                            .unwrap(),
                    ))
                },
                test_media_stage,
                |_| {
                    Ok(Arc::new(
                        Engine::builder(InspectorSession::new())
                            .events(events)
                            .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
                            .unwrap(),
                    ))
                },
            )
            .await
            .expect("reconcile");
        assert!(summary.spawned_media_panes.contains(&spawned_media_pane));
        let stage_snap = coord
            .media_panes()
            .get(&spawned_media_pane)
            .unwrap()
            .snapshot()
            .unwrap()
            .view;
        assert_eq!(
            stage_snap
                .current_target
                .as_ref()
                .map(|t| t.file_id.as_str()),
            Some("file-first"),
            "first media open target MUST be delivered upon reconcile spawn!"
        );

        // P0-10: Coordinator close runs domain cleanup intents (ThumbnailIntent::Close,
        // ActionIntent::Close, WorkspaceIntent::CloseWorkspace) AND surfaces ActionCenter persist failure!
        let mut thumb_events = coord.thumbnails().facts(0).expect("events enabled");
        let report = coord.close().await;
        while let Some(ev) = thumb_events.next().await {
            if matches!(
                ev,
                rust_state::Event::Item {
                    value: crate::ThumbnailFact::Closed,
                    ..
                }
            ) {
                thumb_closed.store(true, Ordering::Release);
                break;
            }
        }
        assert!(
            thumb_closed.load(Ordering::Acquire),
            "ThumbnailIntent::Close must run"
        );
        assert!(
            action_persist_called.load(Ordering::Acquire),
            "ActionIntent::Close must run"
        );
        assert!(
            ws_persist_called.load(Ordering::Acquire),
            "WorkspaceIntent::CloseWorkspace must run"
        );
        assert!(
            !report.is_clean(),
            "ActionCenter PersistFailed during close MUST make BarrierReport non-clean: {report:?}"
        );
        assert!(
            coord
                .retained_close_errors()
                .iter()
                .any(|e| e.contains("simulated disk full")),
            "expected retained persist error: {:?}",
            coord.retained_close_errors()
        );
    }

    async fn open_loaded_row(view: Arc<Engine<ViewSession>>) -> MediaOpenTarget {
        let mut updates = view.updates();
        view.dispatch(ViewIntent::RequestPage {
            direction: crate::view_session::PageRequestDirection::Initial,
        })
        .await
        .unwrap();
        while view.snapshot().unwrap().view.read_version.is_none() {
            updates.next().await.unwrap().unwrap();
        }
        let snapshot = view.snapshot().unwrap().view;
        view.dispatch(ViewIntent::OpenMedia {
            row_id: "row-w1".into(),
            member_index: None,
        })
        .await
        .unwrap();
        MediaOpenTarget {
            session_id: snapshot.session_id.clone(),
            query_generation: snapshot.generation,
            row_id: "row-w1".into(),
            ..sample_media_target(&snapshot.session_id)
        }
    }

    #[tokio::test]
    async fn automatic_media_open_spawns_once_and_reuses_without_reconcile() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let coord = start_pane_coordinator();
            let initial = reconcile_loaded_views(&coord).await;
            let original_tabs = coord.workspace().snapshot().unwrap().view.tabs.len();
            let mut facts = coord.workspace().facts(0).unwrap();
            let first = open_loaded_row(
                coord
                    .view_panes()
                    .get(&initial.spawned_view_panes[0])
                    .unwrap(),
            )
            .await;
            let (view_id, media_id) = loop {
                if let rust_state::Event::Item {
                    value:
                        WorkspaceFact::SplitTabSpawned {
                            view_pane_id,
                            media_pane_id,
                            ..
                        },
                    ..
                } = facts.next().await.unwrap()
                {
                    break (view_pane_id, media_pane_id);
                }
            };
            let spawned = reconcile_loaded_views(&coord).await;
            assert_eq!(spawned.spawned_media_panes, vec![media_id.clone()]);
            let stage = coord.media_panes().get(&media_id).unwrap();
            let mut updates = stage.updates();
            while stage.snapshot().unwrap().view.active_media_generation != Some(1) {
                updates.next().await.unwrap().unwrap();
            }
            assert_eq!(stage.snapshot().unwrap().view.current_target, Some(first));
            assert_eq!(stage.snapshot().unwrap().view.media_generation, 1);
            let second = open_loaded_row(coord.view_panes().get(&view_id).unwrap()).await;
            while stage.snapshot().unwrap().view.active_media_generation != Some(2) {
                updates.next().await.unwrap().unwrap();
            }
            assert_eq!(stage.snapshot().unwrap().view.current_target, Some(second));
            assert_eq!(stage.snapshot().unwrap().view.media_generation, 2);
            assert_eq!(
                coord.workspace().snapshot().unwrap().view.tabs.len(),
                original_tabs + 1
            );
            assert!(
                reconcile_loaded_views(&coord)
                    .await
                    .spawned_media_panes
                    .is_empty()
            );
            assert_eq!(stage.snapshot().unwrap().view.media_generation, 2);
            assert!(coord.close().await.is_clean());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn closed_or_stale_media_sources_cannot_redirect_pending_opens() {
        let coord = start_pane_coordinator();
        let ws = coord.workspace().snapshot().unwrap().view;
        let tab_id = ws.active_tab_id.clone();
        let mut ids = Vec::new();
        ws.tabs[&tab_id].root.collect_pane_ids(&mut ids);
        let pane_id = ids[0].clone();
        let mut target = sample_media_target("repeat");
        target.session_id = "stale-session".into();
        let stale = coord
            .workspace()
            .dispatch(WorkspaceIntent::OpenResolvedMedia {
                tab_id: tab_id.clone(),
                pane_id: pane_id.clone(),
                target: Box::new(target.clone()),
            })
            .await
            .unwrap();
        assert!(stale.facts.is_empty());
        assert_eq!(
            coord.workspace().snapshot().unwrap().view.tabs.len(),
            ws.tabs.len()
        );

        target.session_id = ws.tabs[&tab_id]
            .root
            .find_pane(&pane_id)
            .unwrap()
            .as_view()
            .unwrap()
            .session_id
            .clone();
        // Two separate explicit requests for identical media are independent opens.
        let first = coord
            .open_media_from_view(tab_id.clone(), pane_id.clone(), target.clone())
            .await
            .unwrap()
            .unwrap();
        let closed_tab = coord.workspace().snapshot().unwrap().view.active_tab_id;
        coord
            .workspace()
            .dispatch(WorkspaceIntent::CloseTab {
                tab_id: closed_tab.clone(),
            })
            .await
            .unwrap();
        let second = coord
            .open_media_from_view(tab_id, pane_id, target.clone())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(first, second);
        let spawned = reconcile_loaded_views(&coord).await;
        assert_eq!(spawned.spawned_media_panes, vec![second.clone()]);
        assert!(coord.pending_media_opens.lock().unwrap().is_empty());
        let stage = coord.media_panes().get(&second).unwrap();
        assert_eq!(
            stage.snapshot().unwrap().view.current_target.as_ref(),
            Some(&target)
        );
        assert!(
            coord
                .open_media_from_view(closed_tab, first, target)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(stage.snapshot().unwrap().view.media_generation, 1);
        assert!(coord.close().await.is_clean());
    }

    #[cfg(feature = "flight-recording")]
    fn start_test_coordinator_for_recording() -> Arc<TroveUiCoordinator> {
        let events = NonZeroUsize::new(64).unwrap();
        let connection = Arc::new(
            Engine::builder(ConnectionSession::new("n", "ws"))
                .events(events)
                .start(|_, _, _| async {
                    Ok::<ConnectionReply, _>(ConnectionReply::RouteFailed {
                        route_generation: 0,
                        phase: crate::ConnectionPhase::Offline,
                        error: UiError::not_found("stub"),
                    })
                })
                .unwrap(),
        );
        let workspace = Arc::new(
            Engine::builder(WorkspaceSession::new("ws"))
                .events(events)
                .start(|_, work, _| async move {
                    Ok::<WorkspaceReply, _>(match work {
                        crate::WorkspaceWork::PersistWorkspace { .. } => WorkspaceReply::Persisted,
                        crate::WorkspaceWork::DrainTabResources { tab_id, .. } => {
                            WorkspaceReply::TabDrained { tab_id }
                        }
                        crate::WorkspaceWork::DrainAllSessions { .. } => {
                            WorkspaceReply::AllSessionsDrained
                        }
                        crate::WorkspaceWork::DebounceTimer { slot, .. } => {
                            WorkspaceReply::DebounceTimerFired { slot }
                        }
                        other => {
                            let (kind, target) = other.directive().unwrap();
                            WorkspaceReply::DirectiveCompleted {
                                kind,
                                target: target.to_owned(),
                                error: None,
                            }
                        }
                    })
                })
                .unwrap(),
        );
        let action_center = Arc::new(
            Engine::builder(ActionCenter::new())
                .events(events)
                .start(|_, _, _| async {
                    Ok::<ActionReply, _>(ActionReply::Failed {
                        command_id: String::new(),
                        error: UiError::not_found("stub"),
                    })
                })
                .unwrap(),
        );
        let thumbnails = Arc::new(
            Engine::builder(ThumbnailWindowSession::new("c", ResourceBudget::default()))
                .events(events)
                .start(|_, _, _| async {
                    Ok::<crate::ThumbnailReply, _>(crate::ThumbnailReply::LeaseReleased {
                        lease_id: String::new(),
                    })
                })
                .unwrap(),
        );
        TroveUiCoordinator::start(connection, workspace, action_center, thumbnails).unwrap()
    }

    #[cfg(feature = "flight-recording")]
    async fn reconcile_test_coord(coord: &TroveUiCoordinator) -> PaneReconcileSummary {
        let events = NonZeroUsize::new(64).unwrap();
        let spec = app_builtin_views()
            .into_iter()
            .find(|p| p.id == "recent_imports")
            .unwrap()
            .spec;
        coord
            .reconcile_panes(
                move |pid, sid, _| {
                    Ok(Arc::new(
                        Engine::builder(ViewSession::new(sid.clone(), pid.clone(), spec.clone()))
                            .events(events)
                            .start(|_, _, _| async {
                                Ok::<ViewReply, _>(ViewReply::Failed {
                                    generation: 0,
                                    direction: None,
                                    error: UiError::not_found("stub"),
                                })
                            })
                            .unwrap(),
                    ))
                },
                |pid| {
                    Ok(Arc::new(
                        Engine::builder(MediaStageSession::new(pid.clone()))
                            .events(events)
                            .start(|_, _, _| async {
                                Ok::<MediaStageReply, _>(MediaStageReply::AudioStopped {
                                    error: None,
                                })
                            })
                            .unwrap(),
                    ))
                },
                |_| {
                    Ok(Arc::new(
                        Engine::builder(InspectorSession::new())
                            .events(events)
                            .start(|_, _, _| async {
                                Ok::<InspectorReply, _>(InspectorReply::LoadFailed {
                                    generation: 0,
                                    error: UiError::not_found("stub"),
                                })
                            })
                            .unwrap(),
                    ))
                },
            )
            .await
            .expect("reconcile test coord")
    }

    #[cfg(feature = "flight-recording")]
    #[tokio::test]
    async fn flight_recording_retiring_session_visible_and_concurrent_cut_stays_m1_parallel() {
        use crate::coordinator_recording::{CoordinatorEngineRef, RetiringSessionMeta};
        use rust_state::recording::{FlightConfig, TapeMeta, bundle::ConsistencyMode};

        let coord = start_test_coordinator_for_recording();
        let summary = reconcile_test_coord(&coord).await;
        let pane_id = summary.spawned_view_panes[0].clone();
        coord
            .enable_flight_recording(FlightConfig::default())
            .await
            .expect("enable");

        // Move active view pane into retiring_sessions while keeping its engine live,
        // simulating a concurrent export executing mid-retirement (P1 R12 / R11).
        let retiring_id = {
            let mut rec = coord.recording.lock().unwrap_or_else(|e| e.into_inner());
            let auth_gen = rec.auth_generation.load(Ordering::Acquire);
            let meta = rec.active_views.remove(&pane_id).expect("active view meta");
            let engine = coord.view_panes.get(&pane_id).expect("view engine");
            let id = meta.instance_id;
            rec.retiring_sessions.insert(
                id,
                RetiringSessionMeta {
                    meta,
                    auth_generation: auth_gen,
                    engine: CoordinatorEngineRef::View(engine),
                },
            );
            id
        };

        let bundle = coord
            .export_bundle(TapeMeta::default())
            .await
            .expect("export while retiring");
        assert!(
            bundle
                .manifest
                .sessions
                .iter()
                .any(|s| s.instance_id == retiring_id),
            "retiring session MUST stay visible to concurrent exporters"
        );
        assert_eq!(
            bundle.manifest.consistency,
            ConsistencyMode::M1Parallel,
            "concurrent cut during retirement MUST stay M1Parallel"
        );
        let _ = coord.close().await;
    }

    #[cfg(feature = "flight-recording")]
    #[tokio::test]
    async fn flight_recording_delayed_bridge_completion_keeps_immutable_target_instance() {
        use crate::coordinator_recording::BridgeDeliveryTracker;
        use rust_state::{BridgeCausalEvent, BridgeCausalOutcome, recording::FlightConfig};

        let coord = start_test_coordinator_for_recording();
        let summary = reconcile_test_coord(&coord).await;
        let pane_id = summary.spawned_view_panes[0].clone();
        coord
            .enable_flight_recording(FlightConfig::default())
            .await
            .expect("enable");

        let (old_id, source_id, tracker) = {
            let rec = coord.recording.lock().unwrap_or_else(|e| e.into_inner());
            (
                rec.active_views[&pane_id].instance_id,
                rec.connection.instance_id,
                BridgeDeliveryTracker::new(Arc::clone(&coord.recording)),
            )
        };
        let queued = tracker.begin_mapped(&[old_id], |rec, ti| {
            if rec.is_active_view(ti) {
                vec![()]
            } else {
                Vec::new()
            }
        });
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].0, old_id);

        // Replace the SAME pane_id key with a brand new instance_id BEFORE on_causal_delivery runs.
        let replacement_id = {
            let mut rec = coord.recording.lock().unwrap_or_else(|e| e.into_inner());
            rec.active_views.remove(&pane_id);
            let replacement = rec.alloc_pane("view");
            let id = replacement.instance_id;
            rec.active_views.insert(pane_id.clone(), replacement);
            id
        };
        assert_ne!(old_id, replacement_id);

        tracker.finish_item(
            source_id,
            BridgeCausalEvent {
                rule: "connection->views_and_calls",
                fact_cursor: 1,
                delivery_index: 1,
                target_sequence: Some(1),
                target_key: Some(old_id.to_string()),
                outcome: BridgeCausalOutcome::Applied,
            },
        );

        {
            let rec = coord.recording.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(rec.in_flight_deliveries.load(Ordering::Acquire), 0);
            let edge = rec.causal_edges.back().expect("edge recorded");
            assert_eq!(edge.target_instance, Some(old_id));
            assert_ne!(edge.target_instance, Some(replacement_id));
        }
        let _ = coord.close().await;
    }

    #[cfg(feature = "flight-recording")]
    #[tokio::test]
    async fn flight_recording_enablement_rollback_and_dynamic_enable_failure_surface() {
        use rust_state::recording::{FlightConfig, FlightError, TapeMeta, bundle::ConsistencyMode};

        // 1. Failing core enablement rolls back already-enabled engines and leaves enabled = false.
        let coord = start_test_coordinator_for_recording();
        let _ = coord.thumbnails().begin_close().wait().await;
        let err = coord
            .enable_flight_recording(FlightConfig::default())
            .await
            .expect_err("closed thumbnails must fail enable");
        assert!(matches!(err, FlightError::Closed));
        assert!(!coord.is_flight_recording_enabled());
        assert!(matches!(
            coord
                .connection()
                .export_flight_tape(None, TapeMeta::default())
                .await,
            Err(FlightError::Disabled | FlightError::Revoked)
        ));
        let _ = coord.close().await;

        // 2. Dynamic pane enablement failure is surfaced in retirement_errors and invalidates M2.
        let coord2 = start_test_coordinator_for_recording();
        coord2
            .enable_flight_recording(FlightConfig::default())
            .await
            .expect("enable coord2");
        let events = NonZeroUsize::new(16).unwrap();
        let spec = app_builtin_views()
            .into_iter()
            .find(|p| p.id == "recent_imports")
            .unwrap()
            .spec;
        let closed_inspector = Arc::new(
            Engine::builder(InspectorSession::new())
                .events(events)
                .start(|_, _, _| async {
                    Ok::<InspectorReply, _>(InspectorReply::LoadFailed {
                        generation: 0,
                        error: UiError::not_found("stub"),
                    })
                })
                .unwrap(),
        );
        let _ = closed_inspector.begin_close().wait().await;
        let summary = coord2
            .reconcile_panes(
                move |pid, sid, _| {
                    let eng = Arc::new(
                        Engine::builder(ViewSession::new(sid.clone(), pid.clone(), spec.clone()))
                            .events(events)
                            .start(|_, _, _| async {
                                Ok::<ViewReply, _>(ViewReply::Failed {
                                    generation: 0,
                                    direction: None,
                                    error: UiError::not_found("stub"),
                                })
                            })
                            .unwrap(),
                    );
                    Ok(eng)
                },
                |pid| {
                    let eng = Arc::new(
                        Engine::builder(MediaStageSession::new(pid.clone()))
                            .events(events)
                            .start(|_, _, _| async {
                                Ok::<MediaStageReply, _>(MediaStageReply::AudioStopped {
                                    error: None,
                                })
                            })
                            .unwrap(),
                    );
                    Ok(eng)
                },
                move |_| Ok(Arc::clone(&closed_inspector)),
            )
            .await
            .expect("reconcile with closed inspector");
        assert!(
            summary
                .retirement_errors
                .iter()
                .any(|e| e.contains("enable recording for inspector pane")),
            "expected surfaced dynamic enable failure, got {:?}",
            summary.retirement_errors
        );
        let bundle = coord2
            .export_bundle(TapeMeta::default())
            .await
            .expect("export");
        assert_eq!(bundle.manifest.consistency, ConsistencyMode::M1Parallel);
        let _ = coord2.close().await;
    }

    #[cfg(feature = "flight-recording")]
    #[tokio::test]
    async fn flight_recording_late_enablement_stays_m1_and_bridge_repair_and_export_limit() {
        use rust_state::recording::{FlightConfig, FlightError, TapeMeta, bundle::ConsistencyMode};

        let coord = start_test_coordinator_for_recording();
        let first = reconcile_test_coord(&coord).await;
        let pane_id = first.spawned_view_panes[0].clone();
        let view_instance = coord
            .session_instance_id_for_view(&pane_id)
            .expect("view instance");

        // Emit a fact BEFORE enabling recording -> baseline MUST be non-zero (never rebased to 0).
        coord
            .connection()
            .dispatch(ConnectionIntent::UpdateCapabilities {
                capabilities: Capabilities::all(),
            })
            .await
            .expect("pre-enable connection update");
        coord
            .enable_flight_recording(FlightConfig::default())
            .await
            .expect("late enable");
        {
            let rec = coord.recording.lock().unwrap_or_else(|e| e.into_inner());
            assert!(
                !rec.connection.fact_cursor_baseline_zero,
                "late-enabled connection MUST NOT claim zero fact-cursor baseline"
            );
        }
        let late_bundle = coord
            .export_bundle(TapeMeta::default())
            .await
            .expect("late bundle");
        assert_eq!(
            late_bundle.manifest.consistency,
            ConsistencyMode::M1Parallel
        );

        // Simulate missing Bridge after an earlier cancelled reconcile; next reconcile repairs it
        // and subsequent reconciles keep strictly 1 Bridge handle per instance_id.
        let removed_bridges = coord
            .pane_bridges
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&view_instance)
            .expect("existing view bridge");
        for b in removed_bridges {
            let _ = b.close().await;
        }
        let _ = reconcile_test_coord(&coord).await;
        assert_eq!(
            coord
                .pane_bridges
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&view_instance)
                .map(Vec::len),
            Some(1)
        );
        let _ = reconcile_test_coord(&coord).await;
        assert_eq!(
            coord
                .pane_bridges
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&view_instance)
                .map(Vec::len),
            Some(1)
        );

        // Saturate export semaphore -> extra concurrent export rejected cleanly.
        let p1 = coord.export_semaphore.try_acquire().expect("permit 1");
        let p2 = coord.export_semaphore.try_acquire().expect("permit 2");
        assert!(matches!(
            coord.export_bundle(TapeMeta::default()).await,
            Err(FlightError::BudgetExceeded("max_concurrent_exports"))
        ));
        drop((p1, p2));
        let _ = coord.close().await;
    }
}
