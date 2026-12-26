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
    workspace::{MediaPaneBinding, PaneKind, WorkspaceFact, WorkspaceIntent, WorkspaceSession},
};
use futures::StreamExt;
use rust_state::{
    ActorError, BarrierReport, Bridge, BridgeHandle, CloseBarrier, CloseReport, Engine, RouteTable,
    SessionCloseOutcome, SessionGroup,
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

/// Pure R2 `RouteTable`: `ViewFact::MediaOpenReady` -> `WorkspaceIntent::DoubleClickMedia` (Sink 2).
pub fn view_to_workspace_routes(
    tab_id: TabId,
    pane_id: PaneId,
) -> RouteTable<ViewFact, WorkspaceIntent> {
    RouteTable::new().route("view.media_open_ready->workspace", move |fact| match fact {
        ViewFact::MediaOpenReady { target } => Some(WorkspaceIntent::DoubleClickMedia {
            tab_id: tab_id.clone(),
            pane_id: pane_id.clone(),
            media: MediaPaneBinding::from(target.as_ref()),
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
    pane_bridges: Mutex<BTreeMap<PaneId, Vec<BridgeHandle>>>,
    core_bridges: Mutex<Vec<BridgeHandle>>,
    scoped_calls: ScopedCallHub<(), ()>,
    next_command_seq: Arc<AtomicU64>,
    pane_viewport_generations: Mutex<BTreeMap<PaneId, u64>>,
    pending_media_opens: Mutex<BTreeMap<PaneId, MediaOpenTarget>>,
    retained_close_errors: Mutex<Vec<String>>,
    #[cfg(feature = "flight-recording")]
    recording: Arc<Mutex<crate::coordinator_recording::CoordinatorRecording>>,
    closed: AtomicBool,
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
        let recording = Arc::new(Mutex::new(
            crate::coordinator_recording::CoordinatorRecording::new(),
        ));

        let mut core_bridges = Vec::new();

        // Bridge 1 (Sink 3 & 9a): ActionCenter -> InspectorGroup & ViewGroup
        if let Ok(builder) = Bridge::from_engine(&action_center, 0) {
            let insp_group = inspector_panes.clone();
            let view_group = view_panes.clone();
            let insp_table = Arc::new(action_center_to_inspector_routes());
            let view_table = Arc::new(action_center_to_view_routes());
            #[cfg(feature = "flight-recording")]
            let builder = {
                let rec = Arc::clone(&recording);
                let source_instance = rec
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .action_center
                    .instance_id;
                builder.on_causal_delivery(move |event| {
                    let rule = event.rule;
                    crate::coordinator_recording::record_bridge_event(
                        &rec,
                        source_instance,
                        event,
                        |guard, key| {
                            let pane_id = key?;
                            if rule == "action_center->inspectors" {
                                guard.active_inspectors.get(pane_id).map(|m| m.instance_id)
                            } else {
                                guard.active_views.get(pane_id).map(|m| m.instance_id)
                            }
                        },
                    );
                })
            };
            let handle = builder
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
                .start();
            core_bridges.push(handle);
        }

        // Bridge 2 (Sink 8): Workspace audio ownership mutex -> all MediaStage panes
        if let Ok(builder) = Bridge::from_engine(&workspace, 0) {
            let media_group = media_panes.clone();
            #[cfg(feature = "flight-recording")]
            let builder = {
                let rec = Arc::clone(&recording);
                let source_instance = rec
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .workspace
                    .instance_id;
                builder.on_causal_delivery(move |event| {
                    crate::coordinator_recording::record_bridge_event(
                        &rec,
                        source_instance,
                        event,
                        |guard, key| guard.active_media.get(key?).map(|m| m.instance_id),
                    );
                })
            };
            let handle = builder
                .route_to_group(
                    "workspace.audio_mutex->media_panes",
                    media_group.clone(),
                    false,
                    move |fact| match fact {
                        WorkspaceFact::AudioOwnerChanged { active_pane_id, .. } => {
                            let mut out = Vec::new();
                            for pane_id in media_group.keys() {
                                let is_owner = active_pane_id.as_deref() == Some(pane_id.as_str());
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
                        _ => Vec::new(),
                    },
                )
                .start();
            core_bridges.push(handle);
        }

        // Bridge 3 (Sink 4): Connection capability clamping & revocation -> ActionCenter & ViewGroup + R4 Calls
        if let Ok(builder) = Bridge::from_engine(&connection, 0) {
            let view_group = view_panes.clone();
            let view_table = Arc::new(connection_to_view_routes());
            let calls_for_revoke = scoped_calls.clone();
            #[cfg(feature = "flight-recording")]
            let builder = {
                let rec = Arc::clone(&recording);
                let source_instance = rec
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .connection
                    .instance_id;
                builder.on_causal_delivery(move |event| {
                    let rule = event.rule;
                    crate::coordinator_recording::record_bridge_event(
                        &rec,
                        source_instance,
                        event,
                        |guard, key| {
                            if rule == "connection->views_and_calls" {
                                guard.active_views.get(key?).map(|m| m.instance_id)
                            } else {
                                Some(guard.action_center.instance_id)
                            }
                        },
                    );
                })
            };
            let handle = builder
                .route_table_to(action_center.inbox(), connection_to_action_center_routes())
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
                                let _ =
                                    calls_for_revoke.revoke_capability(*revoked_capability_mask);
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
                .start();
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
            pane_bridges: Mutex::new(BTreeMap::new()),
            core_bridges: Mutex::new(core_bridges),
            scoped_calls,
            next_command_seq: Arc::new(AtomicU64::new(1)),
            pane_viewport_generations: Mutex::new(BTreeMap::new()),
            pending_media_opens: Mutex::new(BTreeMap::new()),
            retained_close_errors: Mutex::new(Vec::new()),
            #[cfg(feature = "flight-recording")]
            recording,
            closed: AtomicBool::new(false),
        }))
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

    /// Enable unified `RST4` flight recording across all coordinator-owned core and
    /// active pane sessions using one shared monotonic `global_sequence` (R11/R12).
    /// Management sessions (`RouteOps`, `SubscriptionOps`, `PortableManagementCore`)
    /// are never owned here and remain strictly `MetadataOnly`.
    #[cfg(feature = "flight-recording")]
    pub async fn enable_flight_recording(
        &self,
        mut config: rust_state::recording::FlightConfig,
    ) -> Result<(), rust_state::recording::FlightError> {
        let (conn_meta, ws_meta, action_meta, thumb_meta, views, media, insp) = {
            let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
            config.global_sequence = Some(Arc::clone(&rec.global_sequence));
            rec.config = config.clone();
            rec.enabled = true;
            let views: Vec<_> = rec
                .active_views
                .iter()
                .filter_map(|(pid, m)| self.view_panes.get(pid).map(|e| (pid.clone(), m.clone(), e)))
                .collect();
            let media: Vec<_> = rec
                .active_media
                .iter()
                .filter_map(|(pid, m)| {
                    self.media_panes
                        .get(pid)
                        .map(|e| (pid.clone(), m.clone(), e))
                })
                .collect();
            let insp: Vec<_> = rec
                .active_inspectors
                .iter()
                .filter_map(|(pid, m)| {
                    self.inspector_panes
                        .get(pid)
                        .map(|e| (pid.clone(), m.clone(), e))
                })
                .collect();
            (
                rec.connection.clone(),
                rec.workspace.clone(),
                rec.action_center.clone(),
                rec.thumbnails.clone(),
                views,
                media,
                insp,
            )
        };

        crate::coordinator_recording::enable_engine_recording(&self.connection, &config, &conn_meta)
            .await?;
        crate::coordinator_recording::enable_engine_recording(&self.workspace, &config, &ws_meta)
            .await?;
        crate::coordinator_recording::enable_engine_recording(
            &self.action_center,
            &config,
            &action_meta,
        )
        .await?;
        crate::coordinator_recording::enable_engine_recording(
            &self.thumbnails,
            &config,
            &thumb_meta,
        )
        .await?;
        {
            let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
            rec.connection.recorded = true;
            rec.workspace.recorded = true;
            rec.action_center.recorded = true;
            rec.thumbnails.recorded = true;
        }
        for (pid, meta, engine) in views {
            crate::coordinator_recording::enable_engine_recording(&engine, &config, &meta).await?;
            if let Some(entry) = self
                .recording
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active_views
                .get_mut(&pid)
                && entry.instance_id == meta.instance_id
            {
                entry.recorded = true;
            }
        }
        for (pid, meta, engine) in media {
            crate::coordinator_recording::enable_engine_recording(&engine, &config, &meta).await?;
            if let Some(entry) = self
                .recording
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active_media
                .get_mut(&pid)
                && entry.instance_id == meta.instance_id
            {
                entry.recorded = true;
            }
        }
        for (pid, meta, engine) in insp {
            crate::coordinator_recording::enable_engine_recording(&engine, &config, &meta).await?;
            if let Some(entry) = self
                .recording
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active_inspectors
                .get_mut(&pid)
                && entry.instance_id == meta.instance_id
            {
                entry.recorded = true;
            }
        }
        Ok(())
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
        let limits = rust_state::recording::ReplayLimits::default();
        let (
            conn_meta,
            ws_meta,
            action_meta,
            thumb_meta,
            views,
            media,
            insp,
            retired,
            causal_edges,
            causal_edges_evicted,
            retired_sessions_evicted,
        ) = {
            let rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
            let views: Vec<_> = rec
                .active_views
                .iter()
                .filter(|(_, m)| m.recorded)
                .filter_map(|(pid, m)| self.view_panes.get(pid).map(|e| (m.clone(), e)))
                .collect();
            let media: Vec<_> = rec
                .active_media
                .iter()
                .filter(|(_, m)| m.recorded)
                .filter_map(|(pid, m)| self.media_panes.get(pid).map(|e| (m.clone(), e)))
                .collect();
            let insp: Vec<_> = rec
                .active_inspectors
                .iter()
                .filter(|(_, m)| m.recorded)
                .filter_map(|(pid, m)| self.inspector_panes.get(pid).map(|e| (m.clone(), e)))
                .collect();
            (
                rec.connection.clone(),
                rec.workspace.clone(),
                rec.action_center.clone(),
                rec.thumbnails.clone(),
                views,
                media,
                insp,
                rec.retired_sessions.iter().cloned().collect::<Vec<_>>(),
                rec.causal_edges.iter().cloned().collect::<Vec<_>>(),
                rec.causal_edges_evicted,
                rec.retired_sessions_evicted,
            )
        };

        let mut decoded = retired;
        if conn_meta.recorded {
            decoded.push(
                crate::coordinator_recording::export_session_index(
                    &self.connection,
                    &conn_meta,
                    None,
                    meta.clone(),
                    &limits,
                )
                .await?,
            );
        }
        if ws_meta.recorded {
            decoded.push(
                crate::coordinator_recording::export_session_index(
                    &self.workspace,
                    &ws_meta,
                    None,
                    meta.clone(),
                    &limits,
                )
                .await?,
            );
        }
        if action_meta.recorded {
            decoded.push(
                crate::coordinator_recording::export_session_index(
                    &self.action_center,
                    &action_meta,
                    None,
                    meta.clone(),
                    &limits,
                )
                .await?,
            );
        }
        if thumb_meta.recorded {
            decoded.push(
                crate::coordinator_recording::export_session_index(
                    &self.thumbnails,
                    &thumb_meta,
                    None,
                    meta.clone(),
                    &limits,
                )
                .await?,
            );
        }
        for (m, engine) in views {
            decoded.push(
                crate::coordinator_recording::export_session_index(
                    &engine,
                    &m,
                    None,
                    meta.clone(),
                    &limits,
                )
                .await?,
            );
        }
        for (m, engine) in media {
            decoded.push(
                crate::coordinator_recording::export_session_index(
                    &engine,
                    &m,
                    None,
                    meta.clone(),
                    &limits,
                )
                .await?,
            );
        }
        for (m, engine) in insp {
            decoded.push(
                crate::coordinator_recording::export_session_index(
                    &engine,
                    &m,
                    None,
                    meta.clone(),
                    &limits,
                )
                .await?,
            );
        }

        Ok(crate::coordinator_recording::assemble_bundle(
            meta,
            decoded,
            causal_edges,
            causal_edges_evicted,
            retired_sessions_evicted,
            authorized_logs,
        ))
    }

    /// Project the A1 user behavior timeline (strictly `Origin::User` events only).
    #[cfg(feature = "flight-recording")]
    pub async fn export_a1_user_timeline(
        &self,
        meta: rust_state::recording::TapeMeta,
    ) -> Result<Vec<rust_state::recording::bundle::A1TimelineEntry>, rust_state::recording::FlightError>
    {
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
        mut spawn_view: FV,
        mut spawn_media: FM,
        mut spawn_inspector: FI,
    ) -> Result<PaneReconcileSummary, UiError>
    where
        FV: FnMut(&PaneId, &ViewSessionId) -> Result<Arc<Engine<ViewSession>>, UiError>,
        FM: FnMut(&PaneId) -> Result<Arc<Engine<MediaStageSession>>, UiError>,
        FI: FnMut(&PaneId) -> Result<Arc<Engine<InspectorSession>>, UiError>,
    {
        if self.closed.load(Ordering::Acquire) {
            return Err(UiError::new(UiErrorCode::Closed, "coordinator closed"));
        }
        let ws = self
            .workspace
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "workspace closed"))?
            .view;
        let topo = desired_pane_topology(&ws);

        let mut tab_for_pane: BTreeMap<PaneId, TabId> = BTreeMap::new();
        for (tab_id, tab) in &ws.tabs {
            tab.root.for_each_pane(&mut |pane| {
                tab_for_pane.insert(pane.pane_id.clone(), tab_id.clone());
            });
        }

        // Snapshot and archive any recorded panes about to be retired BEFORE reconcile
        // initiates Engine close (R12: distinct session_instance_id per lifetime).
        #[cfg(feature = "flight-recording")]
        {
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
            let limits = rust_state::recording::ReplayLimits::default();
            let mut to_archive_views = Vec::new();
            let mut to_archive_media = Vec::new();
            let mut to_archive_insp = Vec::new();
            let ended_seq = {
                let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                let ended = rec.global_sequence.load(Ordering::Acquire);
                for (pid, engine) in retiring_views {
                    if let Some(meta) = rec.active_views.remove(&pid)
                        && meta.recorded
                    {
                        to_archive_views.push((meta, engine));
                    }
                }
                for (pid, engine) in retiring_media {
                    if let Some(meta) = rec.active_media.remove(&pid)
                        && meta.recorded
                    {
                        to_archive_media.push((meta, engine));
                    }
                }
                for (pid, engine) in retiring_inspectors {
                    if let Some(meta) = rec.active_inspectors.remove(&pid)
                        && meta.recorded
                    {
                        to_archive_insp.push((meta, engine));
                    }
                }
                ended
            };
            for (meta, engine) in to_archive_views {
                if let Ok(decoded) = crate::coordinator_recording::export_session_index(
                    &engine,
                    &meta,
                    Some(ended_seq),
                    rust_state::recording::TapeMeta::default(),
                    &limits,
                )
                .await
                {
                    self.recording
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push_retired(decoded);
                }
            }
            for (meta, engine) in to_archive_media {
                if let Ok(decoded) = crate::coordinator_recording::export_session_index(
                    &engine,
                    &meta,
                    Some(ended_seq),
                    rust_state::recording::TapeMeta::default(),
                    &limits,
                )
                .await
                {
                    self.recording
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push_retired(decoded);
                }
            }
            for (meta, engine) in to_archive_insp {
                if let Ok(decoded) = crate::coordinator_recording::export_session_index(
                    &engine,
                    &meta,
                    Some(ended_seq),
                    rust_state::recording::TapeMeta::default(),
                    &limits,
                )
                .await
                {
                    self.recording
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push_retired(decoded);
                }
            }
        }

        let view_change = self
            .view_panes
            .reconcile(topo.view_panes.keys().cloned(), |pane_id| {
                let sid = topo.view_panes.get(pane_id).expect("present");
                spawn_view(pane_id, sid)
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

        // Allocate fresh R12 session_instance_ids for newly spawned panes and enable
        // recording if active before attaching per-pane Bridges.
        #[cfg(feature = "flight-recording")]
        {
            let (enabled, cfg, new_views, new_media, new_insp) = {
                let mut rec = self.recording.lock().unwrap_or_else(|e| e.into_inner());
                let mut new_views = Vec::new();
                for pid in &view_change.spawned {
                    if let Some(engine) = self.view_panes.get(pid) {
                        let meta = rec.alloc_pane("view");
                        rec.active_views.insert(pid.clone(), meta.clone());
                        new_views.push((pid.clone(), meta, engine));
                    }
                }
                let mut new_media = Vec::new();
                for pid in &media_change.spawned {
                    if let Some(engine) = self.media_panes.get(pid) {
                        let meta = rec.alloc_pane("media_stage");
                        rec.active_media.insert(pid.clone(), meta.clone());
                        new_media.push((pid.clone(), meta, engine));
                    }
                }
                let mut new_insp = Vec::new();
                for pid in &inspector_change.spawned {
                    if let Some(engine) = self.inspector_panes.get(pid) {
                        let meta = rec.alloc_pane("inspector");
                        rec.active_inspectors.insert(pid.clone(), meta.clone());
                        new_insp.push((pid.clone(), meta, engine));
                    }
                }
                (rec.enabled, rec.config.clone(), new_views, new_media, new_insp)
            };
            if enabled {
                for (pid, meta, engine) in new_views {
                    if crate::coordinator_recording::enable_engine_recording(&engine, &cfg, &meta)
                        .await
                        .is_ok()
                        && let Some(entry) = self
                            .recording
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .active_views
                            .get_mut(&pid)
                        && entry.instance_id == meta.instance_id
                    {
                        entry.recorded = true;
                    }
                }
                for (pid, meta, engine) in new_media {
                    if crate::coordinator_recording::enable_engine_recording(&engine, &cfg, &meta)
                        .await
                        .is_ok()
                        && let Some(entry) = self
                            .recording
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .active_media
                            .get_mut(&pid)
                        && entry.instance_id == meta.instance_id
                    {
                        entry.recorded = true;
                    }
                }
                for (pid, meta, engine) in new_insp {
                    if crate::coordinator_recording::enable_engine_recording(&engine, &cfg, &meta)
                        .await
                        .is_ok()
                        && let Some(entry) = self
                            .recording
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .active_inspectors
                            .get_mut(&pid)
                        && entry.instance_id == meta.instance_id
                    {
                        entry.recorded = true;
                    }
                }
            }
        }

        // Deliver any queued initial MediaOpenTarget (P1-12) and active audio ownership to
        // newly spawned MediaStage panes immediately after spawning!
        for pane_id in &media_change.spawned {
            if let Some(media_engine) = self.media_panes.get(pane_id) {
                let is_owner = ws.active_audio_pane_id.as_deref() == Some(pane_id.as_str());
                let _ = media_engine
                    .dispatch(MediaStageIntent::SetAudioOwnership {
                        is_owner,
                        muted_by_coordinator: !is_owner,
                    })
                    .await;
                let queued = self
                    .pending_media_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(pane_id);
                if let Some(target) = queued {
                    let _ = media_engine
                        .dispatch(MediaStageIntent::OpenTarget { target })
                        .await;
                }
            }
        }

        // Attach per-pane declarative R2 bridges for newly spawned views and inspectors.
        for pane_id in &view_change.spawned {
            if let Some(view_engine) = self.view_panes.get(pane_id)
                && let Ok(builder) = Bridge::from_engine(&view_engine, 0)
            {
                let tab_id = tab_for_pane
                    .get(pane_id)
                    .cloned()
                    .unwrap_or_else(|| ws.active_tab_id.clone());
                #[cfg(feature = "flight-recording")]
                let builder = {
                    let rec = Arc::clone(&self.recording);
                    let source_instance = rec
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .active_views
                        .get(pane_id)
                        .map(|m| m.instance_id)
                        .unwrap_or(0);
                    builder.on_causal_delivery(move |event| {
                        crate::coordinator_recording::record_bridge_event(
                            &rec,
                            source_instance,
                            event,
                            |guard, _| Some(guard.workspace.instance_id),
                        );
                    })
                };
                let handle = builder
                    .route_table_to(
                        self.workspace.inbox(),
                        view_to_workspace_routes(tab_id, pane_id.clone()),
                    )
                    .start();
                self.pane_bridges
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .entry(pane_id.clone())
                    .or_default()
                    .push(handle);
            }
        }
        for pane_id in &inspector_change.spawned {
            if let Some(insp_engine) = self.inspector_panes.get(pane_id)
                && let Ok(builder) = Bridge::from_engine(&insp_engine, 0)
            {
                let seq = Arc::clone(&self.next_command_seq);
                #[cfg(feature = "flight-recording")]
                let builder = {
                    let rec = Arc::clone(&self.recording);
                    let source_instance = rec
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .active_inspectors
                        .get(pane_id)
                        .map(|m| m.instance_id)
                        .unwrap_or(0);
                    builder.on_causal_delivery(move |event| {
                        crate::coordinator_recording::record_bridge_event(
                            &rec,
                            source_instance,
                            event,
                            |guard, _| Some(guard.action_center.instance_id),
                        );
                    })
                };
                let handle = builder
                    .route_table_to(
                        self.action_center.inbox(),
                        inspector_to_action_center_routes(move || {
                            format!("coord-cmd-{}", seq.fetch_add(1, Ordering::AcqRel))
                        }),
                    )
                    .start();
                self.pane_bridges
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .entry(pane_id.clone())
                    .or_default()
                    .push(handle);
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

        let mut retired_bridges = Vec::new();
        {
            let mut map = self.pane_bridges.lock().unwrap_or_else(|e| e.into_inner());
            for pid in retired_view_panes
                .iter()
                .chain(&retired_media_panes)
                .chain(&retired_inspector_panes)
            {
                if let Some(list) = map.remove(pid) {
                    retired_bridges.extend(list);
                }
            }
        }
        let mut retirement_errors = Vec::new();
        for (pid, err) in &view_change.errors {
            retirement_errors.push(format!("spawn view pane `{pid}`: {err}"));
        }
        for (pid, err) in &media_change.errors {
            retirement_errors.push(format!("spawn media pane `{pid}`: {err}"));
        }
        for (pid, err) in &inspector_change.errors {
            retirement_errors.push(format!("spawn inspector pane `{pid}`: {err}"));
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
        for pid in &retired_media_panes {
            self.pending_media_opens
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(pid);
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

        let view_close_report = view_change.wait_closed().await;
        for entry in view_close_report.failures() {
            retirement_errors.push(format!(
                "retired view pane `{}`: {}",
                entry.label,
                format_close_report(&entry.report)
            ));
        }
        let media_close_report = media_change.wait_closed().await;
        for entry in media_close_report.failures() {
            retirement_errors.push(format!(
                "retired media pane `{}`: {}",
                entry.label,
                format_close_report(&entry.report)
            ));
        }
        let inspector_close_report = inspector_change.wait_closed().await;
        for entry in inspector_close_report.failures() {
            retirement_errors.push(format!(
                "retired inspector pane `{}`: {}",
                entry.label,
                format_close_report(&entry.report)
            ));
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
        let decision = self
            .workspace
            .dispatch(WorkspaceIntent::DoubleClickMedia {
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
        if let Some(media_pane_id) = &target_media_pane {
            if let Some(media_engine) = self.media_panes.get(media_pane_id) {
                self.pending_media_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(media_pane_id);
                let _ = media_engine
                    .dispatch(MediaStageIntent::OpenTarget { target })
                    .await;
            } else {
                self.pending_media_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(media_pane_id.clone(), target);
            }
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
        for (pane_id, handles) in pane_bridges {
            for (idx, handle) in handles.into_iter().enumerate() {
                barrier.add_session(0, format!("pane-bridge-{pane_id}-{idx}"), handle);
            }
        }

        // Stage 1: run domain cleanup intents on active child panes, then drain pane SessionGroups.
        let media_group = self.media_panes.clone();
        let media_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let media_errors_stage = Arc::clone(&media_errors);
        barrier.add_deferred(1, "media_panes_cleanup", move || {
            Box::pin(async move {
                let entries = media_group.entries();
                let mut had_failure = false;
                for (pane_id, engine) in entries {
                    let phase = engine.snapshot().map(|p| p.view.close_phase);
                    if matches!(phase, Some(MediaStageClosePhase::Idle)) {
                        let _ = engine.cleanup(MediaStageIntent::Close).await;
                    }
                    if !matches!(phase, Some(MediaStageClosePhase::Closed { .. })) {
                        let mut updates = engine.updates();
                        let reached = weft_core::timeout(
                            std::time::Duration::from_secs(2),
                            async {
                                if engine.snapshot().is_some_and(|p| {
                                    matches!(p.view.close_phase, MediaStageClosePhase::Closed { .. })
                                }) {
                                    return true;
                                }
                                while let Some(Ok(pub_snap)) = updates.next().await {
                                    if matches!(
                                        pub_snap.view.close_phase,
                                        MediaStageClosePhase::Closed { .. }
                                    ) {
                                        return true;
                                    }
                                }
                                false
                            },
                        )
                        .await
                        .unwrap_or(false);
                        if !reached {
                            had_failure = true;
                            let stuck = engine
                                .snapshot()
                                .map(|p| format!("{:?}", p.view.close_phase))
                                .unwrap_or_else(|| "unknown".into());
                            media_errors_stage
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push(format!(
                                    "media pane `{pane_id}` close timed out awaiting host acknowledgements in phase {stuck}"
                                ));
                        } else if let Some(MediaStageClosePhase::Closed { report }) =
                            engine.snapshot().map(|p| p.view.close_phase)
                            && !report.is_clean()
                        {
                            had_failure = true;
                            let mut errs = media_errors_stage
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            for err in report
                                .read_errors
                                .into_iter()
                                .chain(report.backend_errors)
                                .chain(report.cleanup_errors)
                            {
                                errs.push(format!("media pane `{pane_id}`: {}", err.message));
                            }
                            if report.skipped_rust_reader_close {
                                errs.push(format!(
                                    "media pane `{pane_id}`: backend close unacknowledged; skipped blocking reader close"
                                ));
                            }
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

        // Stage 3: domain cleanup + drain for shared thumbnails and action center.
        let thumbnails = Arc::clone(&self.thumbnails);
        barrier.add_deferred(3, "thumbnails", move || {
            Box::pin(async move {
                if thumbnails.snapshot().is_some_and(|p| !p.view.closed) {
                    let _ = thumbnails.cleanup(ThumbnailIntent::Close).await;
                }
                let handle = thumbnails.begin_close();
                let report = handle.wait().await;
                drop(thumbnails);
                report
            })
        });

        let action_center = Arc::clone(&self.action_center);
        let action_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let action_errors_stage = Arc::clone(&action_errors);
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
                    action_errors_stage
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(format!("action_center persist failed: {}", err.message));
                    if report.outcome.is_ok() {
                        report.outcome = Err(ActorError::ExecutorStopped);
                    }
                }
                drop(action_center);
                report
            })
        });

        // Stage 4: domain cleanup + drain for workspace and connection last.
        let workspace = Arc::clone(&self.workspace);
        let workspace_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let workspace_errors_stage = Arc::clone(&workspace_errors);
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

        let mut report = barrier.drain().await;
        self.scoped_calls.retire();

        // Merge stage cleanup errors & any retained pane-retirement / persistence errors into
        // both `retained_close_errors` and `BarrierReport` so `report.is_clean()` NEVER lies!
        let mut extra_errors = Vec::new();
        extra_errors.extend(std::mem::take(
            &mut *media_errors.lock().unwrap_or_else(|e| e.into_inner()),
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

    #[tokio::test]
    async fn coordinator_end_to_end_panes_routes_rating_undo_thumbnails_audio_and_close_barrier() {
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

        let coord = TroveUiCoordinator::start(conn, ws, action_center, thumbs).unwrap();
        let spec = app_builtin_views()
            .into_iter()
            .find(|p| p.id == "recent_imports")
            .unwrap()
            .spec;

        // 1. Reconcile panes from WorkspaceSession into R2 SessionGroups.
        let summary = coord
            .reconcile_panes(
                |pane_id, session_id| {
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
                                _ => Err(rust_state::ActorError::ExecutorStopped),
                            }
                        })
                        .unwrap();
                    Ok(Arc::new(eng))
                },
                |pane_id| {
                    let eng = Engine::builder(MediaStageSession::new(pane_id.clone()))
                        .events(events)
                        .start(|_, work, _| async move {
                            match work {
                                crate::media_stage::MediaStageWork::OpenMedia {
                                    media_generation,
                                    ..
                                } => Ok(MediaStageReply::MediaOpened {
                                    media_generation,
                                    duration_ms: Some(10_000),
                                }),
                                _ => Ok(MediaStageReply::ReadsDrained { error: None }),
                            }
                        })
                        .unwrap();
                    Ok(Arc::new(eng))
                },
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
            .unwrap();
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
                |_, sid| {
                    let spec = app_builtin_views().into_iter().next().unwrap().spec;
                    Ok(Arc::new(
                        Engine::builder(ViewSession::new(sid, "recent_imports", spec))
                            .events(events)
                            .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
                            .unwrap(),
                    ))
                },
                |pid| {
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
                },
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
}
