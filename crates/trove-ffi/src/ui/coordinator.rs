//! UniFFI handle over `trove_ui::TroveUiCoordinator`, wired end-to-end onto the
//! single-writer ordered publisher (`PublishedSession<S>`), `PaneInstanceRegistry`,
//! and factory `CoordinatorRootRegistry` (`Opening -> Active -> Closing -> Closed`).
//!
//! Guarantees:
//! - Every state stream emits canonical ordered `UiSnapshotEnvelope` JSON bound to
//!   a per-open UUIDv7 `instance_id` with lossless `U64String` counters.
//! - Atomic `observe_*` cuts return `(initial_envelope, strictly_subsequent_stream, facts)`.
//! - Every `dispatch_*` and `complete_*` returns pure `UiDispatchDecision` JSON ONLY
//!   (never embeds a renderable snapshot payload).
//! - Workspace host directives (`CloneViewSession`, `OpenMediaInPane`, `PauseMediaPane`,
//!   `ResumeMediaPane`, `MuteAudioPane`, `ApplyAudioState`, `StopAudioTrack`,
//!   `DrainTabResources`, `DrainAllSessions`) use real `Delivery::Host` with zero
//!   fabricated completions and full 4-tuple `(instance_id, session_id, generation, task_id)`.
//! - Non-sensitive `ThumbnailWindowSession` is replayable (`M2CausalClosed`,
//!   `unrecorded == []`) while preserving strict two-phase acknowledgement for
//!   `ReleaseLease` / `EvictCacheEntry`.

use super::{
    ActiveStageMedia, AppCoordinator, AppJournalCommandStore, ClosableSession,
    MEDIA_READ_DRAIN_TIMEOUT, SyncedStageSignature, UiCloseReport, UiFactEvent, UiFfiError,
    UiRowActionTarget, UiRowFrame, UiSnapshotEnvelope, UiTaskRef, UiWorkDisposition, UiWorkState,
    VIEW_PAGE_SIZE, ViewViewportAnchor, adjacent, build_batch_view_context,
    build_batch_works_view_spec, enforce_action_intent_permissions,
    execute_action_work_with_journal_checkpoint, fulfill_media_stage_boundary_request,
    map_library_error_to_stage_error, map_media_error_to_stage_error, media_host_generation,
    prepare_view_row_action_intent,
    publisher::{
        PaneInstanceRegistry, PublishedFullObservation, PublishedObservation,
        PublishedRowObservation, PublishedSession, RevocablePublisher,
    },
    query_depends_on_rating, query_remote_watermark_confirmation,
    receipts::{Directives, PendingWorkDirective},
    registry::CoordinatorCloseHook,
    resolve_media_sequence_for_source, rows, serialize_media_stage_snapshot,
    serialize_thumbnail_window_snapshot,
    session::{
        Delivery, PendingWorkEventWire, PendingWorkMetaWire, PendingWorkSnapshotWire,
        PendingWorkUpdateWire,
    },
    workspace_store::WorkspaceStore,
};
use crate::{
    LibraryError, MediaCommand, MediaError, TroveImageSession,
    library::{TroveLibrary, TroveLibraryMedia},
};
use futures::{StreamExt, stream};
use rust_runtime::{BoxFuture, BoxStream, CancellationToken, TaskHandle};
use rust_state::{
    ActorError, BarrierReport, Command, Engine, Event, MonotonicClock, PendingEvent, Store,
    WorkClassification, drive_debounce,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
};
use tokio::sync::watch;
use trove_core::{
    library::{
        ItemVersion, Library,
        views::{
            ViewSourceKind, ViewSpec,
            presets::{AppBuiltinMountRefs, app_builtin_views_with_refs},
        },
    },
    scoped_calls::scoped_source_id,
};
use trove_ui::{
    ActionCategory, ActionCenter, ActionIntent, BatchViewOpenContext, BuiltinViewAlias,
    Capabilities, CommandPersistenceStore, ConnectionIntent, ConnectionReply, ConnectionSession,
    ConnectionSnapshot, InspectorIntent, InspectorSession, LayoutChrome, ListColumnPreferences,
    MediaItemKind, MediaOpenTarget, MediaPaneState, MediaSequenceSource, MediaStageClosePhase,
    MediaStageError, MediaStageErrorKind, MediaStageFact, MediaStageIntent, MediaStageReply,
    MediaStageSession, MediaStageWork, PaneKind, Rect, ResourceBudget, SyncCommitState,
    ThumbnailDerivationKind, ThumbnailIntent, ThumbnailPixelTier, ThumbnailReply,
    ThumbnailWindowSession, ThumbnailWork, TroveUiCoordinator, UiError, UiErrorCode, ViewIntent,
    ViewReference, ViewReply, ViewSession, ViewWork, WorkspaceIntent, WorkspaceReply,
    WorkspaceSession, WorkspaceSnapshot, WorkspaceWork, canonical_category_for_action_key,
    compute_layout_with_stacks,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, execute_connection_work, execute_inspector_work,
        execute_view_work,
    },
    presentation,
};

impl SyncedStageSignature {
    fn already_synced(&self, pane: &MediaPaneState, previous: Option<&Self>) -> bool {
        // Even a repeated paused frame at zero must acknowledge a reused player.
        !pane.awaiting_stage_open
            && pane.stage_generation == self.media_generation
            && pane.matches_target(&self.binding)
            && (previous == Some(self)
                || (pane.is_playing == self.is_playing && pane.position_ms == self.position_ms))
    }
}

pub(super) fn classify_thumbnail_work(work: &ThumbnailWork) -> WorkClassification {
    match work {
        ThumbnailWork::DecodeThumbnail { .. } => WorkClassification {
            sensitive: false,
            kind: Some("decode_thumbnail".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        ThumbnailWork::ReleaseLease { .. } => WorkClassification {
            sensitive: false,
            kind: Some("release_lease".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: true,
        },
        ThumbnailWork::EvictCacheEntry { .. } => WorkClassification {
            sensitive: false,
            kind: Some("evict_cache_entry".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: true,
        },
    }
}

pub(super) fn barrier_report_to_ui_close(report: BarrierReport) -> UiCloseReport {
    let mut errors = Vec::new();
    for entry in report.failures() {
        let mut parts = Vec::new();
        if let Some(fault) = entry.report.first_failure {
            parts.push(format!("fault={:?}", fault.failure));
        }
        if let Err(err) = entry.report.outcome {
            parts.push(format!("outcome={err}"));
        }
        if entry.report.draining != 0 {
            parts.push(format!("draining={}", entry.report.draining));
        }
        if entry.report.outstanding != 0 {
            parts.push(format!("outstanding={}", entry.report.outstanding));
        }
        if entry.report.unacknowledged != 0 {
            parts.push(format!("unacknowledged={}", entry.report.unacknowledged));
        }
        errors.push(format!(
            "stage {} `{}`: {}",
            entry.stage,
            entry.label,
            parts.join(", ")
        ));
    }
    UiCloseReport {
        clean: errors.is_empty(),
        errors,
    }
}

fn clamp_capabilities(requested: Capabilities, ceiling: Capabilities) -> Capabilities {
    Capabilities {
        local_library: requested.local_library && ceiling.local_library,
        local_management: requested.local_management && ceiling.local_management,
        remote_media: requested.remote_media && ceiling.remote_media,
        remote_management: requested.remote_management && ceiling.remote_management,
        search_ready: requested.search_ready && ceiling.search_ready,
    }
}

fn workspace_host_generation(work: &WorkspaceWork) -> Option<u64> {
    match work {
        WorkspaceWork::DebounceTimer { .. } | WorkspaceWork::PersistWorkspace { .. } => None,
        WorkspaceWork::CloneViewSession { .. }
        | WorkspaceWork::OpenMediaInPane { .. }
        | WorkspaceWork::PauseMediaPane { .. }
        | WorkspaceWork::ResumeMediaPane { .. }
        | WorkspaceWork::MuteAudioPane { .. }
        | WorkspaceWork::ApplyAudioState { .. }
        | WorkspaceWork::StopAudioTrack { .. }
        | WorkspaceWork::DrainTabResources { .. }
        | WorkspaceWork::DrainAllSessions { .. } => Some(1),
    }
}

fn serialize_workspace_projection(
    view: &WorkspaceSnapshot,
    work: Directives<'_, WorkspaceWork>,
) -> Result<String, serde_json::Error> {
    #[derive(Serialize)]
    struct WorkspaceProjection<'a> {
        #[serde(flatten)]
        view: &'a WorkspaceSnapshot,
        pending_work: Vec<PendingWorkDirective<&'a WorkspaceWork>>,
    }
    serde_json::to_string(&WorkspaceProjection {
        view,
        pending_work: work.items(),
    })
}

fn envelope_stream_json_from_observation(
    obs: PublishedObservation,
) -> BoxStream<'static, Result<String, UiFfiError>> {
    let initial = serde_json::to_string(&obs.initial).map_err(UiFfiError::serialization);
    let tail = obs.stream.into_box_stream().map(|item| {
        item.and_then(|env| serde_json::to_string(&env).map_err(UiFfiError::serialization))
    });
    Box::pin(stream::once(async move { initial }).chain(tail))
}

fn enrich_thumbnail_pending_meta(
    mut meta: rust_state::PendingMeta,
    work: Option<&ThumbnailWork>,
) -> rust_state::PendingMeta {
    if let Some(work) = work {
        let class = classify_thumbnail_work(work);
        meta.sensitive = class.sensitive;
        meta.kind = class.kind;
        meta.privileged = class.privileged;
        meta.irreversible_once_claimed = class.irreversible_once_claimed;
        meta.requires_two_phase_ack = class.requires_two_phase_ack;
    }
    meta
}

/// Atomic observation cut pairing an initial authoritative [`UiSnapshotEnvelope`] with its
/// strictly subsequent ordered update stream and fact stream starting after `event_cursor`.
#[derive(uniffi::Object)]
pub struct TroveUiObservedStream {
    initial: UiSnapshotEnvelope,
    stream: Mutex<Option<BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>>>,
    facts: Mutex<Option<BoxStream<'static, Result<UiFactEvent, UiFfiError>>>>,
}

impl TroveUiObservedStream {
    fn from_full(obs: PublishedFullObservation) -> Arc<Self> {
        Arc::new(Self {
            initial: obs.initial,
            stream: Mutex::new(Some(obs.stream.into_box_stream())),
            facts: Mutex::new(Some(obs.facts)),
        })
    }

    fn from_envelope_only(
        initial: UiSnapshotEnvelope,
        stream: BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            initial,
            stream: Mutex::new(Some(stream)),
            facts: Mutex::new(Some(Box::pin(stream::empty()))),
        })
    }
}

#[uniffi::export]
impl TroveUiObservedStream {
    pub fn initial_envelope(&self) -> UiSnapshotEnvelope {
        self.initial.clone()
    }

    pub fn initial_envelope_json(&self) -> Result<String, UiFfiError> {
        serde_json::to_string(&self.initial).map_err(UiFfiError::serialization)
    }

    pub fn instance_id(&self) -> String {
        self.initial.instance_id.clone()
    }

    pub fn event_cursor(&self) -> u64 {
        self.initial.event_cursor
    }

    /// Consume the strictly subsequent ordered [`UiSnapshotEnvelope`] stream.
    pub fn updates(
        &self,
    ) -> Result<BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>, UiFfiError> {
        self.stream
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| UiFfiError::FailedPrecondition {
                message: "observed update stream already consumed".into(),
            })
    }

    /// Consume the strictly subsequent ordered [`UiSnapshotEnvelope`] JSON stream.
    pub fn updates_json(
        &self,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let stream = self.updates()?;
        Ok(Box::pin(stream.map(|item| {
            item.and_then(|env| serde_json::to_string(&env).map_err(UiFfiError::serialization))
        })))
    }

    /// Consume the non-coalescible fact stream beginning strictly after `initial.event_cursor`.
    pub fn facts(&self) -> Result<BoxStream<'static, Result<UiFactEvent, UiFfiError>>, UiFfiError> {
        self.facts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| UiFfiError::FailedPrecondition {
                message: "observed fact stream already consumed".into(),
            })
    }
}

/// Atomic row-delta observation cut pairing an initial full reset [`UiRowFrame`] (`base: None`)
/// with its strictly subsequent ordered incremental [`UiRowFrame`] stream.
#[derive(uniffi::Object)]
pub struct TroveUiObservedRowStream {
    initial: UiRowFrame,
    stream: Mutex<Option<BoxStream<'static, Result<UiRowFrame, UiFfiError>>>>,
}

impl TroveUiObservedRowStream {
    fn from_obs(obs: PublishedRowObservation) -> Arc<Self> {
        Arc::new(Self {
            initial: obs.initial,
            stream: Mutex::new(Some(obs.stream.into_box_stream())),
        })
    }
}

#[uniffi::export]
impl TroveUiObservedRowStream {
    pub fn initial_frame(&self) -> UiRowFrame {
        self.initial.clone()
    }

    pub fn instance_id(&self) -> String {
        self.initial.snapshot.instance_id.clone()
    }

    pub fn event_cursor(&self) -> u64 {
        self.initial.snapshot.event_cursor
    }

    pub fn updates(
        &self,
    ) -> Result<BoxStream<'static, Result<UiRowFrame, UiFfiError>>, UiFfiError> {
        self.stream
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| UiFfiError::FailedPrecondition {
                message: "observed row stream already consumed".into(),
            })
    }
}

struct CoordTopoState {
    revoked: bool,
    revision: u64,
    last_json: String,
    tx: watch::Sender<Option<UiSnapshotEnvelope>>,
}

struct CoordTopologyPublisher {
    instance_id: Arc<str>,
    revoked: Arc<AtomicBool>,
    state: Mutex<CoordTopoState>,
}

impl CoordTopologyPublisher {
    fn new(inner: &TroveUiCoordinator) -> Result<Arc<Self>, UiFfiError> {
        let instance_id: Arc<str> = uuid::Uuid::now_v7().to_string().into();
        let initial_snap = inner.snapshot()?;
        let initial_json =
            serde_json::to_string(&initial_snap).map_err(UiFfiError::serialization)?;
        let initial_env = UiSnapshotEnvelope {
            instance_id: instance_id.to_string(),
            decision_json: None,
            sequence: 0,
            revision: 0,
            view_revision: 0,
            pending_revision: 0,
            event_cursor: 0,
            generation: 0,
            json: initial_json.clone(),
        };
        let (tx, _rx) = watch::channel(Some(initial_env));
        Ok(Arc::new(Self {
            instance_id,
            revoked: Arc::new(AtomicBool::new(false)),
            state: Mutex::new(CoordTopoState {
                revoked: false,
                revision: 0,
                last_json: initial_json,
                tx,
            }),
        }))
    }

    fn instance_id(&self) -> &str {
        &self.instance_id
    }

    fn refresh(&self, inner: &TroveUiCoordinator) {
        if self.revoked.load(Ordering::Acquire) {
            return;
        }
        let Ok(snap) = inner.snapshot() else {
            return;
        };
        let Ok(json) = serde_json::to_string(&snap) else {
            return;
        };
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.revoked || st.last_json == json {
            return;
        }
        st.revision = st.revision.saturating_add(1);
        st.last_json = json.clone();
        let env = UiSnapshotEnvelope {
            instance_id: self.instance_id.to_string(),
            decision_json: None,
            sequence: st.revision,
            revision: st.revision,
            view_revision: st.revision,
            pending_revision: 0,
            event_cursor: 0,
            generation: 0,
            json,
        };
        st.tx.send_replace(Some(env));
    }

    fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.revoked = true;
        st.tx.send_replace(None);
    }

    fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if self.revoked.load(Ordering::Acquire) {
            return Err(UiFfiError::Closed);
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.revoked {
            return Err(UiFfiError::Closed);
        }
        st.tx.borrow().clone().ok_or(UiFfiError::Closed)
    }

    fn observe(
        &self,
    ) -> Result<
        (
            UiSnapshotEnvelope,
            BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>,
        ),
        UiFfiError,
    > {
        if self.revoked.load(Ordering::Acquire) {
            return Err(UiFfiError::Closed);
        }
        let (initial, rx) = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.revoked {
                return Err(UiFfiError::Closed);
            }
            let mut rx = st.tx.subscribe();
            let initial = rx.borrow_and_update().clone().ok_or(UiFfiError::Closed)?;
            (initial, rx)
        };
        let revoked = Arc::clone(&self.revoked);
        let initial_rev = initial.revision;
        let tail = Box::pin(stream::unfold(
            (rx, revoked, initial_rev),
            |(mut rx, revoked, last_rev)| async move {
                loop {
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    rx.changed().await.ok()?;
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    let env = rx.borrow_and_update().clone()?;
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    if env.revision <= last_rev {
                        continue;
                    }
                    let next_rev = env.revision;
                    return Some((Ok(env), (rx, revoked, next_rev)));
                }
            },
        ));
        Ok((initial, tail))
    }

    fn states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        match self.observe() {
            Ok((initial, tail)) => {
                let first = serde_json::to_string(&initial).map_err(UiFfiError::serialization);
                let tail_json = tail.map(|item| {
                    item.and_then(|env| {
                        serde_json::to_string(&env).map_err(UiFfiError::serialization)
                    })
                });
                Box::pin(stream::once(async move { first }).chain(tail_json))
            }
            Err(err) => Box::pin(stream::once(async move { Err(err) })),
        }
    }
}

#[derive(Clone)]
struct CoordViewPane {
    published: PublishedSession<ViewSession>,
    effective_spec: Arc<Mutex<ViewSpec>>,
    viewport_anchor: Arc<Mutex<Option<ViewViewportAnchor>>>,
    canonical_alias: Option<BuiltinViewAlias>,
}

impl RevocablePublisher for CoordViewPane {
    fn instance_id(&self) -> &str {
        self.published.instance_id()
    }
    fn session_id(&self) -> &str {
        self.published.session_id()
    }
    fn revoke(&self) {
        self.published.revoke();
    }
    fn is_revoked(&self) -> bool {
        self.published.is_revoked()
    }
}

/// A direct open owns its backend already. Resolve neighbors separately so a
/// busy library cannot delay first paint or replace the file the user chose.
async fn playback_neighbors(
    coordinator: &AppCoordinator,
    library: &Library,
    views: &PaneInstanceRegistry<CoordViewPane>,
    target: MediaOpenTarget,
    media_generation: u64,
    limit: u32,
) -> Option<MediaStageIntent> {
    let (origin, source) = views.entries().into_iter().find_map(|(_, pane)| {
        let snapshot = pane.published.current_view().ok()?;
        (snapshot.session_id == target.session_id && snapshot.generation == target.query_generation)
            .then_some((pane, snapshot.media_source))
    })?;
    let mut source = source?;
    coordinator.verify_library_pairing_ui().await.ok()?;
    // The first page of this independent lookup must capture its own head.
    // A separate state read can become stale while the holder is still paging.
    let origin_version = match source.as_mut() {
        MediaSequenceSource::View { read_version, .. }
        | MediaSequenceSource::Batch { read_version, .. } => read_version.take(),
        _ => None,
    };
    let resolved = resolve_media_sequence_for_source(
        library,
        &target.session_id,
        target.query_generation,
        *source,
        Some(&target.row_id),
        None,
        Some(&target.file_id),
        limit,
    )
    .await
    .ok()?;
    if let Some(origin_version) = origin_version {
        let (MediaSequenceSource::View {
            read_version: Some(version),
            ..
        }
        | MediaSequenceSource::Batch {
            read_version: Some(version),
            ..
        }) = resolved.window.source.as_deref()?
        else {
            return None;
        };
        if origin_version.epoch != version.epoch {
            return None;
        }
    }
    let anchor = resolved
        .window
        .sequence
        .get(resolved.group_index, resolved.member_index)?;
    let latest = origin.published.current_view().ok()?;
    if !anchor.same_identity(&target)
        || anchor.expected_hash != target.expected_hash
        || anchor.expected_size != target.expected_size
        || latest.session_id != target.session_id
        || latest.generation != target.query_generation
    {
        return None;
    }
    Some(MediaStageIntent::AttachSequenceWindow {
        media_generation,
        window: Box::new(resolved.window),
    })
}

type AdjacentTaskSlot = Arc<Mutex<Option<TaskHandle<Result<(), LibraryError>>>>>;

#[derive(Clone)]
struct CoordMediaPane {
    published: PublishedSession<MediaStageSession>,
    active_media: ActiveStageMedia,
    adjacent: Arc<Mutex<adjacent::Slot>>,
    adjacent_task: AdjacentTaskSlot,
    sequence_page_limit: Arc<AtomicU32>,
    bridge_cancel: CancellationToken,
    bridge_task: Arc<Mutex<Option<TaskHandle<()>>>>,
}

impl RevocablePublisher for CoordMediaPane {
    fn instance_id(&self) -> &str {
        self.published.instance_id()
    }
    fn session_id(&self) -> &str {
        self.published.session_id()
    }
    fn revoke(&self) {
        self.bridge_cancel.cancel();
        self.adjacent
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .seal();
        self.published.revoke();
    }
    fn is_revoked(&self) -> bool {
        self.published.is_revoked()
    }
}

/// Lightweight, independently owned coordinator drain endpoint retained in
/// `CoordinatorRootRegistry` until `close_once` reaches a terminal `Closed` state.
///
/// Holds no strong reference back to `TroveUiCoordinatorHandle` (zero reference cycle)
/// and owns the exact immutable `CoordinatorCloseHook` returned at activation so:
/// 1. Repeated `close()` calls on an old handle can never touch a replacement root;
/// 2. Dropping `TroveUiCoordinatorHandle` without calling `.close()` still triggers
///    the shared `close_once` barrier and allows `TroveUiApp::close()` to join it.
pub(super) struct CoordinatorDrainEndpoint {
    inner: Arc<TroveUiCoordinator>,
    topology: Arc<CoordTopologyPublisher>,
    topo_cancel: CancellationToken,
    connection: PublishedSession<ConnectionSession>,
    workspace: PublishedSession<WorkspaceSession>,
    action_center: PublishedSession<ActionCenter>,
    thumbnails: PublishedSession<ThumbnailWindowSession>,
    view_panes: Arc<PaneInstanceRegistry<CoordViewPane>>,
    media_panes: Arc<PaneInstanceRegistry<CoordMediaPane>>,
    inspector_panes: Arc<PaneInstanceRegistry<PublishedSession<InspectorSession>>>,
    workspace_store: Arc<WorkspaceStore>,
    workspace_persist_errors: Arc<Mutex<Vec<String>>>,
    closing: Arc<AtomicBool>,
    close_hook: OnceLock<CoordinatorCloseHook<TroveUiCoordinatorHandle>>,
    close_once: OnceLock<rust_runtime::SharedTask<UiCloseReport>>,
    #[cfg(feature = "ui-smoke")]
    smoke_generation: Arc<futures::lock::Mutex<Option<u64>>>,
}

impl CoordinatorDrainEndpoint {
    fn attach_close_hook(&self, hook: CoordinatorCloseHook<TroveUiCoordinatorHandle>) {
        let _ = self.close_hook.set(hook);
    }

    fn start_or_get_close_task(&self) -> rust_runtime::SharedTask<UiCloseReport> {
        self.closing.store(true, Ordering::Release);
        let inner = Arc::clone(&self.inner);
        let topology = Arc::clone(&self.topology);
        let topo_cancel = self.topo_cancel.clone();
        let connection = self.connection.clone();
        let workspace = self.workspace.clone();
        let action_center = self.action_center.clone();
        let thumbnails = self.thumbnails.clone();
        let view_panes = Arc::clone(&self.view_panes);
        let media_panes = Arc::clone(&self.media_panes);
        let inspector_panes = Arc::clone(&self.inspector_panes);
        let workspace_store = Arc::clone(&self.workspace_store);
        let workspace_persist_errors = Arc::clone(&self.workspace_persist_errors);
        let close_hook = self.close_hook.get().cloned();
        #[cfg(feature = "ui-smoke")]
        let smoke_generation = Arc::clone(&self.smoke_generation);

        self.close_once
            .get_or_init(|| {
                // Transition THIS handle's immutable `instance_id` to `Closing` strictly inside
                // the once-only close initializer so repeated `close()` calls on a retired handle
                // can NEVER observe or corrupt a replacement root!
                if let Some(ref hook) = close_hook {
                    let _ = hook.register_closing();
                }
                rust_runtime::spawn(async move {
                    // Stop background media->workspace and topology bridge tasks FIRST so no new
                    // business intents are generated during drain.
                    topo_cancel.cancel();
                    for pane_id in inner.media_panes().keys() {
                        if let Some(pane) = media_panes.get(&pane_id) {
                            pane.bridge_cancel.cancel();
                            pane.adjacent
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .seal();
                        }
                    }

                    #[cfg(feature = "ui-smoke")]
                    let revoke_failed = {
                        let mut generation = smoke_generation.lock().await;
                        generation.take().is_some()
                            && inner.revoke_flight_recording().await.is_err()
                    };

                    let mut report = barrier_report_to_ui_close(inner.close().await);

                    #[cfg(feature = "ui-smoke")]
                    if revoke_failed {
                        report
                            .errors
                            .push("smoke recording revocation failed".into());
                    }
                    for err in inner.retained_close_errors() {
                        if !report.errors.contains(&err) {
                            report.errors.push(err);
                        }
                    }
                    for err in workspace_persist_errors
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .drain(..)
                    {
                        if !report.errors.contains(&err) {
                            report.errors.push(err);
                        }
                    }
                    if let Some(err) = workspace_store.last_error()
                        && !report.errors.contains(&err)
                    {
                        report.errors.push(err);
                    }

                    // Revoke all publishers & drain leftover media/adjacent handles AFTER CloseBarrier.
                    topology.revoke();
                    connection.revoke();
                    workspace.revoke();
                    action_center.revoke();
                    thumbnails.revoke();
                    let _ = view_panes.revoke_all();
                    let _ = inspector_panes.revoke_all();
                    let leftover_media = media_panes.revoke_all();

                    for (pane_id, entry) in leftover_media {
                        let bridge_task = entry
                            .bridge_task
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .take();
                        if let Some(task) = bridge_task {
                            let _ = task.wait().await;
                        }
                        let adjacent_task = entry
                            .adjacent_task
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .take();
                        if let Some(task) = adjacent_task
                            && let Ok(Err(err)) = task.wait().await
                        {
                            report
                                .errors
                                .push(format!("media pane `{pane_id}` adjacent prefetch: {err}"));
                        }
                        let skipped = inner
                            .media_panes()
                            .get(&pane_id)
                            .and_then(|e| e.snapshot())
                            .map(|p| match p.view.close_phase {
                                MediaStageClosePhase::Closed { report } => {
                                    report.skipped_rust_reader_close
                                }
                                _ => true,
                            })
                            .unwrap_or(true);
                        let held = entry
                            .active_media
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .take();
                        if let Some((_, media)) = held {
                            if skipped {
                                media.begin_close();
                            } else if let Err(err) = media.close().await {
                                report.errors.push(format!("media pane `{pane_id}`: {err}"));
                            }
                        }
                    }

                    // Transition THIS handle's immutable `instance_id` `Closing -> Closed` ONLY
                    // after CloseBarrier + cleanup finish (which also releases this drain endpoint
                    // from `CoordinatorRootRegistry`).
                    if let Some(hook) = close_hook {
                        let _ = hook.mark_closed();
                    }

                    report.clean = report.errors.is_empty();
                    report
                })
                .shared()
            })
            .clone()
    }

    fn trigger_close_non_blocking(&self) {
        self.closing.store(true, Ordering::Release);
        #[cfg(not(target_arch = "wasm32"))]
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let _ = self.start_or_get_close_task();
    }

    async fn close(&self) -> UiCloseReport {
        let task = self.start_or_get_close_task();
        match task.wait().await.business {
            Ok(report) => report,
            Err(err) => UiCloseReport {
                clean: false,
                errors: vec![err.to_string()],
            },
        }
    }
}

impl ClosableSession for CoordinatorDrainEndpoint {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

/// UniFFI handle over Rust's unified [`TroveUiCoordinator`] (Sinks 1–5, 8, 9a).
///
/// Hosts subscribe to ordered `UiSnapshotEnvelope` streams, mount/unmount only the
/// published active pane IDs, dispatch intents receiving pure `UiDispatchDecision`
/// responses, settle real host directives via 4-tuple `UiTaskRef`, and await one
/// unidirectional `close()` barrier.
#[derive(uniffi::Object)]
pub struct TroveUiCoordinatorHandle {
    inner: Arc<TroveUiCoordinator>,
    topology: Arc<CoordTopologyPublisher>,
    connection: PublishedSession<ConnectionSession>,
    workspace: PublishedSession<WorkspaceSession>,
    action_center: PublishedSession<ActionCenter>,
    thumbnails: PublishedSession<ThumbnailWindowSession>,
    view_panes: Arc<PaneInstanceRegistry<CoordViewPane>>,
    media_panes: Arc<PaneInstanceRegistry<CoordMediaPane>>,
    inspector_panes: Arc<PaneInstanceRegistry<PublishedSession<InspectorSession>>>,
    library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    app_coordinator: Arc<AppCoordinator>,
    closing: Arc<AtomicBool>,
    drain: Arc<CoordinatorDrainEndpoint>,
    #[cfg(feature = "ui-smoke")]
    pub(super) smoke_generation: Arc<futures::lock::Mutex<Option<u64>>>,
}

impl TroveUiCoordinatorHandle {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn start(
        node_id: String,
        workspace_id: String,
        library: Arc<TroveLibrary>,
        core_library: Arc<Library>,
        app_coordinator: Arc<AppCoordinator>,
        command_store: Arc<AppJournalCommandStore>,
        workspace_store: Arc<WorkspaceStore>,
        store_path: Option<String>,
        initial_workspace: WorkspaceSession,
    ) -> Result<Arc<Self>, UiFfiError> {
        // 1. Connection PublishedSession with live route/capability verification.
        let conn_lib = core_library.clone();
        let conn_node = node_id.clone();
        let conn_ws = workspace_id.clone();
        let conn_app = app_coordinator.clone();
        let mut conn_store = Store::new(ConnectionSession::new(
            node_id.clone(),
            workspace_id.clone(),
        ));
        let _ = conn_store.dispatch(rust_state::Input::Send(
            ConnectionIntent::UpdateCapabilities {
                capabilities: app_coordinator.capabilities(),
            },
        ));
        let connection = PublishedSession::start_raw(
            Some("connection".into()),
            conn_store,
            MonotonicClock::default(),
            |v| v.route_generation,
            |v, _| serde_json::to_string(v),
            rows::Layout::Plain,
            Delivery::Internal,
            None,
            |_| {},
            move |_id, work, _cancel| {
                let lib = conn_lib.clone();
                let bound_node = conn_node.clone();
                let bound_ws = conn_ws.clone();
                let coord = conn_app.clone();
                async move {
                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        return Ok(match work {
                            trove_ui::ConnectionWork::VerifyRoute {
                                route_generation, ..
                            }
                            | trove_ui::ConnectionWork::RunScopedRead {
                                route_generation, ..
                            } => ConnectionReply::RouteFailed {
                                route_generation,
                                phase: trove_ui::ConnectionPhase::Offline,
                                error,
                            },
                            trove_ui::ConnectionWork::ReconcileCommand { command_id, .. } => {
                                ConnectionReply::CommandReconciled {
                                    command_id,
                                    settled: false,
                                }
                            }
                        });
                    }
                    let base_caps = coord.capabilities();
                    let tracked = coord.tracked_sync_records();
                    Ok(execute_connection_work(
                        &lib,
                        &bound_node,
                        &bound_ws,
                        base_caps,
                        &tracked,
                        work,
                    )
                    .await)
                }
            },
        )?;

        // 2. Workspace PublishedSession with real Delivery::Host (ZERO fabricated directives!)
        //    and R4 MonotonicClock debounce + atomic file persistence for internal work only.
        let ws_clock = MonotonicClock::default();
        let drv_clock = ws_clock.clone();
        let drv_store_path = store_path;
        let drv_writer = workspace_store.clone();
        let workspace_persist_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let drv_persist_errors = workspace_persist_errors.clone();
        let workspace = PublishedSession::start_raw(
            Some("workspace".into()),
            Store::new(initial_workspace),
            ws_clock,
            |_| 0,
            serialize_workspace_projection,
            rows::Layout::Plain,
            Delivery::Host {
                generation: workspace_host_generation,
                reserve: WorkspaceSession::host_slots,
                reply_slots: |_, _| 0,
                private_slots: |_| 0,
            },
            None,
            |_| {},
            move |_id, work, cancel| {
                let clock = drv_clock.clone();
                let path = drv_store_path.clone();
                let writer = drv_writer.clone();
                let persist_errors = drv_persist_errors.clone();
                let revision =
                    matches!(work, WorkspaceWork::PersistWorkspace { .. }).then(|| writer.issue());
                async move {
                    match work {
                        WorkspaceWork::DebounceTimer { slot, deadline } => {
                            if drive_debounce(&clock, deadline.into_debounce_deadline(), cancel)
                                .await
                            {
                                Ok(WorkspaceReply::DebounceTimerFired { slot })
                            } else {
                                Err(ActorError::Cancelled)
                            }
                        }
                        WorkspaceWork::PersistWorkspace { snapshot } => {
                            if let (Some(path), Some(revision)) = (path, revision)
                                && let Some(message) =
                                    writer.persist(revision, &path, &snapshot).await
                            {
                                persist_errors
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .push(message.clone());
                                return Ok(WorkspaceReply::PersistFailed { error: message });
                            }
                            Ok(WorkspaceReply::Persisted)
                        }
                        // All host & drain directives are routed to `Delivery::Host` and NEVER fabricated.
                        WorkspaceWork::CloneViewSession { .. }
                        | WorkspaceWork::OpenMediaInPane { .. }
                        | WorkspaceWork::PauseMediaPane { .. }
                        | WorkspaceWork::ResumeMediaPane { .. }
                        | WorkspaceWork::MuteAudioPane { .. }
                        | WorkspaceWork::ApplyAudioState { .. }
                        | WorkspaceWork::StopAudioTrack { .. }
                        | WorkspaceWork::DrainTabResources { .. }
                        | WorkspaceWork::DrainAllSessions { .. } => {
                            Err(ActorError::ExecutorStopped)
                        }
                    }
                }
            },
        )?;

        // 3. ActionCenter PublishedSession with fail-closed journal restore and pre-dispatch checkpoints.
        let persisted = command_store.load_unresolved().await?;
        let mut ac_store = Store::new(ActionCenter::from_persisted(persisted));
        if app_coordinator.read_only_ceiling() {
            let _ = ac_store.dispatch(rust_state::Input::Send(ActionIntent::SetReadOnlyCeiling {
                read_only: true,
            }));
        }
        let act_lib = core_library.clone();
        let act_store = command_store;
        let act_app = app_coordinator.clone();
        let owner = Arc::new(OnceLock::<std::sync::Weak<Engine<ActionCenter>>>::new());
        let driver_owner = owner.clone();
        let action_center = PublishedSession::start_raw(
            Some("action_center".into()),
            ac_store,
            MonotonicClock::default(),
            |_| 0,
            |v, _| serde_json::to_string(v),
            rows::Layout::Plain,
            Delivery::Internal,
            None,
            |_| {},
            move |_id, work, _cancel| {
                let lib = act_lib.clone();
                let store = act_store.clone();
                let coord = act_app.clone();
                let owner = driver_owner.clone();
                async move {
                    Ok(execute_action_work_with_journal_checkpoint(
                        &lib,
                        &store,
                        &coord,
                        work,
                        || Some(owner.get()?.upgrade()?.snapshot()?.view),
                    )
                    .await)
                }
            },
        )?;
        owner.get_or_init(|| Arc::downgrade(action_center.engine()));

        // 4. ThumbnailWindowSession PublishedSession WITHOUT `.classify_host_work(...)` so the
        //    non-sensitive engine is replayable (`M2CausalClosed`, `unrecorded == []`) while
        //    `complete_thumbnail_work_json` preserves strict two-phase acknowledgement for
        //    `ReleaseLease` / `EvictCacheEntry`!
        let thumbnails = PublishedSession::start_raw(
            Some("thumbnails".into()),
            Store::new(ThumbnailWindowSession::new(
                "coordinator",
                ResourceBudget::default(),
            )),
            MonotonicClock::default(),
            |v| v.generation,
            serialize_thumbnail_window_snapshot,
            rows::Layout::Plain,
            Delivery::Host {
                generation: |work| {
                    Some(match work {
                        ThumbnailWork::DecodeThumbnail { generation, .. } => *generation,
                        ThumbnailWork::ReleaseLease { .. }
                        | ThumbnailWork::EvictCacheEntry { .. } => 1,
                    })
                },
                reserve: ThumbnailWindowSession::handoff_slots,
                reply_slots: ThumbnailWindowSession::reply_slots,
                private_slots: |_| 0,
            },
            None,
            |_| {},
            |_, _, _| async { Err(ActorError::ExecutorStopped) },
        )?;

        let inner = TroveUiCoordinator::start(
            Arc::clone(connection.engine()),
            Arc::clone(workspace.engine()),
            Arc::clone(action_center.engine()),
            Arc::clone(thumbnails.engine()),
        )?;
        inner.set_app_read_only_ceiling(app_coordinator.read_only_ceiling());
        inner.set_core_instance_label("connection", connection.instance_id().to_owned());
        inner.set_core_instance_label("workspace", workspace.instance_id().to_owned());
        inner.set_core_instance_label("action_center", action_center.instance_id().to_owned());
        inner.set_core_instance_label("thumbnails", thumbnails.instance_id().to_owned());

        let topology = CoordTopologyPublisher::new(&inner)?;
        let topo_cancel = CancellationToken::new();
        {
            let mut ws_obs = workspace
                .observe_initial_and_stream()?
                .stream
                .into_box_stream();
            let mut conn_obs = connection
                .observe_initial_and_stream()?
                .stream
                .into_box_stream();
            let topo_pub = Arc::clone(&topology);
            let inner_for_topo = Arc::clone(&inner);
            let stop = topo_cancel.clone();
            let task = rust_runtime::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        ev = ws_obs.next() => {
                            if ev.is_none() { break; }
                            topo_pub.refresh(&inner_for_topo);
                        }
                        ev = conn_obs.next() => {
                            if ev.is_none() { break; }
                            topo_pub.refresh(&inner_for_topo);
                        }
                    }
                }
            });
            drop(task);
        }

        let view_panes = Arc::new(PaneInstanceRegistry::new());
        let media_panes = Arc::new(PaneInstanceRegistry::new());
        let inspector_panes = Arc::new(PaneInstanceRegistry::new());
        let closing = Arc::new(AtomicBool::new(false));
        #[cfg(feature = "ui-smoke")]
        let smoke_generation: Arc<futures::lock::Mutex<Option<u64>>> = Arc::default();

        let drain = Arc::new(CoordinatorDrainEndpoint {
            inner: Arc::clone(&inner),
            topology: Arc::clone(&topology),
            topo_cancel,
            connection: connection.clone(),
            workspace: workspace.clone(),
            action_center: action_center.clone(),
            thumbnails: thumbnails.clone(),
            view_panes: Arc::clone(&view_panes),
            media_panes: Arc::clone(&media_panes),
            inspector_panes: Arc::clone(&inspector_panes),
            workspace_store,
            workspace_persist_errors,
            closing: Arc::clone(&closing),
            close_hook: OnceLock::new(),
            close_once: OnceLock::new(),
            #[cfg(feature = "ui-smoke")]
            smoke_generation: Arc::clone(&smoke_generation),
        });

        Ok(Arc::new(Self {
            inner,
            topology,
            connection,
            workspace,
            action_center,
            thumbnails,
            view_panes,
            media_panes,
            inspector_panes,
            library,
            core_library,
            app_coordinator,
            closing,
            drain,
            #[cfg(feature = "ui-smoke")]
            smoke_generation,
        }))
    }

    pub(super) fn attach_close_hook(&self, hook: CoordinatorCloseHook<TroveUiCoordinatorHandle>) {
        self.drain.attach_close_hook(hook);
    }

    pub(super) fn drain_endpoint(&self) -> Arc<dyn ClosableSession> {
        Arc::clone(&self.drain) as Arc<dyn ClosableSession>
    }

    #[cfg(feature = "ui-smoke")]
    pub(super) fn smoke_context(&self) -> (&Arc<TroveUiCoordinator>, &AppCoordinator, bool) {
        (
            &self.inner,
            &self.app_coordinator,
            self.closing.load(Ordering::Acquire) || self.drain.close_once.get().is_some(),
        )
    }

    pub(super) async fn sync_live_permissions(&self) {
        let read_only = self.app_coordinator.read_only_ceiling();
        let can_write_views = self.app_coordinator.can_write_views() && !read_only;
        let capabilities = self.app_coordinator.capabilities();

        self.inner.set_app_read_only_ceiling(read_only);
        let _ = self
            .inner
            .action_center()
            .dispatch(ActionIntent::SetReadOnlyCeiling { read_only })
            .await;
        let _ = self
            .inner
            .connection()
            .dispatch(ConnectionIntent::UpdateCapabilities { capabilities })
            .await;
        for (_, view_engine) in self.inner.view_panes().entries() {
            let _ = view_engine
                .dispatch(ViewIntent::SetReadOnlyCeiling { read_only })
                .await;
            let _ = view_engine
                .dispatch(ViewIntent::SetWriteAuthorization { can_write_views })
                .await;
        }
    }

    pub(super) async fn dispatch_connection_intent(&self, intent: ConnectionIntent) {
        let _ = self.inner.connection().dispatch(intent).await;
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn notify_view_rerandomized(
        &self,
        source_session_id: &str,
        original_view_id: &str,
        source_alias: Option<BuiltinViewAlias>,
        effective_view_id: &str,
        updated_spec: &ViewSpec,
        rerandomized_scope: Vec<String>,
        new_version: ItemVersion,
    ) {
        for (_, pane) in self.view_panes.entries() {
            let Ok(snap) = pane.published.current_view() else {
                continue;
            };
            if snap.session_id == source_session_id {
                continue;
            }
            let same_view = snap.view_id == effective_view_id
                || snap.view_id == original_view_id
                || (source_alias.is_some() && pane.canonical_alias == source_alias);
            if same_view {
                *pane
                    .effective_spec
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = updated_spec.clone();
                let _ = pane
                    .published
                    .dispatch_decision(ViewIntent::DefinitionVersionedRefreshed {
                        view_id: effective_view_id.to_owned(),
                        spec: Box::new(updated_spec.clone()),
                        rerandomized_scope: Some(rerandomized_scope.clone()),
                        definition_version: Some(new_version.clone()),
                    })
                    .await;
            }
        }
    }

    fn default_fallback_view_spec() -> ViewSpec {
        app_builtin_views_with_refs(
            &AppBuiltinMountRefs::default(),
            CANONICAL_BUILTIN_SIMILAR_SEED.into(),
        )
        .into_iter()
        .find(|preset| preset.id == "recent_imports")
        .or_else(|| {
            app_builtin_views_with_refs(
                &AppBuiltinMountRefs::default(),
                CANONICAL_BUILTIN_SIMILAR_SEED.into(),
            )
            .into_iter()
            .next()
        })
        .expect("builtin view presets must be non-empty")
        .spec
    }

    fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    fn view_pane(&self, pane_id: &str) -> Result<CoordViewPane, UiFfiError> {
        self.view_panes
            .get(pane_id)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("view pane `{pane_id}` is not active"),
            })
    }

    fn media_pane(&self, pane_id: &str) -> Result<CoordMediaPane, UiFfiError> {
        self.media_panes
            .get(pane_id)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("media pane `{pane_id}` is not active"),
            })
    }

    fn inspector_pane(
        &self,
        pane_id: &str,
    ) -> Result<PublishedSession<InspectorSession>, UiFfiError> {
        self.inspector_panes
            .get(pane_id)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("inspector pane `{pane_id}` is not active"),
            })
    }

    async fn reconcile_work_for<S>(session: &PublishedSession<S>) -> Result<UiWorkState, UiFfiError>
    where
        S: rust_state::RuntimeFeature,
    {
        if session.is_revoked() {
            return Err(UiFfiError::Closed);
        }
        session
            .engine()
            .request(Command::Inspect, |_, _| ())
            .await?;
        let snapshot = session.snapshot()?;
        let unacknowledged = session
            .engine()
            .unacknowledged()
            .into_iter()
            .map(|task| UiTaskRef::new(session.instance_id(), session.session_id(), task))
            .collect();
        Ok(UiWorkState {
            snapshot,
            unacknowledged,
        })
    }

    async fn reconcile_with<Fut>(
        &self,
        resolve: impl Fn(String) -> Fut,
    ) -> Result<String, UiFfiError>
    where
        Fut: Future<Output = Result<trove_ui::driver::ResolvedViewReference, UiFfiError>>,
    {
        if self.is_closing() {
            return Err(UiFfiError::Closed);
        }
        let ws = self
            .inner
            .workspace()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        let mut view_refs = BTreeMap::new();
        for tab in ws.tabs.values() {
            tab.root.for_each_pane(&mut |pane| {
                if let PaneKind::View(view) = &pane.kind
                    && !matches!(
                        view.context.view_reference(),
                        Ok(ViewReference::Batch { .. })
                    )
                {
                    view_refs.insert(pane.pane_id.clone(), view.context.view_id.clone());
                }
            });
        }
        let mut resolved_specs = BTreeMap::new();
        for (pane_id, view_id) in &view_refs {
            if self.inner.view_panes().contains(pane_id) {
                continue;
            }
            let result = match resolve(view_id.clone()).await {
                Ok(resolved) => Ok((resolved.view_id, resolved.spec, resolved.definition_version)),
                Err(UiFfiError::NotFound { .. } | UiFfiError::InvalidInput { .. }) => {
                    Ok((view_id.clone(), Self::default_fallback_view_spec(), None))
                }
                Err(UiFfiError::Conflict { message }) => Err(UiError::conflict(message)),
                Err(UiFfiError::VersionChanged { message }) => {
                    Err(UiError::version_changed(message))
                }
                Err(error) => return Err(error),
            };
            resolved_specs.insert(pane_id, (view_id, result));
        }
        let summary = self
            .inner
            .reconcile_panes_when_ready(
                |pane_id, context| {
                    view_refs.contains_key(pane_id)
                        || matches!(context.view_reference(), Ok(ViewReference::Batch { .. }))
                },
                |pane_id, session_id, context| {
                    if let Ok(ViewReference::Batch { run_command_id }) = context.view_reference() {
                        let initial = ViewSession::pending_batch(session_id, &run_command_id);
                        return self.spawn_view_engine(
                            pane_id,
                            initial,
                            Self::default_fallback_view_spec(),
                            None,
                        );
                    }
                    let (_, result) = resolved_specs
                        .remove(pane_id)
                        .filter(|(requested, _)| *requested == &context.view_id)
                        .ok_or_else(|| UiError::conflict("view changed during resolution"))?;
                    let (view_id, spec, version) = result?;
                    let canonical_alias = BuiltinViewAlias::from_alias(&context.view_id);
                    self.spawn_view_engine(
                        pane_id,
                        ViewSession::new(session_id, view_id, spec.clone())
                            .with_definition_version(version),
                        spec,
                        canonical_alias,
                    )
                },
                |pane_id| self.spawn_media_engine(pane_id),
                |pane_id| self.spawn_inspector_engine(pane_id),
            )
            .await?;

        // Revoke and clean up publishers/resources for retired panes.
        for pane_id in &summary.retired_view_panes {
            let _ = self.view_panes.revoke_and_remove(pane_id);
            self.inner.clear_pane_instance_label(pane_id);
        }
        for pane_id in &summary.retired_inspector_panes {
            let _ = self.inspector_panes.revoke_and_remove(pane_id);
            self.inner.clear_pane_instance_label(pane_id);
        }
        for pane_id in &summary.retired_media_panes {
            self.inner.clear_pane_instance_label(pane_id);
            if let Some(entry) = self.media_panes.revoke_and_remove(pane_id) {
                let bridge_task = entry
                    .bridge_task
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                if let Some(task) = bridge_task {
                    let _ = task.wait().await;
                }
                let adjacent_task = entry
                    .adjacent_task
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                if let Some(task) = adjacent_task {
                    let _ = task.wait().await;
                }
                if let Some((_, media)) = entry
                    .active_media
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                {
                    media.begin_close();
                }
            }
        }
        self.topology.refresh(&self.inner);

        serde_json::to_string(&summary).map_err(UiFfiError::serialization)
    }

    fn spawn_view_engine(
        &self,
        pane_id: &str,
        initial: ViewSession,
        spec: ViewSpec,
        canonical_alias: Option<BuiltinViewAlias>,
    ) -> Result<Arc<Engine<ViewSession>>, trove_ui::UiError> {
        let clock = MonotonicClock::default();
        let drv_clock = clock.clone();
        let lib = self.core_library.clone();
        let app_coord = self.app_coordinator.clone();
        let read_only = self.app_coordinator.read_only_ceiling();
        let initial = initial
            .with_read_only_ceiling(read_only)
            .with_write_views(self.app_coordinator.can_write_views() && !read_only);
        let initial_view = rust_state::Feature::view(&initial);
        let src_session_id = initial_view.session_id;
        let src_view_id = initial_view.view_id;
        let effective_spec = Arc::new(Mutex::new(spec));
        let spec_slot = Arc::clone(&effective_spec);
        let published = PublishedSession::start_typed(
            Some(pane_id.to_owned()),
            Store::new(initial),
            clock,
            |v| v.generation,
            |meta, view, _, instance_id, session_id, old| {
                rows::Frame::from_typed_view_with_instance(meta, view, instance_id, session_id, old)
            },
            Delivery::Internal,
            move |_id, work, cancel| {
                let lib = lib.clone();
                let clock = drv_clock.clone();
                let coord = app_coord.clone();
                let spec_slot = Arc::clone(&spec_slot);
                let src_session_id = src_session_id.clone();
                let src_view_id = src_view_id.clone();
                async move {
                    if let ViewWork::SearchDebounceTimer {
                        generation,
                        deadline,
                        ..
                    } = work
                    {
                        return if drive_debounce(&clock, deadline.into_debounce_deadline(), cancel)
                            .await
                        {
                            Ok(ViewReply::SearchDebounceFired { generation })
                        } else {
                            Err(ActorError::Cancelled)
                        };
                    }
                    if let ViewWork::ReRandomizeView {
                        generation,
                        ref command_id,
                        ..
                    } = work
                        && (coord.read_only_ceiling() || !coord.can_write_views())
                    {
                        return Ok(ViewReply::ReRandomizeFailed {
                            generation,
                            command_id: command_id.clone(),
                            error: UiError::permission_denied(
                                "re-randomize rejected: app read-only ceiling or view write restriction active",
                            ),
                        });
                    }
                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        return Ok(match work {
                            ViewWork::QueryPage {
                                generation,
                                direction,
                                ..
                            }
                            | ViewWork::ExecuteSearch {
                                generation,
                                direction,
                                ..
                            } => ViewReply::Failed {
                                generation,
                                direction: Some(direction),
                                error,
                            },
                            ViewWork::ReRandomizeView {
                                generation,
                                command_id,
                                ..
                            } => ViewReply::ReRandomizeFailed {
                                generation,
                                command_id,
                                error,
                            },
                            ViewWork::LoadColumnPage {
                                column_index,
                                column_generation,
                                ..
                            } => ViewReply::ColumnFailed {
                                column_index,
                                column_generation,
                                error,
                            },
                            ViewWork::ResolveOpenMedia {
                                generation, row_id, ..
                            } => ViewReply::MediaResolveFailed {
                                generation,
                                row_id,
                                error,
                            },
                            ViewWork::PrefetchWindow { generation, .. }
                            | ViewWork::PreviewDefinition { generation, .. } => ViewReply::Failed {
                                generation,
                                direction: None,
                                error,
                            },
                            ViewWork::SearchDebounceTimer { .. } => unreachable!(),
                        });
                    }
                    let reply = execute_view_work(&lib, work).await;
                    if let ViewReply::ReRandomized {
                        command_id,
                        persisted_view_id,
                        updated_spec,
                        rerandomized_scope,
                        new_version,
                        ..
                    } = &reply
                    {
                        *spec_slot.lock().unwrap_or_else(|e| e.into_inner()) =
                            (**updated_spec).clone();
                        coord
                            .on_view_rerandomized(
                                &src_session_id,
                                &src_view_id,
                                canonical_alias,
                                persisted_view_id.as_deref(),
                                updated_spec,
                                rerandomized_scope.clone(),
                                command_id.clone(),
                                new_version.clone(),
                            )
                            .await;
                    }
                    Ok(reply)
                }
            },
        )
        .map_err(|err| UiError::new(UiErrorCode::Internal, format!("spawn view engine: {err}")))?;

        let engine = Arc::clone(published.engine());
        let instance_id = published.instance_id().to_owned();
        let pane = CoordViewPane {
            published,
            effective_spec,
            viewport_anchor: Arc::new(Mutex::new(None)),
            canonical_alias,
        };
        let _ = self
            .view_panes
            .install(pane_id.to_owned(), pane)
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        self.inner
            .set_pane_instance_label(pane_id.to_owned(), instance_id);
        Ok(engine)
    }

    fn spawn_media_engine(
        &self,
        pane_id: &str,
    ) -> Result<Arc<Engine<MediaStageSession>>, trove_ui::UiError> {
        let active_media: ActiveStageMedia = Arc::new(Mutex::new(None));
        let pending_playback: Arc<Mutex<Option<(u64, bool)>>> = Arc::new(Mutex::new(None));
        let (adjacent, adjacent_task) = adjacent::start(self.library.clone());

        let obs_adjacent = Arc::clone(&adjacent);
        let notify_media = Arc::clone(&active_media);
        let notify_pending_playback = Arc::clone(&pending_playback);
        let drv_library = self.library.clone();
        let drv_media = Arc::clone(&active_media);
        let drv_pending_playback = Arc::clone(&pending_playback);

        let published = PublishedSession::start_raw(
            Some(pane_id.to_owned()),
            Store::new(MediaStageSession::new(pane_id.to_owned())),
            MonotonicClock::default(),
            |v| v.media_generation,
            move |view, directives| {
                obs_adjacent
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .observe(view);
                serialize_media_stage_snapshot(view, directives)
            },
            rows::Layout::Plain,
            Delivery::Host {
                generation: media_host_generation,
                reserve: |_, _| 3,
                reply_slots: |_, reply| {
                    usize::from(matches!(
                        reply,
                        MediaStageReply::AudioStopped { .. }
                            | MediaStageReply::SurfacesReleased { .. }
                    ))
                },
                private_slots: |work| {
                    usize::from(matches!(work, MediaStageWork::DrainReads { .. }))
                },
            },
            None,
            move |work| {
                if let MediaStageWork::SetPlayback {
                    media_generation,
                    playing,
                    ..
                } = work
                {
                    let held = {
                        let slot = notify_media.lock().unwrap_or_else(|e| e.into_inner());
                        match slot.as_ref() {
                            Some((generation, media)) if *generation == *media_generation => {
                                *notify_pending_playback
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner()) = None;
                                Some(media.clone())
                            }
                            _ => {
                                *notify_pending_playback
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner()) =
                                    Some((*media_generation, *playing));
                                None
                            }
                        }
                    };
                    if let Some(media) = held {
                        let command = if *playing {
                            MediaCommand::Play
                        } else {
                            MediaCommand::Pause
                        };
                        let _ = media.media().command(command);
                    }
                }
            },
            move |_id, work, cancel| {
                let library = drv_library.clone();
                let active_media = drv_media.clone();
                let pending_playback = drv_pending_playback.clone();
                async move {
                    match work {
                        MediaStageWork::OpenMedia {
                            media_generation,
                            target,
                            auto_play,
                            ..
                        } => {
                            let previous = {
                                let mut slot =
                                    active_media.lock().unwrap_or_else(|err| err.into_inner());
                                match slot.as_ref() {
                                    Some((held_gen, _)) if *held_gen < media_generation => {
                                        slot.take()
                                    }
                                    _ => None,
                                }
                            };
                            if let Some((_, prev_media)) = previous {
                                let _ = prev_media.close().await;
                            }
                            if cancel.is_cancelled() {
                                return Err(ActorError::Closed);
                            }
                            let open_target = adjacent::open_target(&target);
                            match library.open_media_target(open_target).await {
                                Ok(media) => {
                                    if cancel.is_cancelled() {
                                        let _ = media.close().await;
                                        return Err(ActorError::Closed);
                                    }
                                    if auto_play {
                                        let _ = media.media().command(MediaCommand::Play);
                                    }
                                    let (replaced, apply_playback) = {
                                        let mut slot = active_media
                                            .lock()
                                            .unwrap_or_else(|err| err.into_inner());
                                        let deferred = {
                                            let mut pending = pending_playback
                                                .lock()
                                                .unwrap_or_else(|err| err.into_inner());
                                            match *pending {
                                                Some((gen_id, playing))
                                                    if gen_id == media_generation =>
                                                {
                                                    *pending = None;
                                                    Some(playing)
                                                }
                                                Some((gen_id, _)) if gen_id < media_generation => {
                                                    *pending = None;
                                                    None
                                                }
                                                _ => None,
                                            }
                                        };
                                        match slot.as_ref() {
                                            Some((held_gen, _)) if *held_gen > media_generation => {
                                                (Some(media), None)
                                            }
                                            _ => {
                                                let current = media.clone();
                                                let old = slot
                                                    .replace((media_generation, media))
                                                    .map(|(_, old)| old);
                                                (old, deferred.map(|p| (current, p)))
                                            }
                                        }
                                    };
                                    if let Some((current, playing)) = apply_playback {
                                        let command = if playing {
                                            MediaCommand::Play
                                        } else {
                                            MediaCommand::Pause
                                        };
                                        let _ = current.media().command(command);
                                    }
                                    if let Some(old) = replaced {
                                        let _ = old.close().await;
                                    }
                                    Ok(MediaStageReply::MediaOpened {
                                        media_generation,
                                        duration_ms: None,
                                    })
                                }
                                Err(err) => Ok(MediaStageReply::MediaOpenFailed {
                                    media_generation,
                                    error: map_library_error_to_stage_error(err),
                                }),
                            }
                        }
                        MediaStageWork::SeekMedia {
                            media_generation,
                            target_ms,
                            ..
                        } => {
                            let held = {
                                let slot =
                                    active_media.lock().unwrap_or_else(|err| err.into_inner());
                                slot.as_ref()
                                    .filter(|(held_gen, _)| *held_gen == media_generation)
                                    .map(|(_, m)| m.clone())
                            };
                            let Some(media) = held else {
                                return Ok(MediaStageReply::SeekFailed {
                                    media_generation,
                                    error: MediaStageError {
                                        kind: MediaStageErrorKind::Unavailable,
                                        message: "no active media session for generation".into(),
                                        error_id: None,
                                        can_retry_in_place: true,
                                    },
                                });
                            };
                            let position_us = target_ms.saturating_mul(1_000);
                            match media.media().command(MediaCommand::Seek { position_us }) {
                                Ok(_) => Ok(MediaStageReply::SeekCompleted {
                                    media_generation,
                                    position_ms: target_ms,
                                }),
                                Err(err) => Ok(MediaStageReply::SeekFailed {
                                    media_generation,
                                    error: map_media_error_to_stage_error(err),
                                }),
                            }
                        }
                        MediaStageWork::DrainReads { .. } => {
                            let held = {
                                active_media
                                    .lock()
                                    .unwrap_or_else(|err| err.into_inner())
                                    .as_ref()
                                    .map(|(_, m)| m.clone())
                            };
                            let error = match held {
                                Some(media) => {
                                    media.begin_close();
                                    let session = media.media();
                                    if session.snapshot().budget.in_flight == 0 {
                                        None
                                    } else {
                                        let mut states = session.states();
                                        let drain = async {
                                            while let Some(item) = states.next().await {
                                                match item {
                                                    Ok(state) if state.budget.in_flight == 0 => {
                                                        return Ok(());
                                                    }
                                                    Ok(_) => {}
                                                    Err(err) => return Err(err.to_string()),
                                                }
                                            }
                                            if session.snapshot().budget.in_flight == 0 {
                                                Ok(())
                                            } else {
                                                Err("media state stream ended with reads in flight"
                                                    .into())
                                            }
                                        };
                                        match weft_core::timeout(MEDIA_READ_DRAIN_TIMEOUT, drain)
                                            .await
                                        {
                                            Ok(Ok(())) => None,
                                            Ok(Err(msg)) => {
                                                Some(UiError::new(UiErrorCode::Internal, msg))
                                            }
                                            Err(_) => Some(UiError::new(
                                                UiErrorCode::DeadlineExceeded,
                                                "timed out draining in-flight media reads",
                                            )),
                                        }
                                    }
                                }
                                None => None,
                            };
                            Ok(MediaStageReply::ReadsDrained { error })
                        }
                        MediaStageWork::CloseRustReader { .. } => {
                            let held = active_media
                                .lock()
                                .unwrap_or_else(|err| err.into_inner())
                                .take();
                            let error = match held {
                                Some((_, media)) => match media.close().await {
                                    Ok(()) => None,
                                    Err(err) => {
                                        Some(UiError::new(UiErrorCode::Internal, err.to_string()))
                                    }
                                },
                                None => None,
                            };
                            Ok(MediaStageReply::RustReaderClosed { error })
                        }
                        // Platform-owned directives are NEVER fabricated.
                        MediaStageWork::SetPlayback { .. }
                        | MediaStageWork::ApplyAudio { .. }
                        | MediaStageWork::RetireNativeMedia { .. }
                        | MediaStageWork::StopAudio { .. }
                        | MediaStageWork::ReleaseSurfaces { .. }
                        | MediaStageWork::AwaitBackendClose { .. } => {
                            Err(ActorError::ExecutorStopped)
                        }
                    }
                }
            },
        )
        .map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("spawn media stage engine: {err}"),
            )
        })?;

        // Background Rust bridge for full parity with standalone `TroveUiMediaStage`:
        // 1) Automatic `SequenceBoundaryRequested` continuation via `fulfill_media_stage_boundary_request`
        // 2) Automatic `WorkspaceIntent::UpdateMediaStageState` forwarding when live binding/state changes
        let sequence_page_limit = Arc::new(AtomicU32::new(VIEW_PAGE_SIZE));
        let bridge_cancel = CancellationToken::new();
        let bridge_stop = bridge_cancel.clone();
        let bridge_session = published.clone();
        let bridge_ws = self.workspace.clone();
        let bridge_core = self.core_library.clone();
        let bridge_views = Arc::clone(&self.view_panes);
        let bridge_coord = self.app_coordinator.clone();
        let bridge_limit = Arc::clone(&sequence_page_limit);
        let bridge_pane_id = pane_id.to_owned();
        let bridge_closing = Arc::clone(&self.closing);
        let mut view_rx = published.subscribe_views();
        let bridge_task = rust_runtime::spawn(async move {
            let mut last_synced: Option<SyncedStageSignature> = None;
            // Keep the lookup in this bridge so changing generations or closing drops it.
            let mut requested_neighbors = None;
            let mut neighbors: BoxFuture<'_, MediaStageIntent> = Box::pin(std::future::pending());
            loop {
                tokio::select! {
                    biased;
                    _ = bridge_stop.cancelled() => break,
                    intent = &mut neighbors => {
                        neighbors = Box::pin(std::future::pending());
                        if bridge_closing.load(Ordering::Acquire) {
                            break;
                        }
                        let _ = bridge_session.dispatch_decision(intent).await;
                        continue;
                    }
                    changed = view_rx.changed() => {
                        if changed.is_err() || view_rx.borrow_and_update().is_none() {
                            break;
                        }
                    }
                }
                if bridge_closing.load(Ordering::Acquire) {
                    break;
                }
                let Ok(view) = bridge_session.current_view() else {
                    break;
                };
                if requested_neighbors.is_some()
                    && (!view.needs_sequence
                        || requested_neighbors != Some(view.media_generation)
                        || view.close_phase != MediaStageClosePhase::Idle)
                {
                    neighbors = Box::pin(std::future::pending());
                    requested_neighbors = None;
                }
                if view.close_phase != MediaStageClosePhase::Idle {
                    continue;
                }
                if let Some(target) = view.current_target.as_ref()
                    && let Ok(ws_snap) = bridge_ws.current_view()
                    && !ws_snap.closed
                {
                    let tab_and_pane = ws_snap.tabs.iter().find_map(|(tab_id, tab)| {
                        tab.root
                            .find_pane(&bridge_pane_id)
                            .and_then(|p| p.as_media())
                            .map(|m| (tab_id.clone(), m.clone()))
                    });
                    if let Some((tab_id, current_ws_media)) = tab_and_pane {
                        let kind_changed_to_audible = last_synced.as_ref().is_some_and(|prev| {
                            !prev.binding.media_kind.supports_audio()
                                && target.media_kind.supports_audio()
                        });
                        if let Some(intent) =
                            view.to_workspace_stage_update(tab_id, kind_changed_to_audible)
                            && let WorkspaceIntent::UpdateMediaStageState {
                                ref tab_id,
                                media_generation,
                                binding: Some(ref binding),
                                position_ms,
                                is_playing,
                                position_is_explicit,
                                restore_pending,
                                ..
                            } = intent
                        {
                            let next_sig = SyncedStageSignature {
                                tab_id: tab_id.clone(),
                                media_generation,
                                binding: binding.clone(),
                                is_playing,
                                position_ms,
                                restore_pending,
                                position_is_explicit,
                            };
                            if current_ws_media
                                .accepts_stage_update(media_generation, Some(binding))
                                && (next_sig
                                    .already_synced(&current_ws_media, last_synced.as_ref())
                                    || bridge_ws.dispatch_decision(intent).await.is_ok())
                            {
                                last_synced = Some(next_sig);
                            }
                        }
                    }
                }
                if view.needs_sequence
                    && view.active_media_generation == Some(view.media_generation)
                    && requested_neighbors != Some(view.media_generation)
                    && let Some(target) = view.current_target.as_ref()
                {
                    let media_generation = view.media_generation;
                    requested_neighbors = Some(media_generation);
                    let limit = bridge_limit.load(Ordering::Acquire).clamp(1, 128);
                    let lookup = playback_neighbors(
                        &bridge_coord,
                        &bridge_core,
                        &bridge_views,
                        target.clone(),
                        media_generation,
                        limit,
                    );
                    neighbors = Box::pin(async move {
                        lookup
                            .await
                            .unwrap_or(MediaStageIntent::SequenceUnavailable { media_generation })
                    });
                }
                if let Some(
                    fact @ MediaStageFact::SequenceBoundaryRequested {
                        request_id,
                        direction,
                        ..
                    },
                ) = view.boundary_request
                {
                    if let Err(error) = bridge_coord.verify_library_pairing_ui().await {
                        let _ = bridge_session
                            .dispatch_decision(MediaStageIntent::SequenceBoundaryFailed {
                                request_id,
                                direction,
                                error,
                            })
                            .await;
                        continue;
                    }
                    let (session_id, generation) = view
                        .current_target
                        .map(|t| (t.session_id, t.query_generation))
                        .unwrap_or_else(|| (bridge_pane_id.clone(), 1));
                    let limit = bridge_limit.load(Ordering::Acquire).clamp(1, 128);
                    let fulfilled = tokio::select! {
                        biased;
                        _ = bridge_stop.cancelled() => break,
                        intent = fulfill_media_stage_boundary_request(&bridge_core, &session_id, generation, &fact, limit) => intent,
                    };
                    let result =
                        fulfilled.unwrap_or_else(|| MediaStageIntent::SequenceBoundaryFailed {
                            request_id,
                            direction,
                            error: UiError::new(
                                UiErrorCode::Internal,
                                "cannot fulfill media boundary request",
                            ),
                        });
                    let _ = bridge_session.dispatch_decision(result).await;
                }
            }
        });

        let engine = Arc::clone(published.engine());
        let instance_id = published.instance_id().to_owned();
        let pane = CoordMediaPane {
            published,
            active_media,
            adjacent,
            adjacent_task: Arc::new(Mutex::new(Some(adjacent_task))),
            sequence_page_limit,
            bridge_cancel,
            bridge_task: Arc::new(Mutex::new(Some(bridge_task))),
        };
        let _ = self
            .media_panes
            .install(pane_id.to_owned(), pane)
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        self.inner
            .set_pane_instance_label(pane_id.to_owned(), instance_id);
        Ok(engine)
    }

    fn spawn_inspector_engine(
        &self,
        pane_id: &str,
    ) -> Result<Arc<Engine<InspectorSession>>, trove_ui::UiError> {
        let lib = self.core_library.clone();
        let app_coord = self.app_coordinator.clone();
        let published = PublishedSession::start_raw(
            Some(pane_id.to_owned()),
            Store::new(InspectorSession::new()),
            MonotonicClock::default(),
            |v| v.generation,
            |v, _| serde_json::to_string(v),
            rows::Layout::Plain,
            Delivery::Internal,
            None,
            |_| {},
            move |_id, work, _cancel| {
                let lib = lib.clone();
                let coord = app_coord.clone();
                async move {
                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        let trove_ui::InspectorWork::LoadDetail { generation, .. } = work;
                        return Ok(trove_ui::InspectorReply::LoadFailed { generation, error });
                    }
                    Ok(execute_inspector_work(&lib, work).await)
                }
            },
        )
        .map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("spawn inspector engine: {err}"),
            )
        })?;

        let engine = Arc::clone(published.engine());
        let _ = self
            .inspector_panes
            .install(pane_id.to_owned(), published)
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        Ok(engine)
    }

    async fn apply_remote_confirmation_intent(
        &self,
        before: &ConnectionSnapshot,
        intent: ConnectionIntent,
    ) -> Result<Vec<String>, UiFfiError> {
        let (candidate_ids, watermark) = match &intent {
            ConnectionIntent::ConfirmRemoteWatermark {
                commit_ids,
                watermark,
            } => (commit_ids.clone(), Some(watermark.clone())),
            _ => (Vec::new(), None),
        };
        let already_confirmed: BTreeSet<&str> = before
            .sync_commits
            .iter()
            .filter_map(|(id, rec)| {
                matches!(rec.state, SyncCommitState::RemoteConfirmed { .. }).then_some(id.as_str())
            })
            .collect();
        let _ = self.connection.dispatch_decision(intent).await?;
        let after = self.connection.current_view()?;
        let confirmed_now: Vec<String> = candidate_ids
            .iter()
            .filter(|id| {
                after
                    .sync_commits
                    .get(*id)
                    .is_some_and(|rec| matches!(rec.state, SyncCommitState::RemoteConfirmed { .. }))
            })
            .cloned()
            .collect();
        if let Some(wm) = watermark
            && !confirmed_now.is_empty()
        {
            self.app_coordinator
                .record_confirmed_commits(Some(self as *const Self as usize), &confirmed_now, &wm)
                .await;
        }
        Ok(confirmed_now
            .into_iter()
            .filter(|id| !already_confirmed.contains(id.as_str()))
            .collect())
    }
}

#[cfg_attr(not(feature = "owned-byte-bindings"), uniffi::export)]
impl TroveUiCoordinatorHandle {
    /// Take an authorized prefetched adjacent image input strictly bound to the active
    /// coordinator media pane instance (`pane_id`, optional `expected_instance_id`,
    /// optional `expected_media_generation`, and `image`).
    pub async fn media_stage_take_adjacent_image(
        &self,
        pane_id: String,
        expected_instance_id: Option<String>,
        expected_media_generation: Option<u64>,
        image: Arc<TroveImageSession>,
    ) -> Result<adjacent::AdjacentImageInput, MediaError> {
        let pane = self.media_panes.get(&pane_id).ok_or(MediaError::Closed)?;
        if let Some(expected) = expected_instance_id
            && expected != pane.published.instance_id()
        {
            return Err(MediaError::Stale);
        }
        if let Some(expected_gen) = expected_media_generation {
            let view = pane
                .published
                .current_view()
                .map_err(|_| MediaError::Closed)?;
            if view.media_generation != expected_gen
                || view.active_media_generation != Some(expected_gen)
            {
                return Err(MediaError::Stale);
            }
        }
        adjacent::take_adjacent_for_stage(
            || {
                pane.published
                    .current_view()
                    .map_err(|_| MediaError::Closed)
            },
            &pane.active_media,
            &pane.adjacent,
            || self.library.is_closed(),
            image,
        )
        .await
    }
}

#[uniffi::export]
impl TroveUiCoordinatorHandle {
    // =========================================================================
    // Coordinator Topology Snapshot & Ordered Envelope Streams
    // =========================================================================

    pub fn coordinator_instance_id(&self) -> String {
        self.topology.instance_id().to_owned()
    }

    /// Return the raw `CoordinatorSnapshot` JSON.
    pub fn snapshot_json(&self) -> Result<String, UiFfiError> {
        let snap = self.inner.snapshot()?;
        serde_json::to_string(&snap).map_err(UiFfiError::serialization)
    }

    pub fn snapshot_envelope(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.topology.refresh(&self.inner);
        self.topology.snapshot()
    }

    pub fn observe_coordinator(&self) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        self.topology.refresh(&self.inner);
        let (initial, tail) = self.topology.observe()?;
        Ok(TroveUiObservedStream::from_envelope_only(initial, tail))
    }

    /// Stream canonical ordered `UiSnapshotEnvelope` JSON frames for `CoordinatorSnapshot`.
    pub fn states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.topology.refresh(&self.inner);
        self.topology.states_json()
    }

    /// Alias of [`Self::states_json`] emitting canonical ordered `UiSnapshotEnvelope` JSON.
    pub fn coordinator_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.states_json()
    }

    // =========================================================================
    // Workspace Ordered Stream, Pure Dispatch, Host Directives & Layout
    // =========================================================================

    pub fn workspace_instance_id(&self) -> String {
        self.workspace.instance_id().to_owned()
    }

    pub fn workspace_snapshot_json(&self) -> Result<String, UiFfiError> {
        Ok(self.workspace.snapshot()?.json)
    }

    pub fn workspace_snapshot_envelope(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.workspace.snapshot()
    }

    pub fn observe_workspace(&self) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.workspace.observe_with_facts()?,
        ))
    }

    pub fn recover_workspace_from_gap(
        &self,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.workspace.recover_from_gap(&expected_instance_id)?,
        ))
    }

    /// Stream canonical ordered `UiSnapshotEnvelope` JSON frames for `WorkspaceSession`
    /// (covering BOTH Store commits and out-of-commit pending mutations).
    pub fn workspace_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        match self.workspace.observe_initial_and_stream() {
            Ok(obs) => envelope_stream_json_from_observation(obs),
            Err(err) => Box::pin(stream::once(async move { Err(err) })),
        }
    }

    pub fn workspace_pending_work_json(&self) -> Result<String, UiFfiError> {
        self.workspace.pending_work_json()
    }

    pub fn workspace_pending_meta_json(&self) -> Result<String, UiFfiError> {
        self.workspace.pending_meta_json()
    }

    pub fn workspace_pending_updates_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.workspace.pending_updates_json()
    }

    /// Complete and acknowledge a workspace host directive validated by full 4-tuple `UiTaskRef`,
    /// returning pure `UiDispatchDecision` JSON. Remains open during close drain.
    ///
    /// Strictly rejects coordinator-owned drain replies (`TabDrained`, `AllSessionsDrained`) and
    /// drain tasks (`DrainTabResources`, `DrainAllSessions`), which may ONLY be settled internally
    /// by Rust's coordinator.
    pub async fn complete_workspace_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let task_ref = task.resolve(
            self.workspace.instance_id(),
            self.workspace.session_id(),
            self.workspace.owner_id(),
        )?;
        let reply: WorkspaceReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.reject_host_drain_settlement(task_ref.id, &reply)?;
        let decision = self
            .workspace
            .engine()
            .complete_and_acknowledge(task_ref, reply)
            .await?;
        self.inner.notify_workspace_acknowledged();
        let wire = self.workspace.decision_from(&decision)?;
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Complete a workspace host directive without auto-acknowledging (two-phase settlement),
    /// returning pure `UiDispatchDecision` JSON.
    pub async fn complete_workspace_work_two_phase_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let task_ref = task.resolve(
            self.workspace.instance_id(),
            self.workspace.session_id(),
            self.workspace.owner_id(),
        )?;
        let reply: WorkspaceReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.reject_host_drain_settlement(task_ref.id, &reply)?;
        let decision = self.workspace.engine().complete(task_ref, reply).await?;
        let wire = self.workspace.decision_from(&decision)?;
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    pub fn acknowledge_workspace_work(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        let acked = self.workspace.acknowledge(task)?;
        if acked {
            self.inner.notify_workspace_acknowledged();
        }
        Ok(acked)
    }

    pub fn workspace_work_disposition(
        &self,
        task: UiTaskRef,
    ) -> Result<UiWorkDisposition, UiFfiError> {
        self.workspace.disposition(task)
    }

    pub async fn reconcile_workspace_work(&self) -> Result<UiWorkState, UiFfiError> {
        Self::reconcile_work_for(&self.workspace).await
    }

    /// Compute exact pane frames, divider rects, and non-destructive narrow degradation JSON
    /// for the active tab (eliminating host-side fallback layout math).
    pub fn compute_layout_json(
        &self,
        width: f64,
        height: f64,
        chrome_json: Option<String>,
    ) -> Result<String, UiFfiError> {
        if !width.is_finite() || !height.is_finite() || width < 0.0 || height < 0.0 {
            return Err(UiFfiError::invalid_input(
                "layout width and height must be finite non-negative numbers",
            ));
        }
        let chrome = match chrome_json {
            Some(json) => {
                serde_json::from_str::<LayoutChrome>(&json).map_err(UiFfiError::invalid_json)?
            }
            None => LayoutChrome::net(),
        };
        let view = self.workspace.current_view()?;
        let active_tab =
            view.tabs
                .get(&view.active_tab_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("active tab not found: {}", view.active_tab_id),
                })?;
        let layout = compute_layout_with_stacks(
            &active_tab.root,
            Rect::new(0.0, 0.0, width, height),
            chrome,
            &active_tab.stacked_selections,
            active_tab.maximized_pane_id.as_deref(),
        );
        serde_json::to_string(&layout).map_err(UiFfiError::serialization)
    }

    /// Dispatch a `WorkspaceIntent` and return pure `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_workspace_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        if self.is_closing() {
            return serde_json::to_string(&self.workspace.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let intent: WorkspaceIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        #[cfg(feature = "ui-smoke")]
        let decision = {
            let meta = super::smoke_recording::workspace_action(&intent);
            let raw = self
                .workspace
                .engine()
                .dispatch_with_meta(intent, meta)
                .await?;
            self.workspace.decision_from(&raw)?
        };
        #[cfg(not(feature = "ui-smoke"))]
        let decision = self.workspace.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    // =========================================================================
    // Connection Ordered Stream, Pure Dispatch & Remote Watermark Polling
    // =========================================================================

    pub fn connection_instance_id(&self) -> String {
        self.connection.instance_id().to_owned()
    }

    pub fn connection_snapshot_json(&self) -> Result<String, UiFfiError> {
        Ok(self.connection.snapshot()?.json)
    }

    pub fn connection_snapshot_envelope(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.connection.snapshot()
    }

    pub fn observe_connection(&self) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.connection.observe_with_facts()?,
        ))
    }

    pub fn recover_connection_from_gap(
        &self,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.connection.recover_from_gap(&expected_instance_id)?,
        ))
    }

    pub fn connection_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        match self.connection.observe_initial_and_stream() {
            Ok(obs) => envelope_stream_json_from_observation(obs),
            Err(err) => Box::pin(stream::once(async move { Err(err) })),
        }
    }

    /// Dispatch a `ConnectionIntent` (clamping capabilities against app ceiling) and return
    /// pure `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_connection_json(
        &self,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        if self.is_closing() {
            return serde_json::to_string(&self.connection.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let mut intent: ConnectionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        if let ConnectionIntent::UpdateCapabilities { capabilities } = &mut intent {
            *capabilities = clamp_capabilities(*capabilities, self.app_coordinator.capabilities());
        }
        let decision = self.connection.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Poll the attached remote sync peer for its live CRDT watermark and promote causally
    /// dominated local commits to `RemoteConfirmed`.
    pub async fn connection_poll_remote_watermarks(&self) -> Result<Vec<String>, UiFfiError> {
        if self.is_closing() {
            return Err(UiFfiError::Closed);
        }
        self.app_coordinator.verify_library_pairing_ffi().await?;
        let (remote_node_id, remote_library, remote_core) = {
            let state = self
                .app_coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let peer =
                state
                    .remote_sync
                    .as_ref()
                    .ok_or_else(|| UiFfiError::FailedPrecondition {
                        message:
                            "no remote sync peer attached; call attach_remote_sync_library first"
                                .into(),
                    })?;
            (
                peer.node_id.clone(),
                peer.library.clone(),
                peer.core_library.clone(),
            )
        };
        if self
            .app_coordinator
            .library
            .same_backing_target(&remote_library)
        {
            return Err(UiFfiError::FailedPrecondition {
                message: "cannot self-confirm sync watermarks against the same backing library"
                    .into(),
            });
        }
        remote_library.verify_pairing_live().await?;
        let before = self.connection.current_view()?;
        let Some(intent) = query_remote_watermark_confirmation(
            &self.app_coordinator.core_library,
            &self.app_coordinator.node_id,
            &remote_core,
            &remote_node_id,
            &before,
        )
        .await?
        else {
            return Ok(Vec::new());
        };
        self.apply_remote_confirmation_intent(&before, intent).await
    }

    /// Poll an explicit distinct remote `TroveLibrary`'s live CRDT watermark and promote
    /// causally dominated local commits to `RemoteConfirmed`.
    pub async fn connection_poll_remote_library_watermarks(
        &self,
        remote_node_id: String,
        remote_library: Arc<TroveLibrary>,
    ) -> Result<Vec<String>, UiFfiError> {
        if self.is_closing() {
            return Err(UiFfiError::Closed);
        }
        if remote_node_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "remote_node_id must be non-empty",
            ));
        }
        self.app_coordinator.verify_library_pairing_ffi().await?;
        if self
            .app_coordinator
            .library
            .same_backing_target(&remote_library)
        {
            return Err(UiFfiError::FailedPrecondition {
                message: "cannot self-confirm sync watermarks against the same backing library"
                    .into(),
            });
        }
        remote_library.verify_pairing_live().await?;
        let (remote_core, independent_client) = remote_library.core_library();
        let before = self.connection.current_view()?;
        let query_res = query_remote_watermark_confirmation(
            &self.app_coordinator.core_library,
            &self.app_coordinator.node_id,
            &remote_core,
            &remote_node_id,
            &before,
        )
        .await;
        if let Some(client) = independent_client {
            client.close().await;
        }
        let Some(intent) = query_res? else {
            return Ok(Vec::new());
        };
        self.apply_remote_confirmation_intent(&before, intent).await
    }

    // =========================================================================
    // ActionCenter Ordered Stream, Pure Dispatch & Pane Row Action Routing
    // =========================================================================

    pub fn action_center_instance_id(&self) -> String {
        self.action_center.instance_id().to_owned()
    }

    pub fn action_center_snapshot_json(&self) -> Result<String, UiFfiError> {
        Ok(self.action_center.snapshot()?.json)
    }

    pub fn action_center_snapshot_envelope(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.action_center.snapshot()
    }

    pub fn observe_action_center(&self) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.action_center.observe_with_facts()?,
        ))
    }

    pub fn recover_action_center_from_gap(
        &self,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.action_center.recover_from_gap(&expected_instance_id)?,
        ))
    }

    pub fn action_center_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        match self.action_center.observe_initial_and_stream() {
            Ok(obs) => envelope_stream_json_from_observation(obs),
            Err(err) => Box::pin(stream::once(async move { Err(err) })),
        }
    }

    /// Dispatch an `ActionIntent` and return pure `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_action_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        if self.is_closing() {
            return serde_json::to_string(&self.action_center.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let mut intent: ActionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        enforce_action_intent_permissions(&mut intent, &self.app_coordinator)?;
        #[cfg(feature = "ui-smoke")]
        let decision = {
            let meta = super::smoke_recording::rating_action(&intent);
            let raw = self
                .action_center
                .engine()
                .dispatch_with_meta(intent, meta)
                .await?;
            self.action_center.decision_from(&raw)?
        };
        #[cfg(not(feature = "ui-smoke"))]
        let decision = self.action_center.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Alias of [`Self::dispatch_action_json`] returning pure `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_action_center_json(
        &self,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        self.dispatch_action_json(intent_json).await
    }

    /// Build and dispatch a row-level `available_actions` command from an active coordinator
    /// view pane directly through `ActionCenter`, returning pure `UiDispatchDecision` JSON.
    pub async fn dispatch_view_row_action_in_pane(
        &self,
        pane_id: String,
        target: UiRowActionTarget,
        action_key: String,
        command_id: String,
        payload_json: Option<String>,
    ) -> Result<String, UiFfiError> {
        if self.is_closing() {
            return serde_json::to_string(&self.action_center.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        if target.row_id.trim().is_empty()
            || action_key.trim().is_empty()
            || command_id.trim().is_empty()
        {
            return Err(UiFfiError::invalid_input(
                "row_id, action_key, and command_id must be non-empty",
            ));
        }
        self.app_coordinator.verify_library_pairing_ffi().await?;
        let pane = self.view_pane(&pane_id)?;
        let snapshot = pane.published.current_view()?;

        let category = canonical_category_for_action_key(&action_key);
        let is_write = category.is_none_or(|c| c.is_write());
        if self.app_coordinator.read_only_ceiling() && is_write {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "cannot execute mutating row action `{action_key}` while app read-only ceiling is active"
                ),
            });
        }
        if matches!(
            action_key.as_str(),
            "view.save" | "view.write" | "view.delete" | "view.rerandomize"
        ) && !self.app_coordinator.can_write_views()
        {
            return Err(UiFfiError::PermissionDenied {
                message: format!("app does not allow view write action `{action_key}`"),
            });
        }
        if matches!(
            category,
            Some(ActionCategory::ConfigManage | ActionCategory::TaskControl)
        ) {
            let caps = self.app_coordinator.capabilities();
            if !caps.local_management && !caps.remote_management {
                return Err(UiFfiError::PermissionDenied {
                    message: format!(
                        "management authorization is required for row action `{action_key}`"
                    ),
                });
            }
        }
        snapshot
            .check_row_action_allowed(&action_key)
            .map_err(UiFfiError::from)?;
        target.check(&snapshot)?;
        let payload = match payload_json {
            Some(json) if !json.trim().is_empty() => {
                serde_json::from_str::<serde_json::Value>(&json)
                    .map_err(UiFfiError::invalid_json)?
            }
            _ => serde_json::Value::Null,
        };
        let mut intent = prepare_view_row_action_intent(
            &self.core_library,
            &snapshot,
            &target.row_id,
            &action_key,
            command_id,
            payload,
        )
        .await?;
        if let ActionIntent::RateWork {
            ref mut active_filter_may_exclude,
            ..
        } = intent
        {
            let spec = pane
                .effective_spec
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            *active_filter_may_exclude =
                !snapshot.search.is_active && query_depends_on_rating(&spec.query);
        }
        #[cfg(feature = "ui-smoke")]
        let decision = {
            let meta = super::smoke_recording::rating_action(&intent);
            let raw = self
                .action_center
                .engine()
                .dispatch_with_meta(intent, meta)
                .await?;
            self.action_center.decision_from(&raw)?
        };
        #[cfg(not(feature = "ui-smoke"))]
        let decision = self.action_center.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    // =========================================================================
    // Thumbnails Ordered Stream (Replayable M2) & Strict Two-Phase Ack
    // =========================================================================

    pub fn thumbnails_instance_id(&self) -> String {
        self.thumbnails.instance_id().to_owned()
    }

    pub fn thumbnails_snapshot_json(&self) -> Result<String, UiFfiError> {
        Ok(self.thumbnails.snapshot()?.json)
    }

    pub fn thumbnails_snapshot_envelope(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.thumbnails.snapshot()
    }

    pub fn observe_thumbnails(&self) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.thumbnails.observe_with_facts()?,
        ))
    }

    pub fn recover_thumbnails_from_gap(
        &self,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        Ok(TroveUiObservedStream::from_full(
            self.thumbnails.recover_from_gap(&expected_instance_id)?,
        ))
    }

    pub fn thumbnails_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        match self.thumbnails.observe_initial_and_stream() {
            Ok(obs) => envelope_stream_json_from_observation(obs),
            Err(err) => Box::pin(stream::once(async move { Err(err) })),
        }
    }

    /// Dispatch a `ThumbnailIntent` and return pure `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_thumbnails_json(
        &self,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        if self.is_closing() {
            return serde_json::to_string(&self.thumbnails.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let intent: ThumbnailIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        let decision = self.thumbnails.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Sink 5: Each pane reports ONLY its visible index range `[visible_start, visible_end)`;
    /// Rust aggregates across all active panes in `ThumbnailWindowSession`.
    pub async fn report_pane_thumbnail_range(
        &self,
        pane_id: String,
        visible_start: u32,
        visible_end: u32,
        prefetch_pad: u32,
        derivation_kind_json: String,
        pixel_tier_json: String,
    ) -> Result<(), UiFfiError> {
        if self.is_closing() {
            return Err(UiFfiError::Closed);
        }
        let derivation_kind: ThumbnailDerivationKind =
            serde_json::from_str(&derivation_kind_json).map_err(UiFfiError::invalid_json)?;
        let pixel_tier: ThumbnailPixelTier =
            serde_json::from_str(&pixel_tier_json).map_err(UiFfiError::invalid_json)?;
        self.inner
            .report_pane_visible_range(
                &pane_id,
                visible_start as usize,
                visible_end as usize,
                prefetch_pad as usize,
                derivation_kind,
                pixel_tier,
            )
            .await?;
        Ok(())
    }

    pub fn thumbnails_pending_work_json(&self) -> Result<String, UiFfiError> {
        self.thumbnails.pending_work_json()
    }

    /// Return thumbnail pending metadata enriched with `kind` and `requires_two_phase_ack`
    /// derived from `ThumbnailWork` (preserving two-phase metadata without disabling `M2` replay).
    pub fn thumbnails_pending_meta_json(&self) -> Result<String, UiFfiError> {
        let mut snap = self.thumbnails.pending_meta_raw();
        let pending = self.thumbnails.engine().pending();
        snap.entries = snap
            .entries
            .into_iter()
            .map(|meta| {
                let work = pending.work.get(&meta.task.id);
                enrich_thumbnail_pending_meta(meta, work)
            })
            .collect();
        let wire = PendingWorkSnapshotWire::from_snapshot(
            self.thumbnails.instance_id(),
            self.thumbnails.session_id(),
            &snap,
        );
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    pub fn thumbnails_pending_updates_json(
        &self,
    ) -> BoxStream<'static, Result<String, UiFfiError>> {
        let instance_id: Arc<str> = self.thumbnails.instance_id().into();
        let session_id: Arc<str> = self.thumbnails.session_id().into();
        let engine = Arc::clone(self.thumbnails.engine());
        let inner = self.thumbnails.engine().pending_updates();
        Box::pin(inner.map(move |event| {
            let pending = engine.pending();
            let wire = match event {
                Event::Item { cursor, value } => PendingWorkUpdateWire::Update {
                    cursor,
                    revision: value.revision,
                    events: value
                        .events
                        .into_iter()
                        .map(|ev| match ev {
                            PendingEvent::Added(meta) => {
                                let tid = meta.task.id;
                                let enriched =
                                    enrich_thumbnail_pending_meta(meta, pending.work.get(&tid));
                                PendingWorkEventWire::Added {
                                    meta: PendingWorkMetaWire::from_meta(
                                        &instance_id,
                                        &session_id,
                                        &enriched,
                                    ),
                                }
                            }
                            PendingEvent::Updated(meta) => {
                                let tid = meta.task.id;
                                let enriched =
                                    enrich_thumbnail_pending_meta(meta, pending.work.get(&tid));
                                PendingWorkEventWire::Updated {
                                    meta: PendingWorkMetaWire::from_meta(
                                        &instance_id,
                                        &session_id,
                                        &enriched,
                                    ),
                                }
                            }
                            PendingEvent::Removed { task, reason } => {
                                PendingWorkEventWire::Removed {
                                    task: UiTaskRef::new(&instance_id, &session_id, task),
                                    reason: reason.into(),
                                }
                            }
                        })
                        .collect(),
                },
                Event::Gap { after, through } => {
                    PendingWorkUpdateWire::DeliveryGap { after, through }
                }
            };
            serde_json::to_string(&wire).map_err(UiFfiError::serialization)
        }))
    }

    /// Complete a thumbnail host task preserving STRICT two-phase acknowledgement for
    /// `LeaseReleased` / `CacheEvicted` (`engine.complete`, `auto_ack: false` -> waits for
    /// explicit `acknowledge_thumbnail_batch`), while auto-acknowledging `Decoded` /
    /// `DecodeFailed` in one trip. Returns pure `UiDispatchDecision` JSON.
    pub async fn complete_thumbnail_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let task_ref = task.resolve(
            self.thumbnails.instance_id(),
            self.thumbnails.session_id(),
            self.thumbnails.owner_id(),
        )?;
        let reply: ThumbnailReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        let requires_two_phase = matches!(
            reply,
            ThumbnailReply::LeaseReleased { .. } | ThumbnailReply::CacheEvicted { .. }
        );
        let decision = if requires_two_phase {
            self.thumbnails.engine().complete(task_ref, reply).await?
        } else {
            let dec = self
                .thumbnails
                .engine()
                .complete_and_acknowledge(task_ref, reply)
                .await?;
            self.inner.notify_thumbnail_acknowledged();
            dec
        };
        let wire = self.thumbnails.decision_from(&decision)?;
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Acknowledge a batch of two-phase thumbnail receipts (`ReleaseLease` / `EvictCacheEntry`),
    /// publishing an out-of-commit `UiSnapshotEnvelope` bump and waking any close drain barrier.
    pub fn acknowledge_thumbnail_batch(&self, tasks: Vec<UiTaskRef>) -> Result<u32, UiFfiError> {
        let acked = self.thumbnails.acknowledge_batch(&tasks)?;
        if acked > 0 {
            self.inner.notify_thumbnail_acknowledged();
        }
        Ok(acked)
    }

    pub fn acknowledge_thumbnail_work(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        let acked = self.thumbnails.acknowledge(task)?;
        if acked {
            self.inner.notify_thumbnail_acknowledged();
        }
        Ok(acked)
    }

    pub fn thumbnails_work_disposition(
        &self,
        task: UiTaskRef,
    ) -> Result<UiWorkDisposition, UiFfiError> {
        self.thumbnails.disposition(task)
    }

    pub async fn reconcile_thumbnails_work(&self) -> Result<UiWorkState, UiFfiError> {
        Self::reconcile_work_for(&self.thumbnails).await
    }

    // =========================================================================
    // View Panes Ordered Streams, Row Deltas, Pure Dispatch, Batch & Viewport
    // =========================================================================

    pub fn view_pane_instance_id(&self, pane_id: String) -> Result<String, UiFfiError> {
        Ok(self.view_pane(&pane_id)?.published.instance_id().to_owned())
    }

    pub fn view_snapshot_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        let view = self.view_pane(&pane_id)?.published.current_view()?;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
    }

    pub fn view_snapshot_envelope(
        &self,
        pane_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.view_pane(&pane_id)?.published.snapshot()
    }

    pub fn observe_view_pane(
        &self,
        pane_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        Ok(TroveUiObservedStream::from_full(
            pane.published.observe_with_facts()?,
        ))
    }

    pub fn observe_view_rows(
        &self,
        pane_id: String,
    ) -> Result<Arc<TroveUiObservedRowStream>, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        Ok(TroveUiObservedRowStream::from_obs(
            pane.published.observe_rows_and_stream()?,
        ))
    }

    pub fn recover_view_pane_from_gap(
        &self,
        pane_id: String,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        Ok(TroveUiObservedStream::from_full(
            pane.published.recover_from_gap(&expected_instance_id)?,
        ))
    }

    pub fn recover_view_rows_from_gap(
        &self,
        pane_id: String,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedRowStream>, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        Ok(TroveUiObservedRowStream::from_obs(
            pane.published
                .recover_rows_from_gap(&expected_instance_id)?,
        ))
    }

    /// Stream canonical ordered `UiSnapshotEnvelope` JSON frames for an active view pane.
    pub fn view_states_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        let obs = pane.published.observe_initial_and_stream()?;
        Ok(envelope_stream_json_from_observation(obs))
    }

    /// Alias of [`Self::view_states_json`] emitting canonical ordered `UiSnapshotEnvelope` JSON.
    pub fn view_pane_states_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        self.view_states_json(pane_id)
    }

    /// Stream R1 zero-clone typed incremental `UiRowFrame` patches bound to this pane's
    /// active `instance_id` using an atomic observation cut.
    pub fn view_row_updates(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<UiRowFrame, UiFfiError>>, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        let obs = pane.published.observe_rows_and_stream()?;
        let first = obs.initial;
        let tail = obs.stream.into_box_stream();
        Ok(Box::pin(stream::once(async move { Ok(first) }).chain(tail)))
    }

    /// Dispatch a `ViewIntent` into an active view pane and return pure `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_view_json(
        &self,
        pane_id: String,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let mut intent: ViewIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        match &mut intent {
            ViewIntent::SetReadOnlyCeiling { read_only } => {
                *read_only = *read_only || self.app_coordinator.read_only_ceiling();
            }
            ViewIntent::SetWriteAuthorization { can_write_views } => {
                *can_write_views = *can_write_views
                    && self.app_coordinator.can_write_views()
                    && !self.app_coordinator.read_only_ceiling();
            }
            ViewIntent::ReRandomizeRule { .. }
                if self.app_coordinator.read_only_ceiling()
                    || !self.app_coordinator.can_write_views() =>
            {
                return Err(UiFfiError::PermissionDenied {
                    message:
                        "cannot re-randomize view while read-only ceiling or view write restriction is active"
                            .into(),
                });
            }
            ViewIntent::ChangeQuery { spec, .. } => {
                *pane
                    .effective_spec
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = (**spec).clone();
            }
            _ => {}
        }
        #[cfg(feature = "ui-smoke")]
        let decision = {
            let meta = super::smoke_recording::view_action(&intent);
            let raw = pane
                .published
                .engine()
                .dispatch_with_meta(intent, meta)
                .await?;
            pane.published.decision_from(&raw)?
        };
        #[cfg(not(feature = "ui-smoke"))]
        let decision = pane.published.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Alias of [`Self::dispatch_view_json`] returning pure `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_view_pane_json(
        &self,
        pane_id: String,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        self.dispatch_view_json(pane_id, intent_json).await
    }

    /// Bind and open a D06 job batch result view directly inside an active coordinator view pane,
    /// returning pure `UiDispatchDecision` JSON.
    pub async fn open_batch_view_in_pane(
        &self,
        pane_id: String,
        run_command_id: String,
        work_ids: Vec<String>,
        batch_member_ids: Vec<String>,
        pending_sync_file_ids: Vec<String>,
    ) -> Result<String, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        self.app_coordinator.verify_library_pairing_ffi().await?;
        let (spec, ctx) = build_batch_view_context(
            &run_command_id,
            &work_ids,
            &batch_member_ids,
            &pending_sync_file_ids,
        )?;
        *pane
            .effective_spec
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = spec.clone();
        let is_deferred_batch = pane.published.current_view()?.view_id.starts_with("batch:");
        if !is_deferred_batch {
            let _ = pane
                .published
                .dispatch_decision(ViewIntent::ChangeQuery {
                    spec: Box::new(spec),
                    query_override: None,
                })
                .await?;
        }
        let decision = pane
            .published
            .dispatch_decision(ViewIntent::SetBatchContext { context: Some(ctx) })
            .await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Bind and open a D06 job batch result view from a serialized `BatchViewOpenContext` JSON,
    /// returning pure `UiDispatchDecision` JSON.
    pub async fn open_batch_view_json_in_pane(
        &self,
        pane_id: String,
        batch_context_json: String,
    ) -> Result<String, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        self.app_coordinator.verify_library_pairing_ffi().await?;
        let ctx: BatchViewOpenContext =
            serde_json::from_str(&batch_context_json).map_err(UiFfiError::invalid_json)?;
        let spec = build_batch_works_view_spec(&ctx.run_command_id, &ctx.work_ids)?;
        *pane
            .effective_spec
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = spec.clone();
        let is_deferred_batch = pane.published.current_view()?.view_id.starts_with("batch:");
        if !is_deferred_batch {
            let _ = pane
                .published
                .dispatch_decision(ViewIntent::ChangeQuery {
                    spec: Box::new(spec),
                    query_override: None,
                })
                .await?;
        }
        let decision = pane
            .published
            .dispatch_decision(ViewIntent::SetBatchContext { context: Some(ctx) })
            .await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Record the viewport's first visible row ID, visible row window, and pixel offset for a
    /// view pane while forwarding `ViewIntent::SetVisible`, returning pure `UiDispatchDecision` JSON.
    pub async fn view_set_viewport_anchor(
        &self,
        pane_id: String,
        first_visible_row_id: Option<String>,
        visible_row_ids: Vec<String>,
        pixel_offset: Option<f64>,
    ) -> Result<String, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        if let Some(px) = pixel_offset
            && (!px.is_finite() || px < 0.0)
        {
            return Err(UiFfiError::invalid_input(
                "pixel_offset must be a finite non-negative number",
            ));
        }
        let anchor_row = first_visible_row_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .or_else(|| {
                visible_row_ids
                    .first()
                    .map(String::as_str)
                    .filter(|id| !id.trim().is_empty())
            });
        {
            let mut guard = pane
                .viewport_anchor
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *guard = anchor_row.map(|row_id| ViewViewportAnchor {
                first_visible_row_id: row_id.to_owned(),
                pixel_offset: pixel_offset.unwrap_or(0.0),
            });
        }
        let decision = pane
            .published
            .dispatch_decision(ViewIntent::SetVisible {
                first_visible_row_id,
                visible_row_ids,
            })
            .await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    pub fn view_viewport_anchor_json(&self, pane_id: String) -> Result<Option<String>, UiFfiError> {
        let pane = self.view_pane(&pane_id)?;
        let _ = pane.published.snapshot()?;
        let guard = pane
            .viewport_anchor
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some(anchor) => serde_json::to_string(anchor)
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    // =========================================================================
    // Media Stage Panes: Full Parity, Ordered Streams, 4-Tuple Host Work & Adjacent
    // =========================================================================

    pub fn media_stage_instance_id(&self, pane_id: String) -> Result<String, UiFfiError> {
        Ok(self
            .media_pane(&pane_id)?
            .published
            .instance_id()
            .to_owned())
    }

    pub fn media_stage_snapshot_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        Ok(self.media_pane(&pane_id)?.published.snapshot()?.json)
    }

    pub fn media_stage_snapshot_envelope(
        &self,
        pane_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.media_pane(&pane_id)?.published.snapshot()
    }

    pub fn observe_media_stage(
        &self,
        pane_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        Ok(TroveUiObservedStream::from_full(
            pane.published.observe_with_facts()?,
        ))
    }

    pub fn recover_media_stage_from_gap(
        &self,
        pane_id: String,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        Ok(TroveUiObservedStream::from_full(
            pane.published.recover_from_gap(&expected_instance_id)?,
        ))
    }

    /// Stream canonical ordered `UiSnapshotEnvelope` JSON frames for an active media pane.
    pub fn media_stage_states_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        let obs = pane.published.observe_initial_and_stream()?;
        Ok(envelope_stream_json_from_observation(obs))
    }

    /// Return the currently open Rust-backed `TroveLibraryMedia` handle for an active
    /// coordinator media pane so native/Web players can stream bytes through Rust.
    /// Never returns a previous/retiring generation's reader.
    pub fn active_media_for_pane(&self, pane_id: String) -> Option<Arc<TroveLibraryMedia>> {
        let pane = self.media_panes.get(&pane_id)?;
        let active_gen = pane
            .published
            .current_view()
            .ok()?
            .active_media_generation?;
        pane.active_media
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .filter(|(held_gen, _)| *held_gen == active_gen)
            .map(|(_, media)| Arc::clone(media))
    }

    /// Return the active `TroveLibraryMedia` handle strictly bound to BOTH `expected_instance_id`
    /// AND `expected_media_generation`. Rejects stale instances with `FailedPrecondition` and
    /// returns `Ok(None)` whenever the current active reader generation does not exactly match
    /// `expected_media_generation` (never returning a previous generation's reader!).
    pub fn active_media_for_instance(
        &self,
        pane_id: String,
        expected_instance_id: String,
        expected_media_generation: u64,
    ) -> Result<Option<Arc<TroveLibraryMedia>>, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        if expected_instance_id != pane.published.instance_id() {
            return Err(UiFfiError::FailedPrecondition {
                message: format!(
                    "stale media pane instance_id `{expected_instance_id}` for pane `{pane_id}`"
                ),
            });
        }
        let view = pane.published.current_view()?;
        if view.active_media_generation != Some(expected_media_generation)
            || view.media_generation != expected_media_generation
        {
            return Ok(None);
        }
        Ok(pane
            .active_media
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .filter(|(held_gen, _)| *held_gen == expected_media_generation)
            .map(|(_, media)| Arc::clone(media)))
    }

    pub fn media_stage_discard_adjacent_image(&self, pane_id: String) -> Result<(), UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        adjacent::discard_slot(&pane.adjacent);
        Ok(())
    }

    pub fn media_stage_discard_all_adjacent_images(&self) {
        for pane_id in self.inner.media_panes().keys() {
            if let Some(pane) = self.media_panes.get(&pane_id) {
                adjacent::discard_slot(&pane.adjacent);
            }
        }
    }

    pub fn media_stage_adjacent_image_ready(&self, pane_id: String) -> Result<bool, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        Ok(adjacent::slot_ready(&pane.adjacent))
    }

    pub fn media_stage_pending_work_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        self.media_pane(&pane_id)?.published.pending_work_json()
    }

    pub fn media_stage_pending_meta_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        self.media_pane(&pane_id)?.published.pending_meta_json()
    }

    pub fn media_stage_pending_updates_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        Ok(self.media_pane(&pane_id)?.published.pending_updates_json())
    }

    /// Complete and acknowledge a host-owned media-stage work task validated by full 4-tuple
    /// `UiTaskRef`, returning pure `UiDispatchDecision` JSON. Remains open during close drain.
    pub async fn complete_media_stage_work_json(
        &self,
        pane_id: String,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        let task_ref = task.resolve(
            pane.published.instance_id(),
            pane.published.session_id(),
            pane.published.owner_id(),
        )?;
        let reply: MediaStageReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        let decision = pane
            .published
            .engine()
            .complete_and_acknowledge(task_ref, reply)
            .await?;
        self.inner.notify_media_acknowledged();
        let wire = pane.published.decision_from(&decision)?;
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Complete a host-owned media-stage work task without auto-acknowledging (two-phase
    /// settlement), returning pure `UiDispatchDecision` JSON.
    pub async fn complete_media_stage_work_two_phase_json(
        &self,
        pane_id: String,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        let task_ref = task.resolve(
            pane.published.instance_id(),
            pane.published.session_id(),
            pane.published.owner_id(),
        )?;
        let reply: MediaStageReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        let decision = pane.published.engine().complete(task_ref, reply).await?;
        let wire = pane.published.decision_from(&decision)?;
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    pub fn acknowledge_media_stage_work(
        &self,
        pane_id: String,
        task: UiTaskRef,
    ) -> Result<bool, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        let acked = pane.published.acknowledge(task)?;
        if acked {
            self.inner.notify_media_acknowledged();
        }
        Ok(acked)
    }

    pub fn media_stage_work_disposition(
        &self,
        pane_id: String,
        task: UiTaskRef,
    ) -> Result<UiWorkDisposition, UiFfiError> {
        self.media_pane(&pane_id)?.published.disposition(task)
    }

    pub async fn reconcile_media_stage_work(
        &self,
        pane_id: String,
    ) -> Result<UiWorkState, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        Self::reconcile_work_for(&pane.published).await
    }

    /// Dispatch a `MediaStageIntent` into an active media pane and return pure
    /// `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_media_stage_json(
        &self,
        pane_id: String,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let intent: MediaStageIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        // Flight recording replays these intents, but only the Rust coordinator can issue them.
        if matches!(
            intent,
            MediaStageIntent::AttachSequenceWindow { .. }
                | MediaStageIntent::SequenceUnavailable { .. }
        ) {
            return Err(UiFfiError::invalid_input(
                "media sequence completion is coordinator-only",
            ));
        }
        let decision = pane.published.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Arm a pending restored pause position so transient `0` observations cannot overwrite
    /// the saved position before first-frame settle. Returns pure `UiDispatchDecision` JSON.
    pub async fn media_stage_arm_restore_position(
        &self,
        pane_id: String,
        position_ms: u64,
    ) -> Result<String, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let decision = pane
            .published
            .dispatch_decision(MediaStageIntent::ArmRestorePosition { position_ms })
            .await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Confirm playback has settled at the restored target position for `media_generation`,
    /// disarming the transient-zero restore guard cleanly. Returns pure `UiDispatchDecision` JSON.
    pub async fn media_stage_restore_position_settled(
        &self,
        pane_id: String,
        media_generation: u64,
        position_ms: u64,
    ) -> Result<String, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let decision = pane
            .published
            .dispatch_decision(MediaStageIntent::RestorePositionSettled {
                media_generation,
                position_ms,
            })
            .await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    /// Resolve a full Rust-backed `MediaSequenceWindow` from `source_json` and open it on an
    /// active coordinator media pane with automatic cross-page boundary continuation.
    #[allow(clippy::too_many_arguments)]
    pub async fn media_stage_open_sequence_json(
        &self,
        pane_id: String,
        session_id: String,
        query_generation: u64,
        source_json: String,
        anchor_row_id: Option<String>,
        anchor_member_index: Option<u32>,
        anchor_file_id: Option<String>,
        page_limit: Option<u32>,
    ) -> Result<String, UiFfiError> {
        let pane = self.media_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.published.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        self.app_coordinator.verify_library_pairing_ffi().await?;
        let source: MediaSequenceSource =
            serde_json::from_str(&source_json).map_err(UiFfiError::invalid_json)?;
        let limit = page_limit.unwrap_or(VIEW_PAGE_SIZE).clamp(1, 128);
        let resolved = resolve_media_sequence_for_source(
            &self.core_library,
            &session_id,
            query_generation,
            source,
            anchor_row_id.as_deref(),
            anchor_member_index.map(|i| i as usize),
            anchor_file_id.as_deref(),
            limit,
        )
        .await?;
        pane.sequence_page_limit.store(limit, Ordering::Release);
        let decision = pane
            .published
            .dispatch_decision(MediaStageIntent::OpenPagedSequence {
                window: Box::new(resolved.window),
                group_index: resolved.group_index,
                member_index: resolved.member_index,
            })
            .await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    // =========================================================================
    // Inspector Panes Ordered Streams & Pure Dispatch
    // =========================================================================

    pub fn inspector_pane_instance_id(&self, pane_id: String) -> Result<String, UiFfiError> {
        Ok(self.inspector_pane(&pane_id)?.instance_id().to_owned())
    }

    pub fn inspector_snapshot_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        Ok(self.inspector_pane(&pane_id)?.snapshot()?.json)
    }

    pub fn inspector_snapshot_envelope(
        &self,
        pane_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.inspector_pane(&pane_id)?.snapshot()
    }

    pub fn observe_inspector(
        &self,
        pane_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        let pane = self.inspector_pane(&pane_id)?;
        Ok(TroveUiObservedStream::from_full(pane.observe_with_facts()?))
    }

    pub fn recover_inspector_from_gap(
        &self,
        pane_id: String,
        expected_instance_id: String,
    ) -> Result<Arc<TroveUiObservedStream>, UiFfiError> {
        let pane = self.inspector_pane(&pane_id)?;
        Ok(TroveUiObservedStream::from_full(
            pane.recover_from_gap(&expected_instance_id)?,
        ))
    }

    pub fn inspector_states_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let pane = self.inspector_pane(&pane_id)?;
        let obs = pane.observe_initial_and_stream()?;
        Ok(envelope_stream_json_from_observation(obs))
    }

    /// Dispatch an `InspectorIntent` into an active inspector pane and return pure
    /// `UiDispatchDecision` JSON ONLY.
    pub async fn dispatch_inspector_json(
        &self,
        pane_id: String,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let pane = self.inspector_pane(&pane_id)?;
        if self.is_closing() {
            return serde_json::to_string(&pane.rejected_decision("closed"))
                .map_err(UiFfiError::serialization);
        }
        let intent: InspectorIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        if let InspectorIntent::PrepareWriteAction { ref action_key, .. } = intent {
            let category = canonical_category_for_action_key(action_key);
            let is_write = category.is_none_or(|c| c.is_write());
            if self.app_coordinator.read_only_ceiling() && is_write {
                return Err(UiFfiError::PermissionDenied {
                    message: format!(
                        "cannot execute inspector write `{action_key}` while app read-only ceiling is active"
                    ),
                });
            }
            if matches!(
                action_key.as_str(),
                "view.save" | "view.write" | "view.delete" | "view.rerandomize"
            ) && !self.app_coordinator.can_write_views()
            {
                return Err(UiFfiError::PermissionDenied {
                    message: format!("app does not allow view write action `{action_key}`"),
                });
            }
            if matches!(
                category,
                Some(ActionCategory::ConfigManage | ActionCategory::TaskControl)
            ) {
                let caps = self.app_coordinator.capabilities();
                if !caps.local_management && !caps.remote_management {
                    return Err(UiFfiError::PermissionDenied {
                        message: format!(
                            "management authorization is required for action `{action_key}`"
                        ),
                    });
                }
            }
        }
        #[cfg(feature = "ui-smoke")]
        let decision = {
            let meta = super::smoke_recording::inspector_action(&intent);
            let raw = pane.engine().dispatch_with_meta(intent, meta).await?;
            pane.decision_from(&raw)?
        };
        #[cfg(not(feature = "ui-smoke"))]
        let decision = pane.dispatch_decision(intent).await?;
        serde_json::to_string(&decision).map_err(UiFfiError::serialization)
    }

    // =========================================================================
    // Topology Reconciliation, Cross-Session Helpers & Scoped Revocation
    // =========================================================================

    /// Reconcile child pane `SessionGroup`s against `WorkspaceSnapshot`, spawning live
    /// View / Media / Inspector sessions + declarative R2 bridges and draining retired panes.
    pub async fn reconcile_panes_json(&self) -> Result<String, UiFfiError> {
        self.reconcile_with(
            |id| async move { self.app_coordinator.resolve_view_for_host(&id).await },
        )
        .await
    }

    /// Sink 3: Resolve authoritative Work rating OCC context across hydrated Inspector and View panes.
    pub fn resolve_work_rating_context_json(
        &self,
        work_id: String,
    ) -> Result<Option<String>, UiFfiError> {
        match self.inner.resolve_work_rating_context(&work_id) {
            Some(ctx) => serde_json::to_string(&ctx)
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    /// Sink 2: Route `View -> Workspace -> MediaStage` sequence opening inside Rust with
    /// strictly one backend media open (zero duplicate `WorkspaceWork::OpenMediaInPane`).
    pub async fn open_media_from_view_json(
        &self,
        tab_id: String,
        view_pane_id: String,
        target_json: String,
    ) -> Result<Option<String>, UiFfiError> {
        if self.is_closing() {
            return Err(UiFfiError::Closed);
        }
        let target: MediaOpenTarget =
            serde_json::from_str(&target_json).map_err(UiFfiError::invalid_json)?;
        Ok(self
            .inner
            .open_media_from_view(tab_id, view_pane_id, target)
            .await?)
    }

    /// Sink 4: Trigger out-of-lock R4 `Calls` scoped revocation for a logical source label.
    pub fn revoke_scoped_source(&self, source_label: String) -> Result<u32, UiFfiError> {
        let summary = self
            .inner
            .revoke_scoped_source(scoped_source_id(&source_label))?;
        let total = summary
            .revoked_tasks
            .len()
            .saturating_add(summary.revoked_subscriptions.len());
        Ok(u32::try_from(total).unwrap_or(u32::MAX))
    }

    // =========================================================================
    // Pure Cross-Platform Presentation Helpers (`trove_ui::presentation`)
    // =========================================================================

    pub fn presentation_humanize_action_label_json(
        &self,
        action_key: String,
    ) -> Result<String, UiFfiError> {
        serde_json::to_string(&presentation::humanize_action_label(&action_key))
            .map_err(UiFfiError::serialization)
    }

    pub fn presentation_humanize_field_label_json(
        &self,
        field_key: String,
    ) -> Result<String, UiFfiError> {
        serde_json::to_string(&presentation::humanize_field_label(&field_key))
            .map_err(UiFfiError::serialization)
    }

    pub fn presentation_humanize_status_label(&self, status_key: String) -> String {
        presentation::humanize_status_label(&status_key).to_owned()
    }

    pub fn presentation_humanize_rating_disabled_reason(&self, reason_code: String) -> String {
        presentation::humanize_rating_disabled_reason(&reason_code).to_owned()
    }

    pub fn presentation_format_rating100_label(&self, rating100: Option<i64>) -> String {
        presentation::format_rating100_label(rating100)
    }

    pub fn presentation_sanitize_display_text(&self, raw: String) -> String {
        presentation::sanitize_display_text(&raw)
    }

    pub fn presentation_format_undo_summary_json(
        &self,
        action_key: String,
        work_title: Option<String>,
        new_rating100: Option<i64>,
    ) -> Result<String, UiFfiError> {
        let summary =
            presentation::format_undo_summary(&action_key, work_title.as_deref(), new_rating100);
        serde_json::to_string(&summary).map_err(UiFfiError::serialization)
    }

    pub fn presentation_format_conflict_summary_json(
        &self,
        entity_title: Option<String>,
        reason: String,
    ) -> Result<String, UiFfiError> {
        let summary = presentation::format_conflict_summary(entity_title.as_deref(), &reason);
        serde_json::to_string(&summary).map_err(UiFfiError::serialization)
    }

    pub fn presentation_fit_list_columns_json(
        &self,
        request_json: String,
    ) -> Result<String, UiFfiError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct FitRequest {
            budget: presentation::ColumnWidthBudget,
            columns: Vec<presentation::ColumnSpec>,
            #[serde(default)]
            saved_widths: BTreeMap<String, f64>,
        }
        let req: FitRequest =
            serde_json::from_str(&request_json).map_err(UiFfiError::invalid_json)?;
        let res = presentation::fit_list_columns_with_budget(
            &req.budget,
            &req.columns,
            &req.saved_widths,
        );
        serde_json::to_string(&res).map_err(UiFfiError::serialization)
    }

    pub fn presentation_normalize_list_column_preferences_json(
        &self,
        prefs_json: String,
        allowed_fields: Option<Vec<String>>,
    ) -> Result<String, UiFfiError> {
        let prefs: ListColumnPreferences =
            serde_json::from_str(&prefs_json).map_err(UiFfiError::invalid_json)?;
        let normalized =
            presentation::normalize_list_column_preferences(&prefs, allowed_fields.as_deref());
        serde_json::to_string(&normalized).map_err(UiFfiError::serialization)
    }

    pub fn presentation_merge_visible_column_edits_json(
        &self,
        base_prefs_json: String,
        visible_order: Vec<String>,
        resized_widths_json: String,
    ) -> Result<String, UiFfiError> {
        let base: ListColumnPreferences =
            serde_json::from_str(&base_prefs_json).map_err(UiFfiError::invalid_json)?;
        let resized: BTreeMap<String, f64> =
            serde_json::from_str(&resized_widths_json).map_err(UiFfiError::invalid_json)?;
        let merged = presentation::merge_visible_column_edits(&base, &visible_order, &resized);
        serde_json::to_string(&merged).map_err(UiFfiError::serialization)
    }

    pub fn presentation_should_fetch_next_page(
        &self,
        loaded_count: u32,
        total_hint: Option<u64>,
        viewport_end_index: u32,
        prefetch_threshold: u32,
        in_flight: bool,
        has_more: bool,
    ) -> bool {
        presentation::should_fetch_next_page(
            loaded_count as usize,
            total_hint,
            viewport_end_index as usize,
            prefetch_threshold as usize,
            in_flight,
            has_more,
        )
    }

    pub fn presentation_should_fetch_prev_page(
        &self,
        viewport_start_index: u32,
        prefetch_threshold: u32,
        in_flight: bool,
        has_previous: bool,
    ) -> bool {
        presentation::should_fetch_prev_page(
            viewport_start_index as usize,
            prefetch_threshold as usize,
            in_flight,
            has_previous,
        )
    }

    pub fn presentation_plan_bounded_directory_restore_json(
        &self,
        target_segments: Vec<String>,
        max_depth: u32,
    ) -> Result<String, UiFfiError> {
        let plan =
            presentation::plan_bounded_directory_restore(&target_segments, max_depth as usize);
        serde_json::to_string(&plan).map_err(UiFfiError::serialization)
    }

    pub fn presentation_quick_filter_chips_json(
        &self,
        source_kind_json: Option<String>,
    ) -> Result<String, UiFfiError> {
        let chips = match source_kind_json {
            Some(raw) if !raw.trim().is_empty() => {
                let kind: ViewSourceKind =
                    serde_json::from_str(&raw).map_err(UiFfiError::invalid_json)?;
                presentation::quick_filter_chips_for_source(kind)
            }
            _ => presentation::default_quick_filter_chips(),
        };
        serde_json::to_string(&chips).map_err(UiFfiError::serialization)
    }

    pub fn presentation_apply_quick_filters_json(
        &self,
        base_spec_json: String,
        active_chip_ids: Vec<String>,
        save_as_title: Option<String>,
        now_ms: Option<i64>,
    ) -> Result<String, UiFfiError> {
        let base: ViewSpec =
            serde_json::from_str(&base_spec_json).map_err(UiFfiError::invalid_json)?;
        let spec = match now_ms {
            Some(ts) => presentation::apply_quick_filters_to_view_spec_at(
                &base,
                &active_chip_ids,
                save_as_title.as_deref(),
                ts,
            ),
            None => presentation::apply_quick_filters_to_view_spec(
                &base,
                &active_chip_ids,
                save_as_title.as_deref(),
            ),
        };
        serde_json::to_string(&spec).map_err(UiFfiError::serialization)
    }

    pub fn presentation_media_stage_controls_json(
        &self,
        media_kind_json: String,
        is_fullscreen: bool,
        can_rate: bool,
    ) -> Result<String, UiFfiError> {
        let kind: MediaItemKind =
            serde_json::from_str(&media_kind_json).map_err(UiFfiError::invalid_json)?;
        let spec = presentation::media_stage_controls_for_kind(kind, is_fullscreen, can_rate);
        serde_json::to_string(&spec).map_err(UiFfiError::serialization)
    }

    pub fn presentation_freeze_rating_target_json(
        &self,
        request_json: String,
    ) -> Result<String, UiFfiError> {
        let req: presentation::RatingTargetFreezeRequest =
            serde_json::from_str(&request_json).map_err(UiFfiError::invalid_json)?;
        let frozen = presentation::freeze_rating_target(&req)?;
        serde_json::to_string(&frozen).map_err(UiFfiError::serialization)
    }

    pub fn presentation_build_command_palette_json(
        &self,
        context_json: String,
        query: String,
    ) -> Result<String, UiFfiError> {
        let ctx: presentation::CommandPaletteContext =
            serde_json::from_str(&context_json).map_err(UiFfiError::invalid_json)?;
        let entries = presentation::build_command_palette(&ctx, &query);
        serde_json::to_string(&entries).map_err(UiFfiError::serialization)
    }

    // =========================================================================
    // Unidirectional Close & Drain (`Active -> Closing -> CloseBarrier -> Closed`)
    // =========================================================================

    /// Ordered unidirectional shutdown via R2 `CloseBarrier`:
    /// 1. Stop accepting new business inputs immediately (keeping completion/ack/observation open).
    /// 2. Transition `CoordinatorRootRegistry` `Active -> Closing` strictly once using THIS
    ///    handle's immutable `CoordinatorCloseHook`.
    /// 3. Drain child media 5-phase close, view/inspector panes, thumbnail two-phase acks,
    ///    action center journal flush, workspace persistence + drain, and connection.
    /// 4. Revoke all publishers/streams & clean up adjacent/media handles.
    /// 5. Transition `CoordinatorRootRegistry` `Closing -> Closed` ONLY after drain finishes.
    pub async fn close(&self) -> UiCloseReport {
        self.drain.close().await
    }
}

impl TroveUiCoordinatorHandle {
    fn reject_host_drain_settlement(
        &self,
        task_id: rust_state::TaskId,
        reply: &WorkspaceReply,
    ) -> Result<(), UiFfiError> {
        if matches!(
            reply,
            WorkspaceReply::TabDrained { .. } | WorkspaceReply::AllSessionsDrained
        ) {
            return Err(UiFfiError::PermissionDenied {
                message: "coordinator-owned drain replies cannot be settled by host".into(),
            });
        }
        if self
            .workspace
            .engine()
            .pending()
            .work
            .get(&task_id)
            .is_some_and(|w| {
                matches!(
                    w,
                    WorkspaceWork::DrainTabResources { .. }
                        | WorkspaceWork::DrainAllSessions { .. }
                )
            })
        {
            return Err(UiFfiError::PermissionDenied {
                message: "coordinator-owned drain work cannot be settled by host".into(),
            });
        }
        Ok(())
    }
}

impl Drop for TroveUiCoordinatorHandle {
    fn drop(&mut self) {
        self.drain.trigger_close_non_blocking();
    }
}

impl ClosableSession for TroveUiCoordinatorHandle {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

#[cfg(all(test, unix, not(target_os = "tvos")))]
mod reconcile_tests {
    use super::*;
    use crate::TroveUiApp;
    use serde_json::{Value, json};
    use trove_ui::PaneId;

    #[test]
    fn reused_player_must_acknowledge_even_the_last_synced_zero_frame() {
        let mut stage = Store::new(MediaStageSession::new("player"));
        let first = stage.send(MediaStageIntent::OpenTarget {
            target: MediaOpenTarget {
                session_id: "source".into(),
                query_generation: 1,
                title: "Media".into(),
                row_id: "row".into(),
                work_id: None,
                artifact_id: None,
                binding_id: None,
                file_id: "file".into(),
                expected_hash: "hash".into(),
                expected_size: 1,
                alias_occurrence: None,
                media_kind: MediaItemKind::Video,
            },
        });
        let signature = SyncedStageSignature {
            tab_id: "split".into(),
            media_generation: first.view.media_generation,
            binding: trove_ui::MediaPaneBinding::from(first.view.current_target.as_ref().unwrap()),
            is_playing: false,
            position_ms: 0,
            restore_pending: false,
            position_is_explicit: false,
        };
        let mut pane = MediaPaneState::paused(signature.binding.clone());
        assert!(!signature.already_synced(&pane, None));
        pane.stage_generation = signature.media_generation;
        assert!(signature.already_synced(&pane, None));
        pane.binding.as_mut().unwrap().title = "Renamed".into();
        assert!(signature.already_synced(&pane, None));
        let retry = SyncedStageSignature {
            media_generation: stage
                .send(MediaStageIntent::RetryCurrent)
                .view
                .media_generation,
            ..signature.clone()
        };
        assert!(!retry.already_synced(&pane, Some(&signature)));
        pane.awaiting_stage_open = true;
        assert!(!signature.already_synced(&pane, None));
        assert!(!signature.already_synced(&pane, Some(&signature)));

        // Another producer confirmed the replacement before the bridge saw it.
        // Navigating back to the previous signature is a real item change.
        pane.awaiting_stage_open = false;
        pane.binding.as_mut().unwrap().file_id = "replacement".into();
        assert!(!signature.already_synced(&pane, Some(&signature)));
    }

    struct Host {
        coordinator: Arc<TroveUiCoordinatorHandle>,
        app: Arc<TroveUiApp>,
        library: Arc<TroveLibrary>,
        _dir: tempfile::TempDir,
    }

    impl Host {
        async fn open() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let library = TroveLibrary::initialize_local(
                dir.path().join("host").display().to_string(),
                "default".into(),
            )
            .await
            .unwrap();
            let app = TroveUiApp::from_library(library.clone(), "phone".into(), None).unwrap();
            let coordinator = app.open_coordinator(None, None).await.unwrap();
            coordinator.reconcile_panes_json().await.unwrap();
            Self {
                coordinator,
                app,
                library,
                _dir: dir,
            }
        }

        async fn add(&self, tab: &str, view: &str) -> PaneId {
            let c = &self.coordinator;
            c.dispatch_workspace_json(
                json!({"kind":"add_view_tab","tab_id":tab,"view_id":view,
                       "title":tab,"layout":"list","select":true})
                .to_string(),
            )
            .await
            .unwrap();
            let mut ids = Vec::new();
            c.inner.workspace().snapshot().unwrap().view.tabs[tab]
                .root
                .collect_pane_ids(&mut ids);
            assert_eq!(ids.len(), 1);
            ids.pop().unwrap()
        }

        async fn close(self) {
            let _ = self.coordinator.close().await;
            let _ = self.app.close().await;
            assert!(self.library.close().await.media_drained);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_inserted_during_resolution_stays_empty_until_bound() {
        let host = Host::open().await;
        let c = &host.coordinator;
        host.add("trigger", "native").await;
        let late = OnceLock::new();
        let (slot, source) = (&late, &host);
        c.reconcile_with(|id| async move {
            slot.set(source.add("late", "batch:run-1").await).unwrap();
            c.app_coordinator.resolve_view_for_host(&id).await
        })
        .await
        .unwrap();
        let pane = late.into_inner().unwrap();
        let snap = || -> Value {
            serde_json::from_str(&c.view_snapshot_json(pane.clone()).unwrap()).unwrap()
        };
        let initial = snap();
        assert_eq!(initial["view_id"], "batch:run-1");
        assert_eq!(initial["rows"], json!([]));
        assert!(initial["batch_context"].is_null());
        c.dispatch_view_json(
            pane.clone(),
            json!({"kind":"request_page",
            "direction":{"direction":"initial"}})
            .to_string(),
        )
        .await
        .unwrap();
        assert_eq!(snap()["generation"], initial["generation"]);
        let work = "00000000-0000-4000-8000-000000000001";
        c.dispatch_view_json(
            pane.clone(),
            json!({"kind":"set_batch_context",
                "context":{"run_command_id":"run-1","work_ids":[work],"has_pending_sync":false}
            })
            .to_string(),
        )
        .await
        .unwrap();
        assert_eq!(snap()["batch_context"]["work_ids"], json!([work]));
        assert_ne!(snap()["generation"], initial["generation"]);
        assert!(c.close().await.clean);
        host.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn view_inserted_during_resolution_binds_and_closes_cleanly() {
        let host = Host::open().await;
        let c = &host.coordinator;
        let trigger = host.add("trigger", "native").await;
        let late = OnceLock::new();
        let (slot, source) = (&late, &host);
        let first = c
            .reconcile_with(|id| async move {
                if id == "native" {
                    slot.set(source.add("late", "recent-imports").await)
                        .unwrap();
                }
                c.app_coordinator.resolve_view_for_host(&id).await
            })
            .await
            .unwrap();
        let first: trove_ui::PaneReconcileSummary = serde_json::from_str(&first).unwrap();
        let pane = late.into_inner().unwrap();
        assert_eq!(first.spawned_view_panes, [trigger]);
        assert!(!c.inner.view_panes().contains(&pane));
        let second: trove_ui::PaneReconcileSummary =
            serde_json::from_str(&c.reconcile_panes_json().await.unwrap()).unwrap();
        assert_eq!(second.spawned_view_panes, std::slice::from_ref(&pane));
        assert!(second.retirement_errors.is_empty());
        let snapshot: Value = serde_json::from_str(&c.view_snapshot_json(pane).unwrap()).unwrap();
        assert_eq!(snapshot["view_id"], "recent_imports");
        let close = c.close().await;
        assert!(close.clean, "{:?}", close.errors);
        assert!(first.retirement_errors.is_empty());
        host.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conflicting_view_does_not_block_other_panes() {
        let host = Host::open().await;
        let c = &host.coordinator;
        let old = host.add("old", "native").await;
        c.reconcile_panes_json().await.unwrap();
        c.dispatch_workspace_json(json!({"kind":"close_tab","tab_id":"old"}).to_string())
            .await
            .unwrap();
        let id = "00000000-0000-4000-8000-000000000002";
        let failed = host.add("conflict", id).await;
        let pending = host.add("pending", "batch:run-2").await;
        let summary = c
            .reconcile_with(|view| async move {
                assert_eq!(view, id);
                Err(UiFfiError::Conflict {
                    message: "definition changed".into(),
                })
            })
            .await
            .unwrap();
        let summary: Value = serde_json::from_str(&summary).unwrap();
        assert_eq!(summary["retired_view_panes"], json!([old]));
        assert_eq!(summary["spawned_view_panes"], json!([pending]));
        assert!(c.inner.view_panes().get(&failed).is_none());
        assert!(c.inner.view_panes().get(&old).is_none());
        assert!(c.inner.view_panes().get(&pending).is_some());
        let errors = summary["retirement_errors"].as_array().unwrap();
        assert_eq!(errors.len(), 1);
        let error = errors[0].as_str().unwrap();
        assert!(error.contains(&failed) && error.contains("definition changed"));
        let changed = c
            .reconcile_with(|_| async {
                Err(UiFfiError::VersionChanged {
                    message: "revision advanced".into(),
                })
            })
            .await
            .unwrap();
        let changed: Value = serde_json::from_str(&changed).unwrap();
        let error = changed["retirement_errors"][0].as_str().unwrap();
        assert!(error.contains(&failed) && error.contains("revision advanced"));
        assert!(c.inner.view_panes().get(&pending).is_some());
        assert!(matches!(
            c.reconcile_with(|_| async {
                Err(UiFfiError::PermissionDenied {
                    message: "denied".into(),
                })
            })
            .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            c.reconcile_with(|_| async { Err(UiFfiError::Closed) })
                .await,
            Err(UiFfiError::Closed)
        ));
        let close = c.close().await;
        assert!(!close.clean);
        for message in ["definition changed", "revision advanced"] {
            assert!(close.errors.iter().any(|err| err.contains(message)));
        }
        host.close().await;
    }
}
