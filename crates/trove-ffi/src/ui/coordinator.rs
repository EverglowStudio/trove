//! UniFFI handle over `trove_ui::TroveUiCoordinator`, bringing R2 multi-session
//! supervision (`SessionGroup`, `CloseBarrier`, declarative `RouteTable` / `Bridge`),
//! R3 thumbnail host-work batching, and R4 debounce + out-of-lock `Calls` revocation
//! directly to Apple, Electron, and Web hosts.

use super::{
    ActiveStageMedia, AppCoordinator, AppJournalCommandStore, ClosableSession,
    MEDIA_READ_DRAIN_TIMEOUT, UiCloseReport, UiFfiError, UiRowFrame, UiTaskRef, adjacent,
    enforce_action_intent_permissions, execute_action_work_with_journal_checkpoint,
    map_library_error_to_stage_error, map_media_error_to_stage_error, media_host_generation,
    receipts::Directives,
    rows, serialize_media_stage_snapshot,
    session::{PendingWorkSnapshotWire, format_pending_update_event},
    workspace_store::WorkspaceStore,
};
use crate::{
    MediaCommand,
    library::{TroveLibrary, TroveLibraryMedia},
};
use futures::{StreamExt, stream};
use rust_runtime::{BoxFuture, BoxStream};
use rust_state::{
    ActorError, BarrierReport, Engine, MonotonicClock, Store, WorkClassification, drive_debounce,
};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex, OnceLock},
};
use trove_core::{
    library::{
        Library,
        views::{
            ViewSpec,
            presets::{AppBuiltinMountRefs, app_builtin_views_with_refs},
        },
    },
    scoped_calls::scoped_source_id,
};
use trove_ui::{
    ActionCategory, ActionCenter, ActionIntent, Capabilities, CommandPersistenceStore,
    ConnectionIntent, ConnectionReply, ConnectionSession, InspectorIntent, InspectorSession,
    MediaOpenTarget, MediaStageClosePhase, MediaStageError, MediaStageErrorKind, MediaStageIntent,
    MediaStageReply, MediaStageSession, MediaStageWork, PaneId, PaneKind, ResourceBudget,
    ThumbnailDerivationKind, ThumbnailIntent, ThumbnailPixelTier, ThumbnailReply,
    ThumbnailWindowSession, ThumbnailWork, TroveUiCoordinator, UiError, UiErrorCode, ViewIntent,
    ViewReference, ViewReply, ViewSession, ViewWork, WorkspaceIntent, WorkspaceReply,
    WorkspaceSession, WorkspaceSnapshot, WorkspaceWork, canonical_category_for_action_key,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, execute_connection_work, execute_inspector_work,
        execute_view_work,
    },
};

const COORD_EVENT_CAPACITY: usize = 256;
const COORD_THUMBNAIL_CAPACITY: usize = 512;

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

struct CoordMediaPaneMeta {
    session_id: Arc<str>,
    owner_id: u64,
    active_media: ActiveStageMedia,
}

/// UniFFI handle over Rust's unified [`TroveUiCoordinator`] (Sinks 1–5, 8, 9a).
///
/// Hosts subscribe to coordinator snapshots, mount/unmount only the published active
/// pane IDs, report per-pane visible thumbnail index ranges, settle real host media-stage
/// directives, and await one ordered `close()` barrier without maintaining parallel pane
/// lifecycles or routing glue.
#[derive(uniffi::Object)]
pub struct TroveUiCoordinatorHandle {
    inner: Arc<TroveUiCoordinator>,
    library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    app_coordinator: Arc<AppCoordinator>,
    workspace_store: Arc<WorkspaceStore>,
    workspace_persist_errors: Arc<Mutex<Vec<String>>>,
    thumb_session_id: Arc<str>,
    thumb_owner: u64,
    media_meta: Arc<Mutex<BTreeMap<PaneId, CoordMediaPaneMeta>>>,
    close_once: Arc<OnceLock<rust_runtime::SharedTask<UiCloseReport>>>,
    #[cfg(feature = "ui-smoke")]
    pub(super) smoke_generation: Arc<futures::lock::Mutex<Option<u64>>>,
}

impl TroveUiCoordinatorHandle {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start(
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
        let events = NonZeroUsize::new(COORD_EVENT_CAPACITY).unwrap();
        let thumb_cap = NonZeroUsize::new(COORD_THUMBNAIL_CAPACITY).unwrap();

        // 1. Connection engine with live route/capability verification.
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
        let connection = Arc::new(Engine::from_store(conn_store)?.events(events).start(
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
        )?);

        // 2. Workspace engine with R4 MonotonicClock debounce + atomic file persistence.
        let ws_clock = MonotonicClock::default();
        let drv_clock = ws_clock.clone();
        let drv_store_path = store_path;
        let drv_writer = workspace_store.clone();
        let workspace_persist_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let drv_persist_errors = workspace_persist_errors.clone();
        let workspace = Arc::new(
            Engine::builder(initial_workspace)
                .clock(ws_clock)
                .events(events)
                .start(move |_id, work, cancel| {
                    let clock = drv_clock.clone();
                    let path = drv_store_path.clone();
                    let writer = drv_writer.clone();
                    let persist_errors = drv_persist_errors.clone();
                    let revision = matches!(work, WorkspaceWork::PersistWorkspace { .. })
                        .then(|| writer.issue());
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
                                    // P0-10: NEVER report Persisted after a workspace disk failure!
                                    persist_errors
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push(message.clone());
                                    return Ok(WorkspaceReply::PersistFailed { error: message });
                                }
                                Ok(WorkspaceReply::Persisted)
                            }
                            WorkspaceWork::DrainTabResources { tab_id, .. } => {
                                Ok(WorkspaceReply::TabDrained { tab_id })
                            }
                            WorkspaceWork::DrainAllSessions { .. } => {
                                Ok(WorkspaceReply::AllSessionsDrained)
                            }
                            other @ (WorkspaceWork::CloneViewSession { .. }
                            | WorkspaceWork::OpenMediaInPane { .. }
                            | WorkspaceWork::PauseMediaPane { .. }
                            | WorkspaceWork::ResumeMediaPane { .. }
                            | WorkspaceWork::MuteAudioPane { .. }
                            | WorkspaceWork::ApplyAudioState { .. }
                            | WorkspaceWork::StopAudioTrack { .. }) => {
                                let (kind, target) = other
                                    .directive()
                                    .expect("workspace host directive must map to DirectiveKind");
                                Ok(WorkspaceReply::DirectiveCompleted {
                                    kind,
                                    target: target.to_owned(),
                                    error: None,
                                })
                            }
                        }
                    }
                })?,
        );

        // 3. ActionCenter engine with FAIL-CLOSED journal restore, authoritative write ceilings,
        //    and durable pre-dispatch checkpointing before every mutation (P0-3, P0-8, P0-9).
        let persisted = command_store.load_unresolved()?;
        let mut ac_store = Store::new(ActionCenter::from_persisted(persisted));
        if app_coordinator.read_only_ceiling() {
            let _ = ac_store.dispatch(rust_state::Input::Send(ActionIntent::SetReadOnlyCeiling {
                read_only: true,
            }));
        }
        let act_lib = core_library.clone();
        let act_store = command_store;
        let act_app = app_coordinator.clone();
        // Bind the driver to this engine even when a standalone ActionCenter is also open.
        let owner = Arc::new(OnceLock::<std::sync::Weak<Engine<ActionCenter>>>::new());
        let driver_owner = owner.clone();
        let action_center = Arc::new(Engine::from_store(ac_store)?.events(events).start(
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
        )?);
        owner.get_or_init(|| Arc::downgrade(&action_center));

        // 4. ThumbnailWindowSession engine with R3 classification + pending_log + batch ack.
        let thumb_uuid = uuid::Uuid::now_v7();
        let thumb_session_id: Arc<str> = thumb_uuid.to_string().into();
        let thumb_owner = thumb_uuid.as_u128() as u64;
        let thumbnails = Arc::new(
            Engine::builder(ThumbnailWindowSession::new(
                "coordinator",
                ResourceBudget::default(),
            ))
            .events(events)
            .external(
                thumb_owner,
                |work| {
                    Some(match work {
                        ThumbnailWork::DecodeThumbnail { generation, .. } => *generation,
                        ThumbnailWork::ReleaseLease { .. }
                        | ThumbnailWork::EvictCacheEntry { .. } => 1,
                    })
                },
                thumb_cap,
            )
            .classify_host_work(classify_thumbnail_work)
            .pending_log(events)
            .reserve_host(ThumbnailWindowSession::handoff_slots)
            .reserve_followups(ThumbnailWindowSession::reply_slots, |_| 0)
            .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })?,
        );

        let inner = TroveUiCoordinator::start(connection, workspace, action_center, thumbnails)?;

        Ok(Arc::new(Self {
            inner,
            library,
            core_library,
            app_coordinator,
            workspace_store,
            workspace_persist_errors,
            thumb_session_id,
            thumb_owner,
            media_meta: Arc::new(Mutex::new(BTreeMap::new())),
            close_once: Arc::default(),
            #[cfg(feature = "ui-smoke")]
            smoke_generation: Arc::default(),
        }))
    }

    #[cfg(feature = "ui-smoke")]
    pub(super) fn smoke_context(&self) -> (&Arc<TroveUiCoordinator>, &AppCoordinator, bool) {
        (
            &self.inner,
            &self.app_coordinator,
            self.close_once.get().is_some(),
        )
    }

    pub(super) async fn sync_live_permissions(&self) {
        let read_only = self.app_coordinator.read_only_ceiling();
        let can_write_views = self.app_coordinator.can_write_views() && !read_only;
        let capabilities = self.app_coordinator.capabilities();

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

    async fn reconcile_with<Fut>(
        &self,
        resolve: impl Fn(String) -> Fut,
    ) -> Result<String, UiFfiError>
    where
        Fut: Future<Output = Result<trove_ui::driver::ResolvedViewReference, UiFfiError>> + Send,
    {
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
        for (pane_id, view_id) in view_refs {
            if self.inner.view_panes().get(&pane_id).is_some() {
                continue;
            }
            let result = match resolve(view_id.clone()).await {
                Ok(resolved) => Ok((resolved.view_id, resolved.spec, resolved.definition_version)),
                Err(UiFfiError::NotFound { .. } | UiFfiError::InvalidInput { .. }) => {
                    Ok((view_id.clone(), Self::default_fallback_view_spec(), None))
                }
                // Definition races affect one pane. Authorization and shutdown still fail the call.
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
            .reconcile_panes(
                |pane_id, session_id, context| {
                    // Resolution can yield while the workspace inserts a batch. Use the
                    // context that produced the desired topology, never a default query.
                    if let Ok(ViewReference::Batch { run_command_id }) = context.view_reference() {
                        return self.spawn_view_engine(ViewSession::pending_batch(
                            session_id,
                            &run_command_id,
                        ));
                    }
                    let (_, result) = resolved_specs
                        .remove(pane_id)
                        .filter(|(requested, _)| requested == &context.view_id)
                        .ok_or_else(|| UiError::conflict("view changed during resolution"))?;
                    let (view_id, spec, version) = result?;
                    self.spawn_view_engine(
                        ViewSession::new(session_id, view_id, spec)
                            .with_definition_version(version),
                    )
                },
                |pane_id| self.spawn_media_engine(pane_id),
                |_pane_id| self.spawn_inspector_engine(),
            )
            .await?;

        // Clean up host metadata for retired media panes without blocking on unacknowledged readers.
        if !summary.retired_media_panes.is_empty() {
            let mut meta = self.media_meta.lock().unwrap_or_else(|e| e.into_inner());
            for pane_id in &summary.retired_media_panes {
                if let Some(entry) = meta.remove(pane_id)
                    && let Some((_, media)) = entry
                        .active_media
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                {
                    media.begin_close();
                }
            }
        }

        serde_json::to_string(&summary).map_err(UiFfiError::serialization)
    }

    fn spawn_view_engine(
        &self,
        initial: ViewSession,
    ) -> Result<Arc<Engine<ViewSession>>, trove_ui::UiError> {
        let events = NonZeroUsize::new(COORD_EVENT_CAPACITY).unwrap();
        let clock = MonotonicClock::default();
        let drv_clock = clock.clone();
        let lib = self.core_library.clone();
        let app_coord = self.app_coordinator.clone();
        let read_only = self.app_coordinator.read_only_ceiling();
        let initial = initial
            .with_read_only_ceiling(read_only)
            .with_write_views(self.app_coordinator.can_write_views() && !read_only);
        let engine = Engine::builder(initial)
            .clock(clock)
            .events(events)
            .start(move |_id, work, cancel| {
                let lib = lib.clone();
                let clock = drv_clock.clone();
                let coord = app_coord.clone();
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
                    Ok(execute_view_work(&lib, work).await)
                }
            })
            .map_err(|err| {
                trove_ui::UiError::new(
                    trove_ui::UiErrorCode::Internal,
                    format!("spawn view engine: {err:?}"),
                )
            })?;
        Ok(Arc::new(engine))
    }

    fn spawn_media_engine(
        &self,
        pane_id: &str,
    ) -> Result<Arc<Engine<MediaStageSession>>, trove_ui::UiError> {
        let events = NonZeroUsize::new(COORD_EVENT_CAPACITY).unwrap();
        let session_uuid = uuid::Uuid::now_v7();
        let session_id: Arc<str> = session_uuid.to_string().into();
        let owner_id = session_uuid.as_u128() as u64;
        let active_media: ActiveStageMedia = Arc::new(Mutex::new(None));
        let pending_playback: Arc<Mutex<Option<(u64, bool)>>> = Arc::new(Mutex::new(None));

        let drv_library = self.library.clone();
        let drv_media = active_media.clone();
        let drv_pending_playback = pending_playback.clone();

        let engine = Engine::builder(MediaStageSession::new(pane_id.to_owned()))
            .events(events)
            .external(owner_id, media_host_generation, events)
            .reserve_host(|_, _| 3)
            .reserve_followups(
                |_, reply| {
                    usize::from(matches!(
                        reply,
                        MediaStageReply::AudioStopped { .. }
                            | MediaStageReply::SurfacesReleased { .. }
                    ))
                },
                |work| usize::from(matches!(work, MediaStageWork::DrainReads { .. })),
            )
            .start(move |_id, work, cancel| {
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
                        // P1-12: Platform-owned directives are NEVER fabricated! Hosts observe
                        // them in `media_stage_snapshot_json` / `media_stage_pending_work_json`
                        // and settle them via `complete_media_stage_work_json`.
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
            })
            .map_err(|err| {
                trove_ui::UiError::new(
                    trove_ui::UiErrorCode::Internal,
                    format!("spawn media stage engine: {err:?}"),
                )
            })?;

        self.media_meta
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                pane_id.to_owned(),
                CoordMediaPaneMeta {
                    session_id,
                    owner_id,
                    active_media,
                },
            );
        Ok(Arc::new(engine))
    }

    fn spawn_inspector_engine(&self) -> Result<Arc<Engine<InspectorSession>>, trove_ui::UiError> {
        let events = NonZeroUsize::new(COORD_EVENT_CAPACITY).unwrap();
        let lib = self.core_library.clone();
        let app_coord = self.app_coordinator.clone();
        let engine = Engine::builder(InspectorSession::new())
            .events(events)
            .start(move |_id, work, _cancel| {
                let lib = lib.clone();
                let coord = app_coord.clone();
                async move {
                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        let trove_ui::InspectorWork::LoadDetail { generation, .. } = work;
                        return Ok(trove_ui::InspectorReply::LoadFailed { generation, error });
                    }
                    Ok(execute_inspector_work(&lib, work).await)
                }
            })
            .map_err(|err| {
                trove_ui::UiError::new(
                    trove_ui::UiErrorCode::Internal,
                    format!("spawn inspector engine: {err:?}"),
                )
            })?;
        Ok(Arc::new(engine))
    }

    fn media_pane_meta(&self, pane_id: &str) -> Result<(Arc<str>, u64), UiFfiError> {
        self.media_meta
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(pane_id)
            .map(|meta| (Arc::clone(&meta.session_id), meta.owner_id))
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("media pane `{pane_id}` is not active"),
            })
    }
}

#[uniffi::export]
impl TroveUiCoordinatorHandle {
    /// Return the coordinator topology snapshot JSON (`CoordinatorSnapshot`).
    pub fn snapshot_json(&self) -> Result<String, UiFfiError> {
        let snap = self.inner.snapshot()?;
        serde_json::to_string(&snap).map_err(UiFfiError::serialization)
    }

    /// Stream coordinator topology snapshots (`CoordinatorSnapshot` JSON) starting with
    /// the current snapshot and updating on every workspace topology transition.
    pub fn states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        let inner = Arc::clone(&self.inner);
        let initial = self.snapshot_json();
        let updates = self
            .inner
            .workspace()
            .updates()
            .map(move |item| match item {
                Ok(_) => {
                    let snap = inner.snapshot().map_err(UiFfiError::from)?;
                    serde_json::to_string(&snap).map_err(UiFfiError::serialization)
                }
                Err(_) => Err(UiFfiError::Closed),
            });
        Box::pin(stream::once(async move { initial }).chain(updates))
    }

    pub fn workspace_snapshot_json(&self) -> Result<String, UiFfiError> {
        let view: WorkspaceSnapshot = self
            .inner
            .workspace()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
    }

    pub fn workspace_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        let initial = self.workspace_snapshot_json();
        let updates = self.inner.workspace().updates().map(|item| match item {
            Ok(pub_snap) => {
                serde_json::to_string(&pub_snap.view).map_err(UiFfiError::serialization)
            }
            Err(_) => Err(UiFfiError::Closed),
        });
        Box::pin(stream::once(async move { initial }).chain(updates))
    }

    pub fn connection_snapshot_json(&self) -> Result<String, UiFfiError> {
        let view = self
            .inner
            .connection()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
    }

    pub fn connection_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        let initial = self.connection_snapshot_json();
        let updates = self.inner.connection().updates().map(|item| match item {
            Ok(pub_snap) => {
                serde_json::to_string(&pub_snap.view).map_err(UiFfiError::serialization)
            }
            Err(_) => Err(UiFfiError::Closed),
        });
        Box::pin(stream::once(async move { initial }).chain(updates))
    }

    pub fn action_center_snapshot_json(&self) -> Result<String, UiFfiError> {
        let view = self
            .inner
            .action_center()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
    }

    pub fn action_center_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        let initial = self.action_center_snapshot_json();
        let updates = self.inner.action_center().updates().map(|item| match item {
            Ok(pub_snap) => {
                serde_json::to_string(&pub_snap.view).map_err(UiFfiError::serialization)
            }
            Err(_) => Err(UiFfiError::Closed),
        });
        Box::pin(stream::once(async move { initial }).chain(updates))
    }

    pub fn thumbnails_snapshot_json(&self) -> Result<String, UiFfiError> {
        let view = self
            .inner
            .thumbnails()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        let pending = self.inner.thumbnails().pending();
        super::serialize_thumbnail_window_snapshot(
            &view,
            Directives {
                session: &self.thumb_session_id,
                pending: &pending,
            },
        )
        .map_err(UiFfiError::serialization)
    }

    pub fn thumbnails_states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        let engine = self.inner.thumbnails().clone();
        let thumb_session_id = Arc::clone(&self.thumb_session_id);
        let initial = self.thumbnails_snapshot_json();
        let updates = self
            .inner
            .thumbnails()
            .updates()
            .map(move |item| match item {
                Ok(pub_snap) => {
                    let pending = engine.pending();
                    super::serialize_thumbnail_window_snapshot(
                        &pub_snap.view,
                        Directives {
                            session: &thumb_session_id,
                            pending: &pending,
                        },
                    )
                    .map_err(UiFfiError::serialization)
                }
                Err(_) => Err(UiFfiError::Closed),
            });
        Box::pin(stream::once(async move { initial }).chain(updates))
    }

    pub fn view_snapshot_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        let engine = self
            .inner
            .view_panes()
            .get(&pane_id)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("view pane `{pane_id}` is not active"),
            })?;
        let view = engine.snapshot().ok_or(UiFfiError::Closed)?.view;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
    }

    pub fn view_states_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let engine = self
            .inner
            .view_panes()
            .get(&pane_id)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("view pane `{pane_id}` is not active"),
            })?;
        let initial = engine
            .snapshot()
            .ok_or(UiFfiError::Closed)
            .and_then(|p| serde_json::to_string(&p.view).map_err(UiFfiError::serialization));
        let updates = engine.updates().map(|item| match item {
            Ok(pub_snap) => {
                serde_json::to_string(&pub_snap.view).map_err(UiFfiError::serialization)
            }
            Err(_) => Err(UiFfiError::Closed),
        });
        Ok(Box::pin(
            stream::once(async move { initial }).chain(updates),
        ))
    }

    /// Stream R1 zero-clone typed incremental `UiRowFrame` patches for an active coordinator
    /// view pane (enabling thin Swift/Electron/Web hosts to consume coordinator views directly).
    pub fn view_row_updates(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<UiRowFrame, UiFfiError>>, UiFfiError> {
        let engine = self
            .inner
            .view_panes()
            .get(&pane_id)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("view pane `{pane_id}` is not active"),
            })?;
        let first_snap = engine.snapshot().ok_or(UiFfiError::Closed)?;
        let first_meta = rows::FrameMeta {
            sequence: first_snap.revision,
            revision: first_snap.revision,
            view_revision: first_snap.revision,
            pending_revision: 0,
            event_cursor: 0,
            generation: first_snap.view.generation,
        };
        let first_frame =
            rows::Frame::from_typed_view(first_meta, &first_snap.view, &pane_id, None)?;
        let first_wire = first_frame.read(&pane_id, None);
        let first_rev = first_snap.revision;
        let updates = engine.updates();
        let pane_arc: Arc<str> = Arc::from(pane_id.as_str());
        let tail = stream::unfold(
            (updates, pane_arc, Some(first_frame), Some(first_rev)),
            |(mut updates, session, prev_frame, cursor)| async move {
                let item = updates.next().await?;
                match item {
                    Ok(pub_snap) => {
                        let meta = rows::FrameMeta {
                            sequence: pub_snap.revision,
                            revision: pub_snap.revision,
                            view_revision: pub_snap.revision,
                            pending_revision: 0,
                            event_cursor: 0,
                            generation: pub_snap.view.generation,
                        };
                        match rows::Frame::from_typed_view(
                            meta,
                            &pub_snap.view,
                            &session,
                            prev_frame.as_deref(),
                        ) {
                            Ok(frame) => {
                                let wire = frame.read(&session, cursor);
                                let next_cursor = Some(pub_snap.revision);
                                Some((Ok(wire), (updates, session, Some(frame), next_cursor)))
                            }
                            Err(err) => Some((Err(err), (updates, session, prev_frame, cursor))),
                        }
                    }
                    Err(_) => Some((
                        Err(UiFfiError::Closed),
                        (updates, session, prev_frame, cursor),
                    )),
                }
            },
        );
        Ok(Box::pin(
            stream::once(async move { Ok(first_wire) }).chain(tail),
        ))
    }

    /// Return `MediaStageSnapshot` JSON for an active coordinator media pane, including all
    /// Sink 8 fields and real unacknowledged host-owned `pending_work` directives (P1-12).
    pub fn media_stage_snapshot_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        let engine =
            self.inner
                .media_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("media pane `{pane_id}` is not active"),
                })?;
        let (session_id, _) = self.media_pane_meta(&pane_id)?;
        let view = engine.snapshot().ok_or(UiFfiError::Closed)?.view;
        let pending = engine.pending();
        serialize_media_stage_snapshot(
            &view,
            Directives {
                session: &session_id,
                pending: &pending,
            },
        )
        .map_err(UiFfiError::serialization)
    }

    pub fn media_stage_states_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let engine =
            self.inner
                .media_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("media pane `{pane_id}` is not active"),
                })?;
        let (session_id, _) = self.media_pane_meta(&pane_id)?;
        let initial = self.media_stage_snapshot_json(pane_id);
        let engine_for_pending = engine.clone();
        let updates = engine.updates().map(move |item| match item {
            Ok(pub_snap) => {
                let pending = engine_for_pending.pending();
                serialize_media_stage_snapshot(
                    &pub_snap.view,
                    Directives {
                        session: &session_id,
                        pending: &pending,
                    },
                )
                .map_err(UiFfiError::serialization)
            }
            Err(_) => Err(UiFfiError::Closed),
        });
        Ok(Box::pin(
            stream::once(async move { initial }).chain(updates),
        ))
    }

    /// Return the currently open Rust-backed `TroveLibraryMedia` handle for an active
    /// coordinator media pane so native/Web players can stream bytes through Rust.
    pub fn active_media_for_pane(&self, pane_id: String) -> Option<Arc<TroveLibraryMedia>> {
        let meta = self.media_meta.lock().unwrap_or_else(|e| e.into_inner());
        let entry = meta.get(&pane_id)?;
        entry
            .active_media
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(_, media)| Arc::clone(media))
    }

    /// Return all unacknowledged host-owned work directives (`SetPlayback`, `ApplyAudio`,
    /// `RetireNativeMedia`, `StopAudio`, `ReleaseSurfaces`, `AwaitBackendClose`) for an active
    /// coordinator media pane (P1-12).
    pub fn media_stage_pending_work_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        let engine =
            self.inner
                .media_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("media pane `{pane_id}` is not active"),
                })?;
        let (session_id, _) = self.media_pane_meta(&pane_id)?;
        let pending = engine.pending();
        serde_json::to_string(
            &Directives {
                session: &session_id,
                pending: &pending,
            }
            .items(),
        )
        .map_err(UiFfiError::serialization)
    }

    /// Complete and acknowledge a host-owned media-stage work task on a coordinator media pane
    /// (`AudioStopped`, `SurfacesReleased`, `BackendClosed`, etc., P1-12).
    pub async fn complete_media_stage_work_json(
        &self,
        pane_id: String,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let engine =
            self.inner
                .media_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("media pane `{pane_id}` is not active"),
                })?;
        let (session_id, owner_id) = self.media_pane_meta(&pane_id)?;
        let task_ref = task.resolve(&session_id, owner_id)?;
        let reply: MediaStageReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        let _ = engine.complete_and_acknowledge(task_ref, reply).await?;
        self.media_stage_snapshot_json(pane_id)
    }

    /// Explicitly acknowledge a host-owned media-stage work task on a coordinator media pane
    /// (idempotent if already settled via `complete_media_stage_work_json`).
    pub fn acknowledge_media_stage_work(
        &self,
        pane_id: String,
        task: UiTaskRef,
    ) -> Result<bool, UiFfiError> {
        let engine =
            self.inner
                .media_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("media pane `{pane_id}` is not active"),
                })?;
        let (session_id, owner_id) = self.media_pane_meta(&pane_id)?;
        let task_ref = task.resolve(&session_id, owner_id)?;
        Ok(engine.acknowledge(task_ref))
    }

    pub fn inspector_snapshot_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        let engine =
            self.inner
                .inspector_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("inspector pane `{pane_id}` is not active"),
                })?;
        let view = engine.snapshot().ok_or(UiFfiError::Closed)?.view;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
    }

    pub fn inspector_states_json(
        &self,
        pane_id: String,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let engine =
            self.inner
                .inspector_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("inspector pane `{pane_id}` is not active"),
                })?;
        let initial = engine
            .snapshot()
            .ok_or(UiFfiError::Closed)
            .and_then(|p| serde_json::to_string(&p.view).map_err(UiFfiError::serialization));
        let updates = engine.updates().map(|item| match item {
            Ok(pub_snap) => {
                serde_json::to_string(&pub_snap.view).map_err(UiFfiError::serialization)
            }
            Err(_) => Err(UiFfiError::Closed),
        });
        Ok(Box::pin(
            stream::once(async move { initial }).chain(updates),
        ))
    }

    /// Reconcile child pane `SessionGroup`s against `WorkspaceSnapshot`, spawning live
    /// View / Media / Inspector sessions + declarative R2 bridges and draining retired panes.
    pub async fn reconcile_panes_json(&self) -> Result<String, UiFfiError> {
        self.reconcile_with(
            |id| async move { self.app_coordinator.resolve_view_for_host(&id).await },
        )
        .await
    }

    pub async fn dispatch_workspace_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let intent: WorkspaceIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        #[cfg(feature = "ui-smoke")]
        {
            let meta = super::smoke_recording::workspace_action(&intent);
            let _ = self
                .inner
                .workspace()
                .dispatch_with_meta(intent, meta)
                .await?;
        }
        #[cfg(not(feature = "ui-smoke"))]
        let _ = self.inner.workspace().dispatch(intent).await?;
        self.workspace_snapshot_json()
    }

    pub async fn dispatch_connection_json(
        &self,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let mut intent: ConnectionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        // P0-3: Clamp caller-supplied capabilities against authoritative AppCoordinator ceiling.
        if let ConnectionIntent::UpdateCapabilities { capabilities } = &mut intent {
            *capabilities = clamp_capabilities(*capabilities, self.app_coordinator.capabilities());
        }
        let _ = self.inner.connection().dispatch(intent).await?;
        self.connection_snapshot_json()
    }

    pub async fn dispatch_action_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let mut intent: ActionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        // P0-3: Enforce authoritative AppCoordinator read-only, view-write, and management ceilings.
        enforce_action_intent_permissions(&mut intent, &self.app_coordinator)?;
        #[cfg(feature = "ui-smoke")]
        {
            let meta = super::smoke_recording::rating_action(&intent);
            let _ = self
                .inner
                .action_center()
                .dispatch_with_meta(intent, meta)
                .await?;
        }
        #[cfg(not(feature = "ui-smoke"))]
        let _ = self.inner.action_center().dispatch(intent).await?;
        self.action_center_snapshot_json()
    }

    pub async fn dispatch_view_json(
        &self,
        pane_id: String,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let engine = self
            .inner
            .view_panes()
            .get(&pane_id)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("view pane `{pane_id}` is not active"),
            })?;
        let mut intent: ViewIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        // P0-3: Enforce authoritative AppCoordinator read-only and view-write restrictions.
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
            _ => {}
        }
        #[cfg(feature = "ui-smoke")]
        {
            let meta = super::smoke_recording::view_action(&intent);
            let _ = engine.dispatch_with_meta(intent, meta).await?;
        }
        #[cfg(not(feature = "ui-smoke"))]
        let _ = engine.dispatch(intent).await?;
        self.view_snapshot_json(pane_id)
    }

    pub async fn dispatch_media_stage_json(
        &self,
        pane_id: String,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let engine =
            self.inner
                .media_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("media pane `{pane_id}` is not active"),
                })?;
        let intent: MediaStageIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        let _ = engine.dispatch(intent).await?;
        self.media_stage_snapshot_json(pane_id)
    }

    pub async fn dispatch_inspector_json(
        &self,
        pane_id: String,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let engine =
            self.inner
                .inspector_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("inspector pane `{pane_id}` is not active"),
                })?;
        let intent: InspectorIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        // P0-3: Block unauthorized write intents before they reach the Inspector -> ActionCenter bridge.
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
        {
            let meta = super::smoke_recording::inspector_action(&intent);
            let _ = engine.dispatch_with_meta(intent, meta).await?;
        }
        #[cfg(not(feature = "ui-smoke"))]
        let _ = engine.dispatch(intent).await?;
        self.inspector_snapshot_json(pane_id)
    }

    pub async fn dispatch_thumbnails_json(
        &self,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let intent: ThumbnailIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        let _ = self.inner.thumbnails().dispatch(intent).await?;
        self.thumbnails_snapshot_json()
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
        let pending = self.inner.thumbnails().pending();
        serde_json::to_string(
            &Directives {
                session: &self.thumb_session_id,
                pending: &pending,
            }
            .items(),
        )
        .map_err(UiFfiError::serialization)
    }

    pub fn thumbnails_pending_meta_json(&self) -> Result<String, UiFfiError> {
        let snap = self.inner.thumbnails().pending_meta();
        let wire = PendingWorkSnapshotWire::from_snapshot(&self.thumb_session_id, &snap);
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    pub fn thumbnails_pending_updates_json(
        &self,
    ) -> BoxStream<'static, Result<String, UiFfiError>> {
        let session = self.thumb_session_id.clone();
        Box::pin(
            self.inner
                .thumbnails()
                .pending_updates()
                .map(move |event| format_pending_update_event(&session, event)),
        )
    }

    /// Complete a thumbnail work task using R3 tiered `complete_and_acknowledge`.
    pub async fn complete_thumbnail_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let task_ref = task.resolve(&self.thumb_session_id, self.thumb_owner)?;
        let reply: ThumbnailReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        let _ = self
            .inner
            .thumbnails()
            .complete_and_acknowledge(task_ref, reply)
            .await?;
        self.thumbnails_snapshot_json()
    }

    /// Acknowledge a batch of two-phase thumbnail receipts (`ReleaseLease` / `EvictCacheEntry`)
    /// in one R3 `Engine::acknowledge_batch` call.
    pub fn acknowledge_thumbnail_batch(&self, tasks: Vec<UiTaskRef>) -> Result<u32, UiFfiError> {
        let mut resolved = Vec::with_capacity(tasks.len());
        for task in &tasks {
            resolved.push(task.resolve(&self.thumb_session_id, self.thumb_owner)?);
        }
        let acked = self.inner.thumbnails().acknowledge_batch(&resolved);
        Ok(u32::try_from(acked).unwrap_or(u32::MAX))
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

    /// Sink 2: Route `View -> Workspace -> MediaStage` sequence opening inside Rust.
    pub async fn open_media_from_view_json(
        &self,
        tab_id: String,
        view_pane_id: String,
        target_json: String,
    ) -> Result<Option<String>, UiFfiError> {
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

    /// Sink 1 + P0-10 + P1-11: Ordered topological close via R2 `CloseBarrier` with full
    /// domain cleanup intents, surfacing EVERY pane-retirement, media-ack, action-journal,
    /// and workspace disk persistence failure.
    pub async fn close(&self) -> UiCloseReport {
        let inner = self.inner.clone();
        let workspace_store = self.workspace_store.clone();
        let workspace_persist_errors = self.workspace_persist_errors.clone();
        let media_meta = self.media_meta.clone();
        #[cfg(feature = "ui-smoke")]
        let smoke_generation = self.smoke_generation.clone();
        let task = self.close_once.get_or_init(|| {
            rust_runtime::spawn(async move {
                #[cfg(feature = "ui-smoke")]
                let revoke_failed = {
                    let mut generation = smoke_generation.lock().await;
                    generation.take().is_some() && inner.revoke_flight_recording().await.is_err()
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
                // Clean up any leftover media handles safely without blocking on unacknowledged backends.
                let leftover_entries: Vec<(PaneId, CoordMediaPaneMeta)> = {
                    let mut map = media_meta.lock().unwrap_or_else(|e| e.into_inner());
                    std::mem::take(&mut *map).into_iter().collect()
                };
                for (pane_id, entry) in leftover_entries {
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
                report.clean = report.errors.is_empty();
                report
            })
            .shared()
        });
        match task.wait().await.business {
            Ok(report) => report,
            Err(err) => UiCloseReport {
                clean: false,
                errors: vec![err.to_string()],
            },
        }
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
            let coordinator = app.open_coordinator(None, None).unwrap();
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
        // Interleave a workspace change after the first snapshot, before resolution returns.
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
        host.close().await;
    }
}
