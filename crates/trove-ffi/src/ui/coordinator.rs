//! UniFFI handle over `trove_ui::TroveUiCoordinator`, bringing R2 multi-session
//! supervision (`SessionGroup`, `CloseBarrier`, declarative `RouteTable` / `Bridge`),
//! R3 thumbnail host-work batching, and R4 debounce + out-of-lock `Calls` revocation
//! directly to Apple, Electron, and Web hosts.

use super::{
    AppCoordinator, ClosableSession, UiCloseReport, UiFfiError, UiTaskRef,
    receipts::Directives,
    session::{PendingWorkSnapshotWire, format_pending_update_event},
    workspace_store::WorkspaceStore,
};
use futures::StreamExt;
use rust_runtime::{BoxFuture, BoxStream};
use rust_state::{
    ActorError, BarrierReport, Engine, MonotonicClock, Store, WorkClassification, drive_debounce,
};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, OnceLock},
};
use trove_core::{
    library::{
        ItemVersion, Library,
        views::{
            ViewSpec,
            presets::{AppBuiltinMountRefs, app_builtin_views_with_refs},
        },
    },
    scoped_calls::scoped_source_id,
};
use trove_ui::{
    ActionCenter, ActionIntent, CommandPersistenceStore, ConnectionIntent, ConnectionReply,
    ConnectionSession, InspectorIntent, InspectorSession, MediaOpenTarget, MediaStageIntent,
    MediaStageReply, MediaStageSession, MediaStageWork, PaneId, PaneKind, ResourceBudget,
    ThumbnailDerivationKind, ThumbnailIntent, ThumbnailPixelTier, ThumbnailReply,
    ThumbnailWindowSession, ThumbnailWork, TroveUiCoordinator, ViewIntent, ViewReply, ViewSession,
    ViewWork, WorkspaceIntent, WorkspaceReply, WorkspaceSession, WorkspaceSnapshot, WorkspaceWork,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, execute_action_work_with_store, execute_connection_work,
        execute_inspector_work, execute_view_work, resolve_view_reference,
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

/// UniFFI handle over Rust's unified [`TroveUiCoordinator`] (Sinks 1–5, 8, 9a).
///
/// Hosts subscribe to coordinator snapshots, mount/unmount only the published active
/// pane IDs, report per-pane visible thumbnail index ranges, and await one ordered
/// `close()` barrier without maintaining parallel pane lifecycles or routing glue.
#[derive(uniffi::Object)]
pub struct TroveUiCoordinatorHandle {
    inner: Arc<TroveUiCoordinator>,
    core_library: Arc<Library>,
    app_coordinator: Arc<AppCoordinator>,
    thumb_session_id: Arc<str>,
    thumb_owner: u64,
    close_once: Arc<OnceLock<rust_runtime::SharedTask<UiCloseReport>>>,
}

impl TroveUiCoordinatorHandle {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start(
        node_id: String,
        workspace_id: String,
        core_library: Arc<Library>,
        app_coordinator: Arc<AppCoordinator>,
        command_store: Arc<dyn CommandPersistenceStore>,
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
        let drv_writer = workspace_store;
        let workspace = Arc::new(
            Engine::builder(initial_workspace)
                .clock(ws_clock)
                .events(events)
                .start(move |_id, work, cancel| {
                    let clock = drv_clock.clone();
                    let path = drv_store_path.clone();
                    let writer = drv_writer.clone();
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
                                if let (Some(path), Some(revision)) = (path, revision) {
                                    let _ = writer.persist(revision, &path, &snapshot).await;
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

        // 3. ActionCenter engine with live Library mutation + persistence store.
        let act_lib = core_library.clone();
        let act_store = command_store.clone();
        let act_app = app_coordinator.clone();
        let initial_ac = match command_store.load_unresolved() {
            Ok(persisted) => ActionCenter::from_persisted(persisted),
            Err(_) => ActionCenter::new(),
        };
        let action_center = Arc::new(Engine::builder(initial_ac).events(events).start(
            move |_id, work, _cancel| {
                let lib = act_lib.clone();
                let store = act_store.clone();
                let coord = act_app.clone();
                async move {
                    if !matches!(work, trove_ui::ActionWork::PersistUnresolved { .. })
                        && let Err(error) = coord.verify_library_pairing_ui().await
                    {
                        return Ok(match work {
                            trove_ui::ActionWork::ExecuteCommand { command_id, .. }
                            | trove_ui::ActionWork::ExecuteWorkRating { command_id, .. } => {
                                trove_ui::ActionReply::Failed { command_id, error }
                            }
                            trove_ui::ActionWork::ReconcileCommand { command_id, .. } => {
                                trove_ui::ActionReply::Reconciled {
                                    command_id,
                                    outcome: super::classify_reconcile_precheck_error(error),
                                }
                            }
                            trove_ui::ActionWork::PersistUnresolved { .. } => unreachable!(),
                        });
                    }
                    Ok(execute_action_work_with_store(&lib, store.as_ref(), work).await)
                }
            },
        )?);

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
            core_library,
            app_coordinator,
            thumb_session_id,
            thumb_owner,
            close_once: Arc::default(),
        }))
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

    fn spawn_view_engine(
        &self,
        session_id: &str,
        view_id: String,
        spec: ViewSpec,
        definition_version: Option<ItemVersion>,
    ) -> Result<Arc<Engine<ViewSession>>, trove_ui::UiError> {
        let events = NonZeroUsize::new(COORD_EVENT_CAPACITY).unwrap();
        let clock = MonotonicClock::default();
        let drv_clock = clock.clone();
        let lib = self.core_library.clone();
        let app_coord = self.app_coordinator.clone();
        let initial = ViewSession::new(session_id.to_owned(), view_id, spec)
            .with_definition_version(definition_version)
            .with_read_only_ceiling(self.app_coordinator.read_only_ceiling())
            .with_write_views(self.app_coordinator.can_write_views());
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
        let engine = Engine::builder(MediaStageSession::new(pane_id.to_owned()))
            .events(events)
            .start(|_id, work, _cancel| async move {
                Ok(match work {
                    MediaStageWork::OpenMedia {
                        media_generation, ..
                    } => MediaStageReply::MediaOpened {
                        media_generation,
                        duration_ms: None,
                    },
                    MediaStageWork::SeekMedia {
                        media_generation,
                        target_ms,
                        ..
                    } => MediaStageReply::SeekCompleted {
                        media_generation,
                        position_ms: target_ms,
                    },
                    MediaStageWork::SetPlayback {
                        media_generation, ..
                    } => MediaStageReply::SeekCompleted {
                        media_generation,
                        position_ms: 0,
                    },
                    MediaStageWork::ApplyAudio { .. } => {
                        MediaStageReply::AudioStopped { error: None }
                    }
                    MediaStageWork::RetireNativeMedia { generation, .. } => {
                        MediaStageReply::NativeMediaRetired {
                            generation,
                            error: None,
                        }
                    }
                    MediaStageWork::DrainReads { .. } => {
                        MediaStageReply::ReadsDrained { error: None }
                    }
                    MediaStageWork::CloseRustReader { .. } => {
                        MediaStageReply::RustReaderClosed { error: None }
                    }
                    MediaStageWork::StopAudio { .. } => {
                        MediaStageReply::AudioStopped { error: None }
                    }
                    MediaStageWork::ReleaseSurfaces { .. } => {
                        MediaStageReply::SurfacesReleased { error: None }
                    }
                    MediaStageWork::AwaitBackendClose { .. } => MediaStageReply::BackendClosed {
                        acknowledged: true,
                        error: None,
                    },
                })
            })
            .map_err(|err| {
                trove_ui::UiError::new(
                    trove_ui::UiErrorCode::Internal,
                    format!("spawn media stage engine: {err:?}"),
                )
            })?;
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
}

#[uniffi::export]
impl TroveUiCoordinatorHandle {
    /// Return the coordinator topology snapshot JSON (`CoordinatorSnapshot`).
    pub fn snapshot_json(&self) -> Result<String, UiFfiError> {
        let snap = self.inner.snapshot()?;
        serde_json::to_string(&snap).map_err(UiFfiError::serialization)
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

    pub fn connection_snapshot_json(&self) -> Result<String, UiFfiError> {
        let view = self
            .inner
            .connection()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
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

    pub fn media_stage_snapshot_json(&self, pane_id: String) -> Result<String, UiFfiError> {
        let engine =
            self.inner
                .media_panes()
                .get(&pane_id)
                .ok_or_else(|| UiFfiError::NotFound {
                    message: format!("media pane `{pane_id}` is not active"),
                })?;
        let view = engine.snapshot().ok_or(UiFfiError::Closed)?.view;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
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

    /// Reconcile child pane `SessionGroup`s against `WorkspaceSnapshot`, spawning live
    /// View / Media / Inspector sessions + declarative R2 bridges and draining retired panes.
    pub async fn reconcile_panes_json(&self) -> Result<String, UiFfiError> {
        let ws = self
            .inner
            .workspace()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        let mut view_refs: BTreeMap<PaneId, String> = BTreeMap::new();
        for tab in ws.tabs.values() {
            tab.root.for_each_pane(&mut |pane| {
                if let PaneKind::View(view) = &pane.kind {
                    view_refs.insert(pane.pane_id.clone(), view.context.view_id.clone());
                }
            });
        }
        let mut resolved_specs: BTreeMap<PaneId, (String, ViewSpec, Option<ItemVersion>)> =
            BTreeMap::new();
        for (pane_id, view_id) in view_refs {
            if self.inner.view_panes().get(&pane_id).is_some() {
                continue;
            }
            match resolve_view_reference(&self.core_library, &view_id).await {
                Ok(resolved) => {
                    resolved_specs.insert(
                        pane_id,
                        (resolved.view_id, resolved.spec, resolved.definition_version),
                    );
                }
                Err(_) => {
                    resolved_specs
                        .insert(pane_id, (view_id, Self::default_fallback_view_spec(), None));
                }
            }
        }
        let summary = self
            .inner
            .reconcile_panes(
                |pane_id, session_id| {
                    let (view_id, spec, version) =
                        resolved_specs.remove(pane_id).unwrap_or_else(|| {
                            (
                                "recent_imports".to_owned(),
                                Self::default_fallback_view_spec(),
                                None,
                            )
                        });
                    self.spawn_view_engine(session_id, view_id, spec, version)
                },
                |pane_id| self.spawn_media_engine(pane_id),
                |_pane_id| self.spawn_inspector_engine(),
            )
            .await?;
        serde_json::to_string(&summary).map_err(UiFfiError::serialization)
    }

    pub async fn dispatch_workspace_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let intent: WorkspaceIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        let _ = self.inner.workspace().dispatch(intent).await?;
        self.workspace_snapshot_json()
    }

    pub async fn dispatch_connection_json(
        &self,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let intent: ConnectionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        let _ = self.inner.connection().dispatch(intent).await?;
        self.connection_snapshot_json()
    }

    pub async fn dispatch_action_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let intent: ActionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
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
        let intent: ViewIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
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

    /// Sink 1: Ordered topological close via R2 `CloseBarrier` (Stage 0 bridges ->
    /// Stage 1 pane groups -> Stage 2 thumbnails/action_center -> Stage 3 workspace/connection).
    pub async fn close(&self) -> UiCloseReport {
        let inner = self.inner.clone();
        let task = self.close_once.get_or_init(|| {
            rust_runtime::spawn(async move { barrier_report_to_ui_close(inner.close().await) })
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
